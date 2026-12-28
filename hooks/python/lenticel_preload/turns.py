"""Knows which asyncio work belongs to the current turn, and when it is over.

Work belongs to a turn if an event of that turn caused it. Context variables
cannot tell, because a program usually reads its events in one task that lives
as long as the program. So the cause is followed from callback to callback.

A task that the turn created is work until it ends. A task that was there
before, such as the one that reads the events, is work from the moment the turn
wakes it until it waits again where the turn found it.

Some handlers wait for another event, such as an answer to a question. That
event only comes in another turn, so a turn is also over when its tasks do
nothing but wait: no callback, connection, thread or process is busy for it.
"""

import asyncio
import threading
import time
import weakref
from asyncio import base_events, base_subprocess, events, futures, selector_events
from contextlib import contextmanager
from typing import NamedTuple

from . import origin, redirect
from .chance import Chance

# How long tasks have to do nothing but wait before the turn is over without them.
PATIENCE = 1.0
# Longest sleep of a task that the turn waits for.
LONGEST_SLEEP = 5.0
# The class of all tasks, before `install` puts another in its place.
_TASK = asyncio.Task


class Turn:
    """The unfinished work of one turn."""

    def __init__(self, name: str, seed: str | None) -> None:
        self.name = name
        self.chance = None if seed is None else Chance(seed)
        # Tasks may turn out to wait for another event. Other work ends by itself. Each
        # with the strand that it goes on because of.
        self.tasks: dict[int, int] = {}
        self.busy: set[int] = set()
        self.waiter = None
        self.last_active = time.monotonic()
        # Another turn began. What is left of this one is background work.
        self.is_past = False

    def is_waiting(self) -> bool:
        """Whether its tasks do nothing but wait."""
        return not self.busy and time.monotonic() - self.last_active >= PATIENCE


class Cause(NamedTuple):
    """Why code runs."""

    turn: Turn
    # The number of the answer with events that it goes on because of. 0 if there is none.
    strand: int


class Polls:
    """The connections on which the program asks for its events again and again.

    `paths` are the ends of the paths that it asks at, as in LENTICEL_POLLS.
    """

    def __init__(self, paths: str) -> None:
        self._asks_for_events = origin.poll_paths(paths)
        self.are_expected = bool(paths)
        # Whether the answer has begun, by the connection.
        self._asked: "weakref.WeakKeyDictionary[object, bool]" = weakref.WeakKeyDictionary()
        self.answers = 0
        # Whether the program asked again since the last answer.
        self._is_waiting = False

    def sends(self, transport: object, data) -> bool:
        """Whether `data` asks for events. What starts no request goes on with the last one."""
        asks = self._asks_for_events(data)
        if asks:
            self._asked[transport] = False
            self._is_waiting = True
        elif asks is not None:
            self._asked.pop(transport, None)
        return transport in self._asked

    def answered(self, transport: object) -> bool:
        """Whether what arrives on `transport` now are events."""
        has_begun = self._asked.get(transport)
        if has_begun is False:
            self._asked[transport] = True
            self.answers += 1
            self._is_waiting = False
        return has_begun is not None

    def wait_only(self, tasks: dict[int, int]) -> bool:
        """Whether `tasks` may do nothing but wait for the next events.

        That is so for those that only the last answer made go on.
        """
        return self._is_waiting and all(strand == self.answers for strand in tasks.values())


class Resident:
    """A task older than the turn that woke it."""

    def __init__(self) -> None:
        # Where the task waited when an event woke it.
        self.rests: set[tuple] = set()
        self.turn: Turn | None = None


class Connecting:
    """A connection that is being opened."""


class Turns:
    """Follows the turns of a program that handles its events in one event loop."""

    def __init__(self, polls: str = "", serves: int | None = None) -> None:
        """`polls` and `serves` are as in LENTICEL_POLLS and LENTICEL_SERVES."""
        self._serves = serves
        self._lock = threading.RLock()
        self._polls = Polls(polls)
        self._current: Turn | None = None
        # What caused the callback that is running.
        self._cause: Cause | None = None
        # The turns that created tasks, or are using a resident one.
        self._tasks: "weakref.WeakKeyDictionary[asyncio.Task, Cause]" = weakref.WeakKeyDictionary()
        self._residents: "weakref.WeakKeyDictionary[asyncio.Task, Resident]" = (
            weakref.WeakKeyDictionary()
        )
        # What a turn waits for, other than its tasks and callbacks.
        self._occupied: "weakref.WeakKeyDictionary[object, Cause]" = weakref.WeakKeyDictionary()
        # By id, because timer handles are equal when their times are.
        self._handles: dict[int, tuple[Cause, weakref.ref]] = {}

    def begin(self, name: str, seed: str | None = None) -> None:
        """Events that arrive from now on belong to turn `name`."""
        with self._lock:
            if self._current is not None:
                self._current.is_past = True
            self._current = Turn(name, seed)

    def when_idle(self, name: str, done) -> None:
        """Calls `done` once all work of turn `name` is over."""
        with self._lock:
            turn = self._current
            if turn is None or turn.name != name:
                return
            turn.waiter = done
            self._check(turn)
        self._check_later(turn)

    def chance(self) -> Chance | None:
        """The random values of the turn whose code is running."""
        cause = self._cause_now()
        if cause is None and self._polls.are_expected and _is_blocking():
            # The program handles an event before it asks for the next one.
            cause = self._cause_by_event()
        return None if cause is None else cause.turn.chance

    def _check_later(self, turn: Turn) -> None:
        """Checks until the turn is over, because a turn that waits causes nothing."""
        if turn.waiter is None or turn.is_past:
            return
        timer = threading.Timer(PATIENCE / 4, self._check_again, [turn])
        timer.daemon = True
        timer.start()

    def _check_again(self, turn: Turn) -> None:
        with self._lock:
            self._check(turn)
        self._check_later(turn)

    def install(self) -> None:
        """Watches every event loop that is created from now on."""
        turns = self
        init, run, cancel = events.Handle.__init__, events.Handle._run, events.Handle.cancel
        create_task = base_events.BaseEventLoop.create_task
        transport = selector_events._SelectorSocketTransport
        read_ready, write = transport._read_ready, transport.write
        connect = transport.__init__
        writelines, lost = transport.writelines, transport._call_connection_lost
        timer_init = events.TimerHandle.__init__
        is_event_socket = redirect.is_event_socket

        def handle_init(handle, callback, args, loop, context=None):
            init(handle, callback, args, loop, context)
            # A connection that is watched for data stays so. It is busy while a request waits.
            if getattr(callback, "__func__", None) is not transport_read_ready:
                turns._scheduled(handle)

        def timer_handle_init(handle, when, callback, args, loop, context=None):
            timer_init(handle, when, callback, args, loop, context)
            # Other timers do not hold a turn open: libraries set many as timeouts.
            is_sleep = callback is futures._set_result_unless_cancelled
            if is_sleep and when - loop.time() <= LONGEST_SLEEP:
                turns._keep_busy(handle)

        def handle_run(handle):
            before, turns._cause = turns._cause, turns._cause_of(handle)
            task = _task_of(handle)
            if task is not None:
                turns._wakes(task)
            try:
                return run(handle)
            finally:
                if task is not None:
                    turns._suspended(task)
                turns._cause = before
                turns._dropped(id(handle))

        def handle_cancel(handle):
            cancel(handle)
            turns._dropped(id(handle))

        def loop_create_task(loop, coro, **kwargs):
            with turns._creating() as created:
                task = created(create_task(loop, coro, **kwargs))
            return task

        class Task(asyncio.Task):
            """A task that the program may also create without its event loop."""

            def __init__(self, *args, **kwargs):
                with turns._creating() as created:
                    super().__init__(*args, **kwargs)
                    created(self)

        def transport_init(self, loop, sock, *args, **kwargs):
            before = turns._cause
            if turns._serves is not None and redirect.follow_accepted(sock, turns._serves):
                turns._cause = turns._cause_by_event()
            try:
                connect(self, loop, sock, *args, **kwargs)
            finally:
                turns._cause = before

        def transport_read_ready(self):
            before = turns._cause
            if is_event_socket(self._sock) or turns._polls.answered(self):
                turns._cause = turns._cause_by_event()
            elif (cause := turns._idle(self)) is not None:
                # What the program does with the answer belongs to the turn that asked.
                turns._cause = cause
            try:
                return read_ready(self)
            finally:
                turns._cause = before

        # A connection is busy from a request until data comes back.
        def marked(transport, data):
            if is_event_socket(transport._sock):
                return data
            is_routed = redirect.is_routed_socket(transport._sock)
            if is_routed and turns._polls.sends(transport, data):
                turns._idle(transport)
                return data
            if not turns._occupy(transport) and is_routed:
                return origin.background(data)
            return data

        def transport_write(self, data):
            return write(self, marked(self, data))

        def transport_writelines(self, data):
            if redirect.is_routed_socket(self._sock):
                # The first line of a request may be in several pieces.
                data = [marked(self, joined)] if (joined := b"".join(data)) else []
            else:
                marked(self, b"")
            return writelines(self, data)

        def transport_lost(self, error):
            turns._idle(self)
            return lost(self, error)

        def busy_while(method):
            async def call(*args, **kwargs):
                work = Connecting()
                turns._occupy(work)
                try:
                    return await method(*args, **kwargs)
                finally:
                    turns._idle(work)

            return call

        run_in_executor = base_events.BaseEventLoop.run_in_executor

        def loop_run_in_executor(loop, executor, function, *args):
            job = run_in_executor(loop, executor, function, *args)
            if turns._occupy(job):
                job.add_done_callback(turns._idle)
            return job

        subprocess = base_subprocess.BaseSubprocessTransport
        process_init, process_exited = subprocess.__init__, subprocess._process_exited

        def subprocess_init(self, *args, **kwargs):
            process_init(self, *args, **kwargs)
            turns._occupy(self)

        def subprocess_exited(self, returncode):
            turns._idle(self)
            return process_exited(self, returncode)

        subprocess.__init__ = subprocess_init
        subprocess._process_exited = subprocess_exited
        base_events.BaseEventLoop.run_in_executor = loop_run_in_executor
        selector_loop = selector_events.BaseSelectorEventLoop
        selector_loop.sock_connect = busy_while(selector_loop.sock_connect)
        transport.write = transport_write
        transport.writelines = transport_writelines
        transport._call_connection_lost = transport_lost
        events.TimerHandle.__init__ = timer_handle_init
        events.Handle.__init__ = handle_init
        events.Handle._run = handle_run
        events.Handle.cancel = handle_cancel
        base_events.BaseEventLoop.create_task = loop_create_task
        transport.__init__ = transport_init
        asyncio.Task = asyncio.tasks.Task = Task
        if hasattr(asyncio, "create_eager_task_factory"):
            factory = asyncio.create_eager_task_factory(Task)
            asyncio.eager_task_factory = asyncio.tasks.eager_task_factory = factory
        transport._read_ready = transport_read_ready

    @contextmanager
    def _creating(self):
        """Yields what to pass a task to that was created here."""
        cause = self._cause_now()

        def created(task: asyncio.Task) -> asyncio.Task:
            if cause is not None and not task.done() and task not in self._tasks:
                self._goes_on(task, cause)
                task.add_done_callback(self._ended)
            return task

        # A task may begin at once, before it is known.
        before, self._cause = self._cause, cause
        try:
            yield created
        finally:
            self._cause = before

    def _cause_by_event(self) -> Cause | None:
        """An event came that belongs to the open turn, or whose turn is not known."""
        return None if self._current is None else Cause(self._current, self._polls.answers)

    def _cause_now(self) -> Cause | None:
        try:
            task = asyncio.current_task()
        except RuntimeError:
            return None  # Another thread than the event loop's.
        return _open(self._tasks.get(task, self._cause) if task else self._cause)

    def _scheduled(self, handle: events.Handle) -> None:
        cause = self._cause_now()
        if cause is None and asyncio._get_running_loop() is None:
            # Another thread knows no cause. It may well work for the open turn.
            # The result of a job goes to a task whose cause is known.
            is_result = getattr(handle._callback, "__module__", None) == futures.__name__
            cause = None if is_result else self._cause_by_event()
        if cause is None:
            return
        key = id(handle)
        self._handles[key] = (cause, weakref.ref(handle, lambda _: self._dropped(key)))
        if not isinstance(handle, events.TimerHandle):
            self._keep_busy(handle)

    def _keep_busy(self, handle: events.Handle) -> None:
        if (cause := self._cause_of(handle)) is not None:
            with self._lock:
                cause.turn.busy.add(id(handle))

    def _occupy(self, work: object) -> bool:
        """The turn has to wait for `work`, until `_idle`."""
        cause = self._cause_now()
        if cause is None:
            return False
        with self._lock:
            self._occupied[work] = cause
            cause.turn.busy.add(id(work))
        return True

    def _idle(self, work: object) -> Cause | None:
        """The turn that waited for `work` no longer does. Returns what began the work."""
        if (cause := self._occupied.pop(work, None)) is not None:
            self._finish(cause.turn, id(work))
        return _open(cause)

    def _cause_of(self, handle: events.Handle) -> Cause | None:
        return _open(self._handles.get(id(handle), (None, None))[0])

    def _dropped(self, key: int) -> None:
        if entry := self._handles.pop(key, None):
            self._finish(entry[0].turn, key)

    def _wakes(self, task: asyncio.Task) -> None:
        cause, former = self._cause, self._tasks.get(task)
        if cause is None:
            return
        if former is not None and former.turn is cause.turn:
            if former.strand < cause.strand:
                self._goes_on(task, cause)
            return
        # A task of an earlier turn may get the event that it waited for.
        if former is None or task in self._residents:
            resident = self._residents.setdefault(task, Resident())
            resident.rests.add(_place(task))
            resident.turn = cause.turn
        self._goes_on(task, cause)

    def _goes_on(self, task: asyncio.Task, cause: Cause) -> None:
        self._tasks[task] = cause
        with self._lock:
            cause.turn.tasks[id(task)] = cause.strand

    def _suspended(self, task: asyncio.Task) -> None:
        resident = self._residents.get(task)
        if resident is None or resident.turn is None:
            return
        if task.done() or _place(task) in resident.rests:
            turn, resident.turn = resident.turn, None
            self._tasks.pop(task, None)
            self._finish(turn, id(task))

    def _ended(self, task: asyncio.Task) -> None:
        if (cause := self._tasks.pop(task, None)) is not None:
            self._finish(cause.turn, id(task))

    def _finish(self, turn: Turn, work: int) -> None:
        with self._lock:
            turn.tasks.pop(work, None)
            turn.busy.discard(work)
            turn.last_active = time.monotonic()
            self._check(turn)

    def _check(self, turn: Turn) -> None:
        if turn.waiter is None or turn.busy:
            return
        if turn.tasks and not self._polls.wait_only(turn.tasks) and not turn.is_waiting():
            return
        # It stays the current turn: the runner may still wait for one of its requests.
        waiter, turn.waiter = turn.waiter, None
        waiter()


def _open(cause: Cause | None) -> Cause | None:
    """`cause`, unless its turn is past."""
    return None if cause is None or cause.turn.is_past else cause


def _is_blocking() -> bool:
    """Whether this is the main thread and runs no event loop."""
    is_main = threading.current_thread() is threading.main_thread()
    return is_main and asyncio._get_running_loop() is None


def _task_of(handle: events.Handle) -> asyncio.Task | None:
    """The task that `handle` continues, if any."""
    owner = getattr(handle._callback, "__self__", None)
    return owner if isinstance(owner, _TASK) else None


def _place(task: asyncio.Task) -> tuple:
    """Where in its code a suspended task waits."""
    place = []
    step = task.get_coro()
    while step is not None:
        for kind in ("cr", "gi", "ag"):
            if (frame := getattr(step, f"{kind}_frame", None)) is not None:
                # Lines, because the compiler may copy the condition of a loop.
                place.append((frame.f_code, frame.f_lineno))
                step = getattr(step, "gi_yieldfrom" if kind == "gi" else f"{kind}_await")
                break
        else:
            break
    return tuple(place)
