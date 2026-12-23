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

from . import origin, redirect
from .chance import Chance

# How long tasks have to do nothing but wait before the turn is over without them.
PATIENCE = 1.0
# Longest sleep of a task that the turn waits for.
LONGEST_SLEEP = 5.0


class Turn:
    """The unfinished work of one turn."""

    def __init__(self, name: str, seed: str | None) -> None:
        self.name = name
        self.chance = None if seed is None else Chance(seed)
        # Tasks may turn out to wait for another event. Other work ends by itself.
        self.tasks: set[int] = set()
        self.busy: set[int] = set()
        self.waiter = None
        self.last_active = time.monotonic()
        # Another turn began. What is left of this one is background work.
        self.is_past = False

    def is_waiting(self) -> bool:
        """Whether its tasks do nothing but wait."""
        return not self.busy and time.monotonic() - self.last_active >= PATIENCE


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

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._current: Turn | None = None
        # The turn that caused the callback that is running.
        self._cause: Turn | None = None
        # The turns that created tasks, or are using a resident one.
        self._tasks: "weakref.WeakKeyDictionary[asyncio.Task, Turn]" = weakref.WeakKeyDictionary()
        self._residents: "weakref.WeakKeyDictionary[asyncio.Task, Resident]" = (
            weakref.WeakKeyDictionary()
        )
        # What a turn waits for, other than its tasks and callbacks.
        self._occupied: "weakref.WeakKeyDictionary[object, Turn]" = weakref.WeakKeyDictionary()
        # By id, because timer handles are equal when their times are.
        self._handles: dict[int, tuple[Turn, weakref.ref]] = {}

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
        turn = self._cause_now()
        return None if turn is None else turn.chance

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
        writelines, lost = transport.writelines, transport._call_connection_lost
        timer_init = events.TimerHandle.__init__
        is_event_socket = redirect.is_event_socket

        def handle_init(handle, callback, args, loop, context=None):
            init(handle, callback, args, loop, context)
            turns._scheduled(handle)

        def timer_handle_init(handle, when, callback, args, loop, context=None):
            timer_init(handle, when, callback, args, loop, context)
            # Other timers do not hold a turn open: libraries set many as timeouts.
            is_sleep = callback is futures._set_result_unless_cancelled
            if is_sleep and when - loop.time() <= LONGEST_SLEEP:
                turns._keep_busy(handle)

        def handle_run(handle):
            before, turns._cause = turns._cause, turns._turn_of(handle)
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
            turn = turns._cause_now()
            task = create_task(loop, coro, **kwargs)
            if turn is not None and not task.done():
                turns._tasks[task] = turn
                turns._start(turn, task)
                task.add_done_callback(turns._ended)
            return task

        def transport_read_ready(self):
            before = turns._cause
            if is_event_socket(self._sock):
                turns._cause = turns._current
            else:
                turns._idle(self)
            try:
                return read_ready(self)
            finally:
                turns._cause = before

        # A connection is busy from a request until data comes back.
        def transport_write(self, data):
            if not is_event_socket(self._sock) and not turns._occupy(self):
                if redirect.is_routed_socket(self._sock):
                    data = origin.background(data)
            return write(self, data)

        def transport_writelines(self, data):
            if not is_event_socket(self._sock) and not turns._occupy(self):
                if redirect.is_routed_socket(self._sock):
                    data = [origin.background(b"".join(data))]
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
        transport._read_ready = transport_read_ready

    def _cause_now(self) -> Turn | None:
        try:
            task = asyncio.current_task()
        except RuntimeError:
            return None  # Another thread than the event loop's.
        turn = self._tasks.get(task, self._cause) if task else self._cause
        return None if turn is None or turn.is_past else turn

    def _scheduled(self, handle: events.Handle) -> None:
        turn = self._cause_now()
        if turn is None and asyncio._get_running_loop() is None:
            # Another thread knows no cause. It may well work for the open turn.
            # The result of a job goes to a task whose cause is known.
            is_result = getattr(handle._callback, "__module__", None) == futures.__name__
            turn = None if is_result else self._current
        if turn is None:
            return
        key = id(handle)
        self._handles[key] = (turn, weakref.ref(handle, lambda _: self._dropped(key)))
        if not isinstance(handle, events.TimerHandle):
            self._keep_busy(handle)

    def _keep_busy(self, handle: events.Handle) -> None:
        if (turn := self._turn_of(handle)) is not None:
            with self._lock:
                turn.busy.add(id(handle))

    def _occupy(self, work: object) -> bool:
        """The turn has to wait for `work`, until `_idle`."""
        turn = self._cause_now()
        if turn is None:
            return False
        with self._lock:
            self._occupied[work] = turn
            turn.busy.add(id(work))
        return True

    def _idle(self, work: object) -> None:
        if (turn := self._occupied.pop(work, None)) is not None:
            self._finish(turn, id(work))

    def _turn_of(self, handle: events.Handle) -> Turn | None:
        turn = self._handles.get(id(handle), (None, None))[0]
        return None if turn is None or turn.is_past else turn

    def _dropped(self, key: int) -> None:
        if entry := self._handles.pop(key, None):
            self._finish(entry[0], key)

    def _wakes(self, task: asyncio.Task) -> None:
        if self._cause is None or self._tasks.get(task) is self._cause:
            return
        if task in self._tasks and task not in self._residents:
            # A task of an earlier turn got the event that it waited for.
            self._tasks[task] = self._cause
            self._start(self._cause, task)
            return
        resident = self._residents.setdefault(task, Resident())
        resident.rests.add(_place(task))
        resident.turn = self._cause
        self._tasks[task] = resident.turn
        self._start(resident.turn, task)

    def _suspended(self, task: asyncio.Task) -> None:
        resident = self._residents.get(task)
        if resident is None or resident.turn is None:
            return
        if task.done() or _place(task) in resident.rests:
            turn, resident.turn = resident.turn, None
            self._tasks.pop(task, None)
            self._finish(turn, id(task))

    def _ended(self, task: asyncio.Task) -> None:
        if (turn := self._tasks.pop(task, None)) is not None:
            self._finish(turn, id(task))

    def _start(self, turn: Turn, task: asyncio.Task) -> None:
        with self._lock:
            turn.tasks.add(id(task))

    def _finish(self, turn: Turn, work: int) -> None:
        with self._lock:
            turn.tasks.discard(work)
            turn.busy.discard(work)
            turn.last_active = time.monotonic()
            self._check(turn)

    def _check(self, turn: Turn) -> None:
        if turn.waiter is None or turn.busy or (turn.tasks and not turn.is_waiting()):
            return
        # It stays the current turn: the runner may still wait for one of its requests.
        waiter, turn.waiter = turn.waiter, None
        waiter()


def _task_of(handle: events.Handle) -> asyncio.Task | None:
    """The task that `handle` continues, if any."""
    owner = getattr(handle._callback, "__self__", None)
    return owner if isinstance(owner, asyncio.Task) else None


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
