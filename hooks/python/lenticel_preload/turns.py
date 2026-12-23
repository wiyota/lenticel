"""Knows which asyncio work belongs to the current turn, and when it is over.

Work belongs to a turn if an event of that turn caused it. Context variables
cannot tell, because a program usually reads its events in one task that lives
as long as the program. So the cause is followed from callback to callback.

A task that the turn created is work until it ends. A task that was there
before, such as the one that reads the events, is work from the moment the turn
wakes it until it waits again where the turn found it.
"""

import asyncio
import threading
import weakref
from asyncio import base_events, events, selector_events


class Turn:
    """The unfinished work of one turn."""

    def __init__(self, name: str) -> None:
        self.name = name
        self.pending: set[int] = set()
        self.waiter = None


class Resident:
    """A task older than the turn that woke it."""

    def __init__(self) -> None:
        # Where the task waited when an event woke it.
        self.rests: set[tuple] = set()
        self.turn: Turn | None = None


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
        # By id, because timer handles are equal when their times are.
        self._handles: dict[int, tuple[Turn, weakref.ref]] = {}

    def begin(self, name: str) -> None:
        """Events that arrive from now on belong to turn `name`."""
        with self._lock:
            self._current = Turn(name)

    def when_idle(self, name: str, done) -> None:
        """Calls `done` once all work of turn `name` is over."""
        with self._lock:
            turn = self._current
            if turn is None or turn.name != name:
                return
            turn.waiter = done
            self._check(turn)

    def install(self, is_event_socket) -> None:
        """Watches every event loop that is created from now on."""
        turns = self
        init, run, cancel = events.Handle.__init__, events.Handle._run, events.Handle.cancel
        create_task = base_events.BaseEventLoop.create_task
        transport = selector_events._SelectorSocketTransport
        read_ready = transport._read_ready

        def handle_init(handle, callback, args, loop, context=None):
            init(handle, callback, args, loop, context)
            turns._scheduled(handle)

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
                task.add_done_callback(lambda done: turns._finish(turn, id(done)))
            return task

        def transport_read_ready(self):
            before = turns._cause
            if is_event_socket(self._sock):
                turns._cause = turns._current
            try:
                return read_ready(self)
            finally:
                turns._cause = before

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
        return self._tasks.get(task, self._cause) if task else self._cause

    def _scheduled(self, handle: events.Handle) -> None:
        turn = self._cause_now()
        if turn is None:
            return
        key = id(handle)
        self._handles[key] = (turn, weakref.ref(handle, lambda _: self._dropped(key)))
        # A timer alone does not hold a turn open: libraries set many as
        # timeouts. A task that sleeps does, because the task is counted.
        if not isinstance(handle, events.TimerHandle):
            self._start(turn, handle)

    def _turn_of(self, handle: events.Handle) -> Turn | None:
        return self._handles.get(id(handle), (None, None))[0]

    def _dropped(self, key: int) -> None:
        if entry := self._handles.pop(key, None):
            self._finish(entry[0], key)

    def _wakes(self, task: asyncio.Task) -> None:
        if self._cause is None or task in self._tasks:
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

    def _start(self, turn: Turn, work: object) -> None:
        with self._lock:
            turn.pending.add(id(work))

    def _finish(self, turn: Turn, work: int) -> None:
        with self._lock:
            turn.pending.discard(work)
            self._check(turn)

    def _check(self, turn: Turn) -> None:
        if turn.waiter is None or turn.pending:
            return
        waiter, turn.waiter = turn.waiter, None
        if self._current is turn:
            self._current = None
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
