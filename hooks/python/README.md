# Lenticel preload for Python

Connects an unmodified asyncio program to Lenticel. The program needs no change, only environment
variables:

```sh
PYTHONPATH="/lenticel/hooks/python"
LENTICEL_EVENTS="*.discord.gg=127.0.0.1:9100"
LENTICEL_ROUTES="discord.com=127.0.0.1:9101"
LENTICEL_CONTROL="127.0.0.1:9102"
```

Python loads `sitecustomize.py` from there when it starts. Needs CPython 3.11 to 3.13.

For a program that asks for its events again and again, `LENTICEL_POLLS="/getUpdates"` names the
ends of the paths that it asks at.

`LENTICEL_SERVES="8080"` is the port of the program's own server, if the runner calls it with jobs.

It does the same as the [Node.js preload](../node/README.md), which also describes the control
protocol:

- **Redirects connections.** The named hosts resolve to loopback addresses, and connections to those
  go to Lenticel. TLS ends there.
- **Tells when a turn is over.** Work that starts from data on a `LENTICEL_EVENTS` connection, or on
  one that the `LENTICEL_SERVES` server accepted, belongs to the open turn: callbacks, and tasks until they end. A task that was there before, such
  as the one that reads the events, belongs to the turn until it waits again on the same line as
  before the event.
- **Marks background requests** that no event caused with the header `lenticel-turn: none`. Requests
  from other threads have no mark, because their cause is not known.
- **Repeats random values.** If an event is handled again after a crash, `os.urandom`, `secrets`,
  `uuid.uuid4` and the functions of `random` give the turn the same values again. Requests that carry
  them, such as a message with a button, then match the recorded ones. Background work gets real
  randomness.

A handler may also wait for another event, such as a click on a button it has just sent. That event
comes in a later turn, so a turn is also over when its tasks have done nothing but wait for one
second. Not counted as waiting: a request on another connection without an answer, a thread or
subprocess that the turn started, and a sleep of up to 5 seconds. What the task does later belongs
to the turn whose event wakes it. If the program dies before that, the rest of the handler is lost,
as it is without Lenticel.

## Known limits

- One event loop, and it has to be asyncio's own on Unix. `uvloop` is not followed.
- Of the resolvers that do not ask the operating system, only `aiodns` is redirected.
- An answer that pauses for more than a second, such as a slow stream, can end the turn early when
  it does not come through Lenticel. So can a library that does not use asyncio's own connections.
- A thread counts only if it was started with `run_in_executor` or `asyncio.to_thread`.
- Not repeated: the time, the order of a `set` of strings, the randomness of `random.Random()`
  objects, NumPy and other threads, and which of two concurrent tasks draws first.
- With `LENTICEL_POLLS`, a program without asyncio works if its main thread handles its events before
  it asks for the next ones. If it handles them in threads of its own, its turns are over too early.
- A `LENTICEL_SERVES` server that handles its requests in threads, as with WSGI, draws other random
  values each time.
- The program's own `sitecustomize` module is not loaded.
