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

It does the same two things as the [Node.js preload](../node/README.md), which also describes the
control protocol:

- **Redirects connections.** The named hosts resolve to loopback addresses, and connections to those
  go to Lenticel. TLS ends there.
- **Tells when a turn is over.** Work that starts from data on a `LENTICEL_EVENTS` connection
  belongs to the open turn: callbacks, and tasks until they end. A task that was there before, such
  as the one that reads the events, belongs to the turn until it waits again on the same line as
  before the event. Timers alone do not hold a turn open, but a task that sleeps does.

## Known limits

- One event loop, and it has to be asyncio's own on Unix. `uvloop` is not followed.
- A resolver that does not ask the operating system, such as `aiodns`, is not redirected.
- A resident task that does not come back to the line where the event woke it keeps the turn open
  until the runner's timeout.
- Threads count only while a task waits for them.
- The program's own `sitecustomize` module is not loaded.
