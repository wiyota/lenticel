# @lenticel/node-preload

Connects an unmodified Node.js program to Lenticel. The program needs no change, only environment
variables:

```sh
NODE_OPTIONS="--require /lenticel/preload.cjs"
LENTICEL_EVENTS="*.discord.gg=127.0.0.1:9100"
LENTICEL_ROUTES="discord.com=127.0.0.1:9101"
LENTICEL_CONTROL="127.0.0.1:9102"
```

It does two things:

- **Redirects connections.** Connections to the named hosts go to Lenticel, whatever library opens
  them. TLS ends there: the program believes it has a secure connection, and Lenticel opens the real
  one.
- **Tells when a turn is over.** Work that starts from data on a `LENTICEL_EVENTS` connection
  belongs to the open turn: promises, one-shot timers, file and DNS operations, child processes. The
  turn is over when all of it has finished. Repeating and unref'd timers count as background work.

## Control protocol

Lines of text over TCP. `<turn>` is any word. `<seed>` is 32 secret bytes in hexadecimal that are the
same each time the event is delivered. The Python preload draws the turn's random values from it;
this one does not use it yet.

| Runner | Program | Meaning |
| --- | --- | --- |
| `begin <turn> <seed>` | `begun <turn>` | Events that arrive from now on belong to this turn. |
| `wait <turn>` | `idle <turn>` | Answered once the work of the turn is over. |

The runner sends the event between the two, and `wait` only once the program has received it. It
knows that from a WebSocket ping sent right after the event: the client answers it after it has
dispatched the event.

If the control connection closes, the program kills itself: the runner is gone, and another one takes
over the work.

## Known limits

- A promise that never settles keeps the turn open until the runner's timeout.
- Callback code that waits without a promise is not seen when it waits on a connection opened
  before the turn, on `zlib`, or on a library's own `AsyncResource`.
- Worker threads and child Node.js processes are not followed.
