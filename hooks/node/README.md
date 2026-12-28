# @lenticel/node-preload

Connects an unmodified Node.js or Bun program to Lenticel. The program needs no change, only
environment variables:

```sh
NODE_OPTIONS="--require /lenticel/preload.cjs"
LENTICEL_EVENTS="*.discord.gg=127.0.0.1:9100"
LENTICEL_ROUTES="discord.com=127.0.0.1:9101"
LENTICEL_CONTROL="127.0.0.1:9102"
```

Bun (1.5 or later) does not read `NODE_OPTIONS`. For it, set this too. The inner quotes belong to the
value: they keep a path with spaces whole, and `bun run` and `bun install` working.

```sh
BUN_OPTIONS='"--preload=/lenticel/preload.cjs"'
```

A program that asks for its events again and again, as with Telegram's `getUpdates`, does so on a
`LENTICEL_ROUTES` connection. Then one more variable names the ends of those paths:

```sh
LENTICEL_POLLS="/getUpdates"
```

A program that is also given jobs takes them with an HTTP server of its own. One more variable names
the port, which is the program's `PORT` too. Nothing but the runner calls that server:

```sh
LENTICEL_SERVES="8080"
```

It does four things:

- **Redirects connections.** Connections to the named hosts go to Lenticel, whatever library opens
  them. TLS ends there: the program believes it has a secure connection, and Lenticel opens the real
  one.
- **Tells when a turn is over.** Work that starts from data on a `LENTICEL_EVENTS` connection, or on
  one that the `LENTICEL_SERVES` server accepted, belongs to the open turn: promises, one-shot timers, file and DNS operations, requests on other
  connections, child processes. The turn is over when all of it has finished. Timers that repeat, are
  unref'd or take more than 5 seconds count as background work.
- **Marks background requests.** A request on a `LENTICEL_ROUTES` connection that no event caused,
  such as those of a starting program, gets the header `lenticel-turn: none`. Lenticel does not
  record it as part of the open turn.
- **Repeats random values.** If an event is handled again after a crash, `Math.random` and
  `node:crypto` give the turn the same values again. Requests that carry them then match the recorded
  ones. Background work gets real randomness.

A handler may also wait for another event, such as a click on a button it has just sent. That event
comes in a later turn, so a turn is also over when only promises are left and nothing has happened
for one second. What the handler does later belongs to the turn that is open then. If the program
dies before that, the rest of the handler is lost, as it is without Lenticel.

With `LENTICEL_POLLS`, the answers to those requests bring the events. The loop that asks for them is
older than every turn, so here a turn is what goes on because of the answer with its event. The next
request for events belongs to no turn. The runner gives that one an empty answer. What goes on only
because of the last answer, and still waits when the program asks again, is the loop itself, so the
turn does not wait for it.

## In Bun

Node.js tells the preload of every promise, timer and socket (`async_hooks`). Bun does not, so there
the preload works another way:

- **Connections.** Besides `node:net` and `node:tls`, it replaces Bun's own clients: `fetch`,
  `WebSocket`, and the versions of `ws`, `node-fetch`, `isomorphic-fetch` and `undici` that Bun puts
  in the place of the packages.
- **The end of a turn.** Calls that wait for something outside the program are counted until they
  finish: timers, files, DNS, `zlib`, `crypto`, bodies of answers, child processes, `Bun.sql`,
  `Bun.redis`, `Bun.$` and the like. Beyond that, each turn has an object that its code alone carries,
  in its async context. Once the garbage collector finds that nothing holds the object any more, no
  code of the turn can go on, and the turn is over.
  [Tel and Mattern](https://doi.org/10.1145/151646.151647) showed that these are the same question. A
  collection of the young objects alone nearly always answers it, in about half a millisecond.

If the object is still held and nothing is being waited for, the turn ends after one second, as with
promises in Node.js.

## Control protocol

Lines of text over TCP. `<turn>` is any word. `<seed>` is 32 secret bytes in hexadecimal that are the
same each time the event is delivered. The preload draws the random values of the turn from it.

| Runner | Program | Meaning |
| --- | --- | --- |
| `begin <turn> <seed>` | `begun <turn>` | Events that arrive from now on belong to this turn. |
| `wait <turn>` | `idle <turn>` | Answered once the work of the turn is over. |

The runner sends the event between the two, and `wait` only once the program has received it. It
knows that from a WebSocket ping sent right after the event: the client answers it after it has
dispatched the event. With `LENTICEL_POLLS` it knows that from the second request for events after
the one that the event answered. A job is a request to the `LENTICEL_SERVES` server, on a connection of
its own, and the program has received it once its response is there.

If the control connection closes, the program kills itself: the runner is gone, and another one takes
over the work.

## Known limits

- A request that the other side never answers, such as a line sent to a log server, keeps the turn
  open until the runner's timeout.
- An answer that pauses for more than a second, such as a slow stream, can end the turn early when it
  does not come through Lenticel. So can work of that length on HTTP/2, in `zlib`, or in a library's
  own threads.
- Work that an earlier turn left waiting and that goes on for another reason than an event, such as
  a timer, still belongs to the turn that is open then.
- Worker threads and child Node.js processes are not followed.
- The `LENTICEL_SERVES` server has to speak HTTP/1.1 without TLS, in the main thread of the program.

In Bun also:

- `Bun.fetch` and `Bun.connect` are not redirected; the global `fetch` is.
- An executable made with `bun build --compile` does not load the preload.
- Work that is not counted, such as that of a native addon, can end the turn early if it takes more
  than a second.
- With `LENTICEL_POLLS`, promises of the program's start that still go on after the first event count
  as part of its turn.
- `undici.request` does not follow `maxRedirections` on `LENTICEL_ROUTES` hosts.
