# lenticel-redis

Stands between a program and its Redis server, so that a turn can run again after a crash. The Plot
itself stays where it is, for example in PostgreSQL.

```rust
let listener = std::net::TcpListener::bind("127.0.0.1:6380")?;
let plot = RedisPort::new(plot, "my-bot", "redis://:secret@cache:6379", listener)?;
```

The program gets `redis://127.0.0.1:6380` as its address, with any password. It needs no other
change: pipelines, transactions, `WATCH`, scripts and messages work, in versions 2 and 3 of the
protocol.

## How it works

- During a turn, a script carries each command out and stores its reply in the same step. Either both
  happened or neither did.
- When the turn runs again, the same command gets the stored reply and is not carried out again. So a
  counter is raised once, and the program finds the cooldown that it found the first time.
- Two commands are the same if they have the same words, except for times within 5 minutes of now.
  If a turn sends the same command several times, the first gets the first reply, and so on.
- The script also compares the generation, so a runner that was replaced changes nothing.
- The server keeps two keys in database 0: `lenticel:<name>:generation` and `lenticel:<name>:turn`.
  The next turn removes the replies of the one before.
- Between turns, commands are carried out each time.

## Limits

- What a turn writes is visible to others at once, and stays if the turn is given up.
- Commands that wait, such as `BLPOP`, are not recorded, and neither are `FCALL` and commands about
  the server. A second attempt sends them again. The generation does not stop them.
- `EVALSHA` works for scripts that the program has sent before, with `EVAL` or `SCRIPT LOAD`, since
  it started.
- A turn that runs again reads old replies but watches keys as they are now. If someone else has
  changed a watched key in the meantime, its transaction goes through.
- Whole numbers beyond 2^53 lose digits, because a script holds them as floating point numbers. A
  command can have some 8000 words.
- In version 3 of the protocol, the fields of a hash come in another order than from the server, and
  commands of modules reply as in version 2.
- A command in a turn takes about 0.1 ms instead of 0.04 ms, with everything on one machine.
- Transactions cannot contain `SELECT`, messages or commands about the server. `RESET` is refused.
- Redis Cluster is not supported.
- If the server drops keys when its memory is full, it can drop the stored replies.
- Anyone who can connect to the listener acts as the user in the server's address. Only the program
  may reach it.
