# lenticel-postgres

Keeps a Plot in the program's own PostgreSQL database, and stands between the program and the
server, so that a turn's writes and its position are committed together. After a crash, either both
are there or neither is.

```rust
let listener = std::net::TcpListener::bind("127.0.0.1:6543")?;
let plot = PostgresPlot::new("postgres://bot:secret@db/bot".parse()?, "my-bot")?
    .with_data_port(listener)?;
```

The program gets `postgres://any:any@127.0.0.1:6543/any` as its connection string. It needs no other
change: drivers, pools and prepared statements work as they are.

## How it works

- All connections of the program share one session with the server. During a turn that session is in
  one transaction, from the first statement to the end of the turn.
- `BEGIN`, `COMMIT` and `ROLLBACK` of the program become steps of a savepoint, and so does each
  statement outside of a transaction. They still fail or roll back alone, and the program gets the
  answers it expects.
- The end of the turn runs `UPDATE lenticel.plots …; COMMIT`. The update names the generation, so a
  runner that was replaced commits nothing.
- PostgreSQL does not roll sequences back, but a program often puts the number of a new row in its
  answer. When a turn runs again after a crash, its sequences start where the first attempt found
  them, so it gets the same numbers and its requests are recognized.
- A claim ends the session of the owner before it, whose transaction could hold locks.
- Between turns, statements pass as they are and are final at once.

## Limits

- While one connection is in a transaction, the others wait. After 10 s a waiting connection is
  closed with an error. A program that needs a second connection in the middle of a transaction, to
  finish that transaction, does not work.
- Rows a turn has written stay locked until its end, and `now()` is the time of its first statement.
- The isolation level of a turn is `READ COMMITTED`, whatever `BEGIN` asks for.
- Deferred constraints are checked at the end of the turn, not at the program's `COMMIT`.
- Statements that cannot run in a transaction, such as `VACUUM` and `CREATE DATABASE`, fail during a
  turn. So does creating the same `ON COMMIT DROP` table twice in one.
- Settings made with `SET` apply to all connections of the program.
- `LISTEN`, `COMMIT AND CHAIN` and two-phase commit are refused. `NOTIFY` works, and is sent when
  the turn ends.
- A sequence that belongs to another user is not set back, so a request that contains a number from
  it differs from the recorded one after a crash. The same happens if someone else used the sequence
  while the turn did.
- The connection to the server must stay on one backend: pgbouncer needs session mode.
- Anyone who can connect to the listener acts as the user of the Plot. Only the program may reach
  it.
