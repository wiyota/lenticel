# Trial at Discord

Kills the runner of a bot made with discord.js at random moments, and counts what arrives in the
channel. Each message has to get one answer, one edit of it and one reaction.

```sh
cargo build -p lenticel-harness --bins --examples
cd trials/discord
npm ci
node trial.mjs
BOT="bun bot.mjs" node trial.mjs    # the same bot in Bun
```

`COUNT` sets how many messages are sent and `LIFE` how long a runner lives (`3000-9000`, in
milliseconds). The log of the runner stays in a temporary directory. Discord is simulated by
`discord.mjs`, which cuts its connections too (`CONNECTION`, `4000-15000`).

On 2026-12-25, with two times 60 messages in each and runners that lived 1.5 to 5 seconds, every
message was handled once, in Node.js (21 kills) and in Bun (20 kills).

## At the real Discord

The bot has to be in one server that is used for nothing else, with the Message Content Intent and
the permissions to see, write and react in channels, to attach files, and to manage channels and
webhooks. The trial makes a channel, writes to it through a webhook, and deletes it at the end.

```sh
DISCORD=real DISCORD_TOKEN_FILE=~/.config/lenticel/discord-token node trial.mjs
```

`KEEP=1` keeps the channel.

`node resume.mjs` asks Discord which events a session still replays after its connection broke, in seven
cases, and prints what it answered. It takes about a minute and starts ten sessions.
