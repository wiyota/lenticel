# Trial at a real Discord

Kills the runner of a bot at random moments, and counts what arrives in the channel. Each message has
to get one answer, one edit of it and one reaction.

The bot has to be in one server that is used for nothing else, with the Message Content Intent and
the permissions to see, write and react in channels, to attach files, and to manage channels and
webhooks. The trial makes a channel, writes to it through a webhook, and deletes it at the end.

```sh
cargo build -p lenticel-harness --bins --examples
cd trials/discord
npm ci
DISCORD_TOKEN_FILE=~/.config/lenticel/discord-token node trial.mjs
```

`COUNT` sets how many messages are sent, `LIFE` how long a runner lives (`3000-9000`, in
milliseconds), and `KEEP=1` keeps the channel. The log of the runner stays in a temporary directory.

`node resume.mjs` asks Discord which events a session still replays after its connection broke, in seven
cases, and prints what it answered. It takes about a minute and starts ten sessions.
