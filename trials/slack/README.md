# Trial at a simulated or real Slack

Runs an ordinary app on [Bolt](https://github.com/slackapi/bolt-js) under Lenticel, kills or freezes its
runner at random moments, and counts the answers. Each message has to get one answer, one edit of it and
one reaction.

```sh
cargo build -p lenticel-harness --bins --examples
cd trials/slack
npm ci
MODE=kill node trial.mjs    # or MODE=pause: another runner takes over while the first is frozen
APP="bun app.mjs" MODE=kill node trial.mjs    # the same app in Bun
```

`COUNT` sets how many messages are sent, `PACE` the milliseconds between two, `LIFE` how long a runner
lives, and `CONNECTION` after how long Slack replaces a connection. The log of the runner stays in a
temporary directory.

[`slack.mjs`](slack.mjs) sends an event without a reply again, some also with one, and gives every
envelope to only one of the open connections.

## At the real Slack

The app needs Socket Mode, the event `message.channels` and the bot scopes `channels:history`,
`channels:manage`, `channels:read`, `chat:write` and `reactions:write`, in a workspace that is used for
nothing else. The trial makes a channel, writes to it as the app, and archives it at the end. The file
with the tokens has the one that starts with `xapp-` in its first line and the other in its second.

```sh
SLACK=real SLACK_TOKEN_FILE=~/.config/lenticel/slack-tokens node trial.mjs
SLACK_TOKEN_FILE=~/.config/lenticel/slack-tokens node probe.mjs
```

`probe.mjs` asks what is not documented: how often Slack sends an event again over Socket Mode, whether
that goes on while the app has no connection, and whether it recognizes a message that is posted twice.

## Results

At the simulated Slack, 2026-12-24 (Bun: 2026-12-25), with 60 messages and 12 commands each:

| | Runners killed or frozen | Unanswered | Answered twice | Commands without an answer |
| --- | --- | --- | --- | --- |
| `kill` | 9 | 0 | 1 | 0 |
| `pause` | 5 | 0 | 1 | 3 |
| `kill`, Bun | 4 | 0 | 3 | 1 |
| `pause`, Bun | 3 | 0 | 0 | 4 |

An answer is given twice when the runner dies after Slack took it and before the runner knows. The API of
Slack documents no way to recognize the second one; with `AmbiguousPolicy::Halt` the runner stops there
instead. A command that arrives while its runner is frozen gets no answer, because Slack waits 3 seconds
for it and does not send it again. Two longer runs in each of Node.js and Bun, with 90 messages and
runners that lived 2 to 5 seconds, had 26 kills each; 6 messages were answered twice in Node.js and 4 in
Bun.
