# Trial at a simulated Slack

Runs an ordinary app on [Bolt](https://github.com/slackapi/bolt-js) under Lenticel, kills or freezes its
runner at random moments, and counts the answers. Each message has to get one answer, one edit of it and
one reaction.

```sh
cargo build -p lenticel-harness --bins --examples
cd trials/slack
npm ci
MODE=kill node trial.mjs    # or MODE=pause: another runner takes over while the first is frozen
```

`COUNT` sets how many messages are sent, `PACE` the milliseconds between two, `LIFE` how long a runner
lives, and `CONNECTION` after how long Slack replaces a connection. The log of the runner stays in a
temporary directory.

[`slack.mjs`](slack.mjs) sends an event without a reply again, some also with one, and gives every
envelope to only one of the open connections. Three things about the real Slack are not documented, so a
trial there still has to show them: how often it sends an event again over Socket Mode, whether that goes
on while the app has no connection, and whether it recognizes a message that is posted twice.

Results of 2026-12-24, with 60 messages and 12 commands each:

| | Runners killed or frozen | Unanswered | Answered twice | Commands without an answer |
| --- | --- | --- | --- | --- |
| `kill` | 9 | 0 | 1 | 0 |
| `pause` | 5 | 0 | 1 | 3 |

An answer is given twice when the runner dies after Slack took it and before the runner knows. The API of
Slack documents no way to recognize the second one; with `AmbiguousPolicy::Halt` the runner stops there
instead. A command that arrives while its runner is frozen gets no answer, because Slack waits 3 seconds
for it and does not send it again.
