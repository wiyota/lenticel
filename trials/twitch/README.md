# Trial at a simulated Twitch

Runs an ordinary bot under three Lenticel runners, kills or freezes one of them at random moments,
cuts or moves their connections, and counts what the bot did. Each chat message has to get one
answer, and each redemption of a reward has to be fulfilled once.

Twitch never sends an event again, so all runners listen, though only one runs the bot.

```sh
cargo build -p lenticel-harness --bins --examples
cd trials/twitch
npm ci
MODE=kill node trial.mjs    # or MODE=pause: a runner is frozen for four seconds

pip install -r requirements.txt
BOT="python3 bot.py" node trial.mjs
BOT="bun bot.mjs" node trial.mjs    # the first bot in Bun
```

[`bot.mjs`](bot.mjs) uses [Twurple](https://twurple.js.org) and [`bot.py`](bot.py)
[TwitchIO](https://twitchio.dev). `COUNT` sets how many events there are, `PACE` the milliseconds
between two, `LIFE` how long a runner lives, `CUT` how often a connection is disturbed, and `RUNNERS`
how many there are. The log of the runners stays in a temporary directory.

[`twitch.mjs`](twitch.mjs) sends an event once to each session that is subscribed, closes sessions
that talk back or stay without a subscription, and allows three sessions.

## Results

2026-12-24 (Bun: 2026-12-25), with 60 events each:

| Bot | Runners | | A runner lives | Killed or frozen | Unanswered | Answered twice |
| --- | --- | --- | --- | --- | --- | --- |
| Twurple | 3 | `kill` | 3–9 s | 6 | 0 | 0 |
| Twurple | 3 | `kill` | 1.5–4 s | 13 | 0 | 0 |
| Twurple | 3 | `pause` | 5–9 s | 3 | 0 | 0 |
| Twurple in Bun | 3 | `kill` | 3–9 s | 5 | 0 | 0 |
| Twurple in Bun | 3 | `pause` | 5–9 s | 3 | 0 | 0 |
| TwitchIO | 3 | `kill` | 3–9 s | 5 | 0 | 0 |
| TwitchIO | 3 | `kill` | 1.5–4 s | 10 | 0 | 0 |
| TwitchIO | 3 | `pause` | 5–9 s | 3 | 0 | 0 |
| Twurple | 1 | `kill` | 3–9 s | 5 | 2 | 0 |
| Twurple | 1 | `kill` | 3–9 s | 5 | 3 | 0 |

With one runner, what happens while it is replaced is lost.

## At the real Twitch

[`probe.mjs`](probe.mjs) asks the real Twitch what its documentation leaves open: above all whether
several connections get the same content for one event, which is how Lenticel recognizes it. It writes
in the chat of the user's own channel and changes its title for half a minute.

1. Register an app at <https://dev.twitch.tv/console/apps>, a confidential one, with
   `http://localhost` as its redirect URL.
2. Put its id and a secret into `~/.config/lenticel/twitch-credentials`, one a line.
3. `node login.mjs` prints a link where the user allows the app, and adds a refresh token to the file.
4. `node probe.mjs`
