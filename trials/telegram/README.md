# Trial at a simulated Telegram

Runs an ordinary bot under Lenticel, kills or freezes its runner at random moments, and counts the
answers. Each message has to get one answer, one edit of it and one reaction.

```sh
cargo build -p lenticel-harness --bins --examples
cd trials/telegram
npm ci
MODE=kill node trial.mjs    # or MODE=pause: another runner takes over while the first is frozen

pip install -r requirements.txt
BOT="python3 bot.py" node trial.mjs
BOT="bun bot.mjs" node trial.mjs    # the first bot in Bun
```

[`bot.mjs`](bot.mjs) uses [grammY](https://grammy.dev) and [`bot.py`](bot.py)
[python-telegram-bot](https://python-telegram-bot.org). `COUNT` sets how many messages are sent,
`PACE` the milliseconds between two, and `LIFE` how long a runner lives. The log of the runner stays
in a temporary directory.

[`telegram.mjs`](telegram.mjs) gives an update out until a later one is asked for, and ends a request
for updates when another one comes.

## Results

2026-12-24 (Bun: 2026-12-25), with 60 messages each:

| Bot | | Runner lives | Killed or frozen | Unanswered | Answered twice |
| --- | --- | --- | --- | --- | --- |
| grammY | `kill` | 3–9 s | 4 | 0 | 0 |
| grammY | `kill` | 1.5–4 s | 11 | 0 | 1 |
| grammY | `pause` | 3–9 s | 3 | 0 | 0 |
| grammY in Bun | `kill` | 3–9 s | 5 | 0 | 1 |
| grammY in Bun | `pause` | 3–9 s | 3 | 0 | 0 |
| python-telegram-bot | `kill` | 3–9 s | 4 | 0 | 0 |
| python-telegram-bot | `kill` | 1.5–4 s | 11 | 0 | 2 |
| python-telegram-bot | `pause` | 3–9 s | 3 | 0 | 0 |

An answer is given twice when the runner dies after Telegram took it and before the runner knows. The
Bot API has no way to recognize the second one, and none to read what was sent. With
`AmbiguousPolicy::Halt` the runner stops there instead.
