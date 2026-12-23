# Where resident programs keep their data

Static reading of twelve open-source bots, agents and workers on 2026-12-23, for the second half of
Experiment 2 in [DESIGN.md](../DESIGN.md). None of them was run. The selection is not random: these
are known projects and search results whose source could be read.

| Program | Kind | Main data | Redis |
| --- | --- | --- | --- |
| [RoboDanny](https://github.com/Rapptz/RoboDanny) `1cb350899b` | Discord bot, Python | PostgreSQL | no |
| [majobot](https://github.com/igorkowalczyk/majobot) `c3fc26b267` | Discord bot, TypeScript | PostgreSQL | cache |
| [rtbyte](https://github.com/RTByte/rtbyte) `d195fd0f86` | Discord bot, TypeScript | PostgreSQL | no |
| [gorkie-slack](https://github.com/imdevarsh/gorkie-slack) `7bdf2fe8e6` | Slack agent, TypeScript | PostgreSQL | no |
| [n8n](https://github.com/n8n-io/n8n) `f801b8b88e` | Workflow worker, TypeScript | SQLite or PostgreSQL | queue, messages between instances |
| [LangBot](https://github.com/langbot-app/LangBot) `1046d99885` | Multi-channel chat agent, Python | SQLite or PostgreSQL | no |
| [Z3R0](https://github.com/ZiRO-Bot/Z3R0) `c5458afd76` | Discord bot, Python | SQLite, PostgreSQL or MySQL | no |
| [GameServerMonitor](https://github.com/DiscordGSM/GameServerMonitor) `951bf1621e` | Discord bot, Python | SQLite, PostgreSQL or MongoDB | no |
| [hermes-agent](https://github.com/NousResearch/hermes-agent) `c080d34966` | Multi-channel agent, Python | SQLite | no |
| [LibreChat](https://github.com/danny-avila/LibreChat) `f445c04b73` | Chat agent, TypeScript | MongoDB | optional |
| [bot](https://github.com/python-discord/bot) `5f6993fa3d` | Discord bot, Python | own HTTP API | caches with expiry |
| [sir-lancebot](https://github.com/python-discord/sir-lancebot) `da7d84d55d` | Discord bot, Python | Redis | all data |

- Eight of twelve keep their main data in PostgreSQL or can be set to.
- One keeps its main data in Redis. Four more use Redis beside another database.
- The Redis commands found most often in calls: `GET`, `SET`, `DEL`, `EXPIRE`, sets (`SADD`, `SREM`,
  `SMEMBERS`), publish and subscribe, and Lua scripts (`EVAL`). Text search cannot count them exactly.

A Data port that speaks only Redis would leave the main data of most of these programs outside the
turn: after a crash, the writes of the unfinished turn would stay and be made again.
