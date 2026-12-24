// Runs a bot under Lenticel at a simulated Telegram, kills or freezes the runner at random moments,
// and counts the answers. See README.md.
import { dirname, join } from 'node:path';
import { setTimeout as sleep } from 'node:timers/promises';
import { fileURLToPath } from 'node:url';
import { Chaos, isOver, report, results } from '../chaos.mjs';
import { Telegram } from './telegram.mjs';

const COUNT = Number(process.env.COUNT ?? 60);
/** Milliseconds between two messages. */
const PACE = Number(process.env.PACE ?? 500);
/** How long to wait for the last answers. */
const TAIL = Number(process.env.TAIL ?? 60_000);

const here = dirname(fileURLToPath(import.meta.url));
/** The bot: bot.mjs, or any other command that runs one like it, such as "python3 bot.py". */
const BOT = process.env.BOT?.split(' ') ?? ['node', join(here, 'bot.mjs')];

const chaos = new Chaos('telegram', 'bot: ready');
const telegram = new Telegram(join(chaos.out, 'token'));
await telegram.listen();

async function trial() {
  await chaos.ready;
  for (let number = 1; number <= COUNT; number += 1) {
    telegram.say(`trial ${number}`);
    await sleep(PACE);
  }
  chaos.calm();
  const end = Date.now() + TAIL;
  while (Date.now() < end && !results(telegram.messages).every(isOver)) await sleep(500);
  // Whatever comes twice has time to do so.
  await sleep(3000);
  return results(telegram.messages);
}
try {
  // Python libraries would otherwise ask a proxy of this machine for Telegram.
  const env = { TELEGRAM_API: telegram.url, NO_PROXY: 'api.telegram.org', no_proxy: 'api.telegram.org' };
  const run = chaos.run(telegram.tokens, BOT, env);
  report(await Promise.race([trial(), run]), chaos, { telegram: telegram.counts() });
} finally {
  chaos.close();
}
process.exit();
