// Runs app.mjs under Lenticel at a simulated Slack or the real one, kills or freezes the runner at random moments,
// and counts the answers. See README.md.
import { dirname, join } from 'node:path';
import { setTimeout as sleep } from 'node:timers/promises';
import { fileURLToPath } from 'node:url';
import { Chaos, isOver, range, report, results } from '../chaos.mjs';
import { RealSlack } from './real.mjs';
import { Slack } from './slack.mjs';

const IS_REAL = process.env.SLACK === 'real';
const COUNT = Number(process.env.COUNT ?? 60);
/** Milliseconds between two messages. Slack takes about one a second in a channel, and each has an answer. */
const PACE = Number(process.env.PACE ?? (IS_REAL ? 3000 : 500));
const CONNECTION = range(process.env.CONNECTION ?? '4000-15000');
/** How long to wait for the last answers. */
const TAIL = Number(process.env.TAIL ?? 60_000);

const here = dirname(fileURLToPath(import.meta.url));
/** The app: app.mjs in Node.js, or any other command that runs one like it, such as "bun app.mjs". */
const APP = process.env.APP?.split(' ') ?? ['node', join(here, 'app.mjs')];
const chaos = new Chaos('slack', 'app: ready');
const slack = IS_REAL ? new RealSlack() : new Slack(CONNECTION, join(chaos.out, 'tokens'));
await slack.listen();

const commands = { asked: 0, answered: 0, onlyReceived: 0, unanswered: 0, wrong: 0 };
async function command(number) {
  const reply = await slack.command('/double', `${number}`);
  commands.asked += 1;
  if (!reply) commands.unanswered += 1;
  else if (reply.payload === undefined) commands.onlyReceived += 1;
  else if (reply.payload === `${2 * number}` || reply.payload.text === `${2 * number}`) commands.answered += 1;
  else commands.wrong += 1;
}

async function trial() {
  await chaos.ready;
  await sleep(1000);
  for (let number = 1; number <= COUNT; number += 1) {
    await slack.say(`trial ${number}`);
    if (!IS_REAL && number % 5 === 0) command(number);
    await sleep(PACE);
  }
  chaos.calm();
  const end = Date.now() + TAIL;
  while (Date.now() < end && !results(await slack.messages()).every(isOver)) await sleep(IS_REAL ? 3000 : 500);
  // Whatever comes twice has time to do so.
  await sleep(4000);
  return results(await slack.messages());
}
try {
  const env = slack.url ? { SLACK_API: slack.url } : {};
  const last = await Promise.race([trial(), chaos.run(slack.tokens, APP, env)]);
  report(last, chaos, !IS_REAL && { commands, slack: slack.counts() });
} finally {
  chaos.close();
  await slack.close();
}
process.exit();
