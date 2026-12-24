// Runs a bot under several Lenticel runners at a simulated Twitch, disturbs runners and connections at
// random moments, and counts what the bot did. See README.md.
import { dirname, join } from 'node:path';
import { setTimeout as sleep } from 'node:timers/promises';
import { fileURLToPath } from 'node:url';
import { Chaos, between, isOver, range, report } from '../chaos.mjs';
import { Twitch } from './twitch.mjs';

const COUNT = Number(process.env.COUNT ?? 60);
/** Milliseconds between two events. */
const PACE = Number(process.env.PACE ?? 500);
/** How long to wait for the last answers. */
const TAIL = Number(process.env.TAIL ?? 30_000);
/** How many runners share the bot. */
const RUNNERS = Number(process.env.RUNNERS ?? 3);
/** Milliseconds between two times that Twitch cuts or moves a connection, or `never`. */
const CUT = process.env.CUT ?? '4000-10000';

const here = dirname(fileURLToPath(import.meta.url));
/** The bot: bot.mjs, or any other command that runs one like it, such as "python3 bot.py". */
const BOT = process.env.BOT?.split(' ') ?? ['node', join(here, 'bot.mjs')];

const chaos = new Chaos('twitch', 'bot: ready');
const twitch = new Twitch(join(chaos.out, 'credentials'));
await twitch.listen();

/** What each event led to. It has to be one answer to a message, and one to a redemption. */
function results() {
  const asked = twitch.messages.filter(({ text }) => text.startsWith('trial '));
  const answers = (number) => twitch.messages.filter(({ text }) => text.startsWith(`answer ${number} `)).length;
  return [
    ...asked.map(({ text }) => ({ text, answers: answers(text.split(' ')[1]) })),
    ...twitch.redemptions.map(({ user_input, fulfilled }) => ({ text: user_input, answers: fulfilled })),
  ];
}

let isCalm = false;
async function cut() {
  while (CUT !== 'never' && !isCalm) {
    await sleep(between(range(CUT)));
    twitch.disturb();
  }
}

async function trial() {
  await chaos.ready;
  // The other runners hear about the subscriptions, too.
  await sleep(3000);
  cut();
  for (let number = 1; number <= COUNT; number += 1) {
    if (number % 3) twitch.say(`trial ${number}`);
    else twitch.redeem(`redeemed ${number}`);
    await sleep(PACE);
  }
  isCalm = true;
  chaos.calm();
  const end = Date.now() + TAIL;
  while (Date.now() < end && !results().every(isOver)) await sleep(500);
  // Whatever comes twice has time to do so.
  await sleep(3000);
  return results();
}
try {
  // Python libraries would otherwise ask a proxy of this machine for Twitch.
  const hosts = 'api.twitch.tv,id.twitch.tv,eventsub.wss.twitch.tv';
  const env = { TWITCH_API: twitch.url, NO_PROXY: hosts, no_proxy: hosts };
  const run = chaos.run(twitch.credentials, BOT, env, RUNNERS);
  report(await Promise.race([trial(), run]), chaos, { runners: RUNNERS, twitch: twitch.counts });
} finally {
  chaos.close();
}
process.exit();
