// Runs bot.mjs under Lenticel at a simulated Discord or the real one, kills the runner at random moments, and
// counts the answers. See README.md.
import { spawn } from 'node:child_process';
import { createWriteStream, mkdtempSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { setTimeout as sleep } from 'node:timers/promises';
import { fileURLToPath } from 'node:url';
import { Discord } from './discord.mjs';

const COUNT = Number(process.env.COUNT ?? 30);
/** Milliseconds between two messages. Discord takes 30 a minute from the webhooks of a channel. */
const PACE = Number(process.env.PACE ?? (process.env.DISCORD === 'real' ? 2100 : 500));
const range = (text) => text.split('-').map(Number);
/** Shortest and longest life of a runner, in milliseconds. */
const LIFE = range(process.env.LIFE ?? '3000-9000');
/** The same for a connection to the simulated Discord. */
const CONNECTION = range(process.env.CONNECTION ?? '4000-15000');
const between = ([shortest, longest]) => shortest + Math.random() * (longest - shortest);
/** How long to wait for the last answers. */
const TAIL = Number(process.env.TAIL ?? 60_000);

const here = dirname(fileURLToPath(import.meta.url));
const target = process.env.CARGO_TARGET_DIR ?? join(here, '../../target');
const out = mkdtempSync(join(tmpdir(), 'lenticel-trial-'));
const log = createWriteStream(join(out, 'runner.log'));
/** The bot: bot.mjs in Node.js, or any other command that runs one like it, such as "bun bot.mjs". */
const BOT = process.env.BOT?.split(' ') ?? ['node', join(here, 'bot.mjs')];

let simulated;
if (process.env.DISCORD !== 'real') {
  process.env.DISCORD_TOKEN_FILE = join(out, 'token');
  simulated = new Discord(process.env.DISCORD_TOKEN_FILE, () => between(CONNECTION));
  await simulated.listen();
  process.env.DISCORD_API = `http://${simulated.address}`;
  process.env.DISCORD_GATEWAY = `ws://${simulated.address}`;
}
const { TOKEN_FILE, call, makeChannel } = await import('./api.mjs');

/** The session begins when the bot first connects; what is said before is not in it. */
let seenReady;
const ready = new Promise((resolve) => { seenReady = resolve; });

/** The runner's processes write to the log; the program dies when the runner does. */
function start(command, args) {
  const child = spawn(command, args, { stdio: ['ignore', 'pipe', 'pipe'] });
  child.stdout.pipe(log, { end: false });
  child.stderr.pipe(log, { end: false });
  child.stdout.on('data', (text) => {
    if (String(text).includes('bot: ready')) seenReady();
  });
  child.gone = new Promise((resolve) => child.once('close', (code) => resolve(code)));
  return child;
}

async function messages(channel) {
  const all = [];
  for (;;) {
    const before = all.length ? `&before=${all.at(-1).id}` : '';
    const page = await call('GET', `/channels/${channel}/messages?limit=100${before}`);
    all.push(...page);
    if (page.length < 100) return all;
  }
}

/** What each message of the webhook led to. */
async function results(channel) {
  const found = await messages(channel);
  const asked = found.filter(({ content }) => content.startsWith('trial '));
  return asked.map(({ content, reactions = [] }) => {
    const number = content.split(' ')[1];
    const answers = found.filter((other) => other.content.startsWith(`answer ${number} `));
    return {
      number: Number(number),
      answers: answers.length,
      edited: answers.filter((answer) => answer.content.endsWith(' done')).length,
      files: answers.reduce((sum, answer) => sum + answer.attachments.length, 0),
      reactions: reactions.reduce((sum, reaction) => sum + reaction.count, 0),
    };
  });
}
const isDone = ({ number, answers, edited, files, reactions }) =>
  answers === 1 && edited === 1 && reactions === 1 && files === (number % 5 === 0 ? 1 : 0);

const channel = await makeChannel();
const webhook = await call('POST', `/channels/${channel.id}/webhooks`, { name: 'trial' });

const socket = join(out, 'plot.sock');
const store = start(join(target, 'debug/lenticel-plotd'), [socket]);
await sleep(300);
let kills = 0;
let state = 'running';
let runner;
async function keepRunning() {
  while (state !== 'stopped') {
    runner = start(join(target, 'debug/examples/discord'), [socket, TOKEN_FILE, ...BOT]);
    const ended = await Promise.race([
      runner.gone.then((code) => ({ code })),
      ready.then(() => sleep(between(LIFE))),
    ]);
    if (ended) {
      if (state === 'stopped') return;
      throw new Error(`the runner stopped by itself with ${ended.code}; see ${out}`);
    }
    if (state === 'running') {
      runner.kill('SIGKILL');
      kills += 1;
    }
    await runner.gone;
  }
}
const running = keepRunning();
async function trial() {
  await ready;
  for (let number = 1; number <= COUNT; number += 1) {
    await call('POST', `/webhooks/${webhook.id}/${webhook.token}?wait=true`, { content: `trial ${number}` }, {});
    await sleep(PACE);
  }
  state = 'finishing';
  const end = Date.now() + TAIL;
  let last;
  do {
    await sleep(3000);
    last = await results(channel.id);
  } while (Date.now() < end && !last.every(isDone));
  return last;
}
try {
  const last = await Promise.race([trial(), running]);
  const wrong = last.filter((result) => !isDone(result));
  console.log(JSON.stringify({
    asked: last.length,
    handledOnce: last.length - wrong.length,
    unanswered: last.filter(({ answers }) => answers === 0).length,
    answeredTwice: last.filter(({ answers }) => answers > 1).length,
    kills,
    discord: simulated?.counts,
    log: join(out, 'runner.log'),
  }, null, 2));
  if (wrong.length) console.log('wrong:', JSON.stringify(wrong));
} finally {
  state = 'stopped';
  runner?.kill('SIGKILL');
  store.kill();
  if (!process.env.KEEP) await call('DELETE', `/channels/${channel.id}`);
  log.end();
}
process.exit();
