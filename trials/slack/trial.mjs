// Runs app.mjs under Lenticel at a simulated Slack or the real one, kills or freezes the runner at random moments,
// and counts the answers. See README.md.
import { spawn } from 'node:child_process';
import { createWriteStream, mkdtempSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { setTimeout as sleep } from 'node:timers/promises';
import { fileURLToPath } from 'node:url';
import { RealSlack } from './real.mjs';
import { Slack } from './slack.mjs';

const range = (text) => text.split('-').map(Number);
const between = ([shortest, longest]) => shortest + Math.random() * (longest - shortest);

const IS_REAL = process.env.SLACK === 'real';
const COUNT = Number(process.env.COUNT ?? 60);
/** Milliseconds between two messages. Slack takes about one a second in a channel, and each has an answer. */
const PACE = Number(process.env.PACE ?? (IS_REAL ? 3000 : 500));
/** `none`, `kill`, or `pause`: another runner takes over while the first is frozen. */
const MODE = process.env.MODE ?? 'kill';
const LIFE = range(process.env.LIFE ?? '3000-9000');
const CONNECTION = range(process.env.CONNECTION ?? '4000-15000');
/** How long to wait for the last answers. */
const TAIL = Number(process.env.TAIL ?? 60_000);

const here = dirname(fileURLToPath(import.meta.url));
const target = process.env.CARGO_TARGET_DIR ?? join(here, '../../target');
const out = mkdtempSync(join(tmpdir(), 'lenticel-slack-'));
const log = createWriteStream(join(out, 'runner.log'));

let seenReady;
const ready = new Promise((resolve) => { seenReady = resolve; });
const children = new Set();

function start(command, args, env) {
  const child = spawn(command, args, { stdio: ['ignore', 'pipe', 'pipe'], env: { ...process.env, ...env } });
  child.stdout.pipe(log, { end: false });
  child.stderr.pipe(log, { end: false });
  child.stdout.on('data', (text) => {
    if (String(text).includes('app: ready')) seenReady();
  });
  child.gone = new Promise((resolve) => child.once('close', (code) => resolve(code)));
  children.add(child);
  child.gone.then(() => children.delete(child));
  return child;
}

const slack = IS_REAL ? new RealSlack() : new Slack(CONNECTION, join(out, 'tokens'));
await slack.listen();
const socket = join(out, 'plot.sock');
start(join(target, 'debug/lenticel-plotd'), [socket]);
await sleep(300);
const startRunner = () => start(
  join(target, 'debug/examples/slack'),
  [socket, slack.tokens, 'node', join(here, 'app.mjs')],
  slack.url ? { SLACK_API: slack.url } : {},
);

let state = 'running';
let disturbed = 0;
async function keepRunning() {
  let runner = startRunner();
  await ready;
  for (;;) {
    const ended = await Promise.race([runner.gone.then((code) => ({ code })), sleep(between(LIFE))]);
    if (ended) throw new Error(`the runner stopped by itself with ${ended.code}; see ${out}`);
    if (state !== 'running' || MODE === 'none') continue;
    disturbed += 1;
    const former = runner;
    if (MODE === 'kill') {
      former.kill('SIGKILL');
      await former.gone;
      runner = startRunner();
    } else {
      former.kill('SIGSTOP');
      runner = startRunner();
      await sleep(4000);
      former.kill('SIGCONT');
      if (await Promise.race([former.gone, sleep(20_000, 'alive')]) === 'alive') {
        throw new Error(`the former runner goes on; see ${out}`);
      }
    }
  }
}

/** What each message led to. */
async function results() {
  const messages = await slack.messages();
  return messages.filter(({ text }) => text.startsWith('trial ')).map((message) => resultOf(message, messages));
}
function resultOf({ text, reactions }, messages) {
  const answers = messages.filter((other) => other.text.startsWith(`${text.replace('trial', 'answer')} `));
  return {
    text,
    answers: answers.length,
    edited: answers.filter((answer) => answer.text.endsWith(' done')).length,
    reactions: reactions.length,
  };
}
const isDone = ({ answers, edited, reactions }) => answers === 1 && edited === 1 && reactions === 1;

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
  await ready;
  await sleep(1000);
  for (let number = 1; number <= COUNT; number += 1) {
    await slack.say(`trial ${number}`);
    if (!IS_REAL && number % 5 === 0) command(number);
    await sleep(PACE);
  }
  state = 'finishing';
  const end = Date.now() + TAIL;
  while (Date.now() < end && !(await results()).every(isDone)) await sleep(IS_REAL ? 3000 : 500);
  // Whatever comes twice has time to do so.
  await sleep(4000);
  return results();
}
try {
  const last = await Promise.race([trial(), keepRunning()]);
  const wrong = last.filter((result) => !isDone(result));
  console.log(JSON.stringify({
    mode: MODE,
    asked: last.length,
    handledOnce: last.length - wrong.length,
    unanswered: last.filter(({ answers }) => answers === 0).length,
    answeredTwice: last.filter(({ answers }) => answers > 1).length,
    disturbed,
    ...(!IS_REAL && { commands, slack: slack.counts() }),
    log: join(out, 'runner.log'),
  }, null, 2));
  if (wrong.length) console.log('wrong:', JSON.stringify(wrong));
} finally {
  for (const child of children) child.kill('SIGKILL');
  await slack.close();
}
process.exit();
