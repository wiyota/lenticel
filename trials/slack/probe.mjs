// Asks a real Slack what its documentation leaves open, and prints one line of JSON for each
// question. Takes about a quarter of an hour. See README.md.
import { randomUUID } from 'node:crypto';
import { setTimeout as sleep } from 'node:timers/promises';
import { WebSocket } from 'ws';
import { RealSlack } from './real.mjs';

/** How long to listen for an event that comes again, in milliseconds. Over HTTP the last one comes after 6 minutes. */
const LISTEN = Number(process.env.LISTEN ?? 420_000);
/** How long the app stays away. Over HTTP two of three retries fall into that. */
const AWAY = Number(process.env.AWAY ?? 90_000);

const slack = new RealSlack();
await slack.listen();

/** A connection that never says that an event arrived, and calls `heard` with each. */
async function connect(heard) {
  const socket = new WebSocket(await slack.link());
  socket.on('error', () => {});
  await new Promise((resolve, reject) => {
    socket.on('message', (data) => {
      const frame = JSON.parse(data);
      if (frame.type === 'hello') resolve();
      else if (frame.type === 'events_api') heard(frame);
    });
    socket.on('close', () => reject(new Error('Slack closed the connection')));
  });
  return socket;
}

/** Posts a message and returns when its event came, in seconds since then. */
function listener(text) {
  const start = Date.now();
  const arrivals = [];
  const heard = ({ envelope_id, retry_attempt, retry_reason, payload }) => {
    if (payload.event.text !== text) return;
    const seconds = Math.round((Date.now() - start) / 100) / 10;
    arrivals.push({ seconds, retry_attempt, retry_reason, envelope_id, event_id: payload.event_id });
  };
  return { arrivals, heard };
}

const count = async (text) => (await slack.messages()).filter((message) => message.text === text).length;

async function samePostTwice() {
  for (const field of [undefined, 'client_msg_id']) {
    const text = `probe twice with ${field}`;
    const more = field ? { [field]: randomUUID() } : {};
    const answers = [];
    for (let i = 0; i < 2; i += 1) {
      answers.push(await slack.say(text, more).then(({ ts, warning }) => ({ ts, warning }), ({ message }) => message));
      await sleep(1500);
    }
    console.log(JSON.stringify({ question: 'the same post twice', field, answers, messages: await count(text) }));
  }
}

async function neverAcknowledged() {
  const text = 'probe never acknowledged';
  const { arrivals, heard } = listener(text);
  const socket = await connect(heard);
  await slack.say(text);
  await sleep(LISTEN);
  socket.terminate();
  console.log(JSON.stringify({ question: 'never acknowledged, connected', arrivals }));
}

async function whileAway() {
  const text = 'probe while away';
  const { arrivals, heard } = listener(text);
  await slack.say(text);
  await sleep(AWAY);
  const socket = await connect(heard);
  await sleep(LISTEN);
  socket.terminate();
  console.log(JSON.stringify({ question: `sent while away for ${AWAY / 1000} s`, arrivals }));
}

try {
  await samePostTwice();
  await neverAcknowledged();
  await whileAway();
} finally {
  await slack.close();
}
process.exit();
