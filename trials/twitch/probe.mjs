// Asks a real Twitch what its documentation leaves open, and prints one line of JSON for each
// question. Writes in the chat of the user's own channel and changes its title for a while. Takes
// about two minutes. See README.md.
import { setTimeout as sleep } from 'node:timers/promises';
import { WebSocket } from 'ws';
import { RealTwitch } from './real.mjs';

const twitch = new RealTwitch();
const say = (question, answer) => console.log(JSON.stringify({ question, ...answer }));

/** Fields in order, as the runner compares events. */
const inOrder = (value) => {
  if (Array.isArray(value)) return value.map(inOrder);
  if (value === null || typeof value !== 'object') return value;
  return Object.fromEntries(Object.keys(value).sort().map((key) => [key, inOrder(value[key])]));
};

async function connect() {
  const socket = new WebSocket(twitch.socketUrl);
  const heard = [];
  const id = await new Promise((resolve, reject) => {
    socket.on('error', reject);
    socket.on('close', (code) => reject(new Error(`Twitch closed the connection with ${code}`)));
    socket.on('message', (data) => {
      const { metadata, payload } = JSON.parse(data);
      if (metadata.message_type === 'session_welcome') resolve(payload.session.id);
      if (metadata.message_type === 'notification') heard.push({ metadata, event: payload.event });
    });
  });
  const subscribe = async (type, version, condition) => {
    const transport = { method: 'websocket', session_id: id };
    const { status, message, headers } = await twitch.call('POST', 'eventsub/subscriptions', { type, version, condition, transport });
    return { status, message, ratelimit: headers['ratelimit-remaining'] !== undefined };
  };
  const chat = () => subscribe('channel.chat.message', '1', { broadcaster_user_id: twitch.user, user_id: twitch.user });
  const channel = () => subscribe('channel.update', '2', { broadcaster_user_id: twitch.user });
  return { socket, heard, chat, channel };
}

/** Whether a refresh token works more than once, as each runner uses the same one. */
async function sameRefreshToken() {
  const answers = [];
  for (let i = 0; i < 3; i += 1) {
    const { status, refresh_token } = await twitch.refresh();
    answers.push({ status, isSame: refresh_token === twitch.refreshToken });
  }
  say('the same refresh token three times', { answers });
}

/** Whether what one connection gets is told from its content to be what another one gets. */
async function sameEvents(connections) {
  const { title } = (await twitch.call('GET', `channels?broadcaster_id=${twitch.user}`)).data[0];
  const rename = (to) => twitch.call('PATCH', `channels?broadcaster_id=${twitch.user}`, { title: to });
  try {
    for (let number = 1; number <= 8; number += 1) {
      await twitch.say(`probe ${number} ${Date.now()}`);
      await sleep(1000);
    }
    // The same title comes back, so equal events come twice.
    for (const to of ['Lenticel probe A', 'Lenticel probe B', 'Lenticel probe A', 'Lenticel probe B']) {
      await rename(to);
      await sleep(5000);
    }
  } finally {
    await rename(title);
  }
  await sleep(5000);
  for (const type of ['channel.chat.message', 'channel.update']) {
    const lists = connections.map(({ heard }) => heard.filter(({ metadata }) => metadata.subscription_type === type));
    const equal = (of) => lists.every((list) => JSON.stringify(list.map(of)) === JSON.stringify(lists[0].map(of)));
    const times = lists[0].map((_, at) => lists.map((list) => Date.parse(list[at]?.metadata.message_timestamp)));
    say(`${type} over ${lists.length} connections`, {
      received: lists.map(({ length }) => length),
      sameContent: equal(({ event }) => inOrder(event)),
      sameMessageId: equal(({ metadata }) => metadata.message_id),
      sameTimestamp: equal(({ metadata }) => metadata.message_timestamp),
      mostApartMs: Math.max(...times.map((of) => Math.max(...of) - Math.min(...of))),
    });
  }
}

/** How many connections there may be, and how soon a dead one no longer counts. */
async function limits(connections) {
  const fourth = await connect();
  say('a fourth connection', await fourth.chat());
  connections[0].socket.terminate();
  const start = Date.now();
  let answer;
  for (let i = 0; i < 30; i += 1) {
    answer = await fourth.chat();
    if (answer.status === 202) break;
    await sleep(1000);
  }
  say('once another one is cut off', { ...answer, seconds: (Date.now() - start) / 1000 });
  fourth.socket.terminate();
}

async function sameMessageTwice() {
  const text = `probe twice ${Date.now()}`;
  const answers = [];
  for (let i = 0; i < 2; i += 1) {
    const { status, data } = await twitch.say(text);
    answers.push({ status, is_sent: data?.[0].is_sent, code: data?.[0].drop_reason?.code });
    await sleep(1500);
  }
  say('the same message twice', { answers });
}

await twitch.logIn();
await sameRefreshToken();
const connections = [];
for (let i = 0; i < 3; i += 1) {
  const connection = await connect();
  say(`connection ${i + 1}`, { chat: await connection.chat(), channel: await connection.channel() });
  connections.push(connection);
}
await sameEvents(connections);
await sameMessageTwice();
await limits(connections);
process.exit();
