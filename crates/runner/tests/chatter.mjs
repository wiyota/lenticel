// A small bot that speaks EventSub itself. Nothing here knows Lenticel.
//
// Messages: "say x" is answered, and "die-before x" and "die-after x" also kill the bot before or
// after that, but only the first time.
import { existsSync, writeFileSync } from 'node:fs';

const headers = { authorization: 'Bearer placeholder', 'content-type': 'application/json' };
function dieOnce(text) {
  const mark = `${process.env.MARKS}/${text.replaceAll(' ', '_')}`;
  if (existsSync(mark)) return;
  writeFileSync(mark, '');
  process.kill(process.pid, 'SIGKILL');
}
const post = (path, body) => fetch(`https://api.twitch.tv/helix/${path}`, {
  method: 'POST', headers, body: JSON.stringify(body),
}).then((response) => response.json());

async function handle({ message: { text } }) {
  const [verb, name] = text.split(' ');
  if (verb === 'die-before') dieOnce(text);
  await post('chat/messages', { message: name });
  if (verb === 'die-after') dieOnce(text);
}

let known;
const socket = new WebSocket('wss://eventsub.wss.twitch.tv/ws');
socket.addEventListener('message', async ({ data }) => {
  const { metadata, payload } = JSON.parse(data);
  if (metadata.message_type === 'session_welcome') {
    const transport = { method: 'websocket', session_id: payload.session.id };
    const condition = { broadcaster_user_id: '42', user_id: '42' };
    const answer = await post('eventsub/subscriptions', { type: 'channel.chat.message', version: '1', condition, transport });
    known = answer.data[0].id;
  }
  if (metadata.message_type === 'notification' && payload.subscription.id === known) await handle(payload.event);
});
