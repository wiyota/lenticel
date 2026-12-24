// A small app that speaks Socket Mode itself. Nothing here knows Lenticel.
//
// Messages: "say x" is answered, and "die-before x" and "die-after x" also kill the app before or
// after that, but only the first time. The command "/ask x" is answered with x, and "/ignore" never.
import { existsSync, writeFileSync } from 'node:fs';

const API = 'https://slack.com/api';
function dieOnce(text) {
  const mark = `${process.env.MARKS}/${text.replaceAll(' ', '_')}`;
  if (existsSync(mark)) return;
  writeFileSync(mark, '');
  process.kill(process.pid, 'SIGKILL');
}
const call = (method, token, body) => fetch(`${API}/${method}`, {
  method: 'POST',
  headers: { authorization: `Bearer ${token}`, 'content-type': 'application/json' },
  body: JSON.stringify(body),
}).then((response) => response.json());

async function handle({ text }) {
  const [verb, name] = text.split(' ');
  if (verb === 'die-before') dieOnce(text);
  await call('chat.postMessage', 'placeholder', { text: name });
  if (verb === 'die-after') dieOnce(text);
}

const { url } = await call('apps.connections.open', 'placeholder', {});
const socket = new WebSocket(url);
socket.addEventListener('message', ({ data }) => {
  const { type, envelope_id, payload } = JSON.parse(data);
  if (type === 'events_api') {
    socket.send(JSON.stringify({ envelope_id }));
    handle(payload.event);
  }
  if (type === 'slash_commands' && payload.command === '/ask') {
    socket.send(JSON.stringify({ envelope_id, payload: { text: payload.text } }));
  }
});
