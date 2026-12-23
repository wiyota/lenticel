// A small bot that dies when it is told to. Nothing here knows Lenticel.
//
// Messages: "say x" is answered; "die-before x" and "die-after x" also kill the
// bot before or after the answer, and "die-during x" while it is being sent, but
// only the first time; "poison" always does;
// "differ x" dies after its answer, and answers something else afterwards;
// "hang" never finishes; "twice x" is answered twice in parallel.
import { existsSync, writeFileSync } from 'node:fs';
import { setTimeout as sleep } from 'node:timers/promises';

const API = 'https://discord.com/api/v10';
const die = () => process.kill(process.pid, 'SIGKILL');
function dieOnce(text) {
  const mark = `${process.env.MARKS}/${text.replaceAll(' ', '_')}`;
  if (existsSync(mark)) return;
  writeFileSync(mark, '');
  die();
}
const reply = (content) => fetch(`${API}/channels/1/messages`, {
  method: 'POST',
  headers: { authorization: 'Bot placeholder', 'content-type': 'application/json' },
  body: JSON.stringify({ content, nonce: String(Math.random()) }),
}).then((response) => response.json());

async function handle({ content }) {
  const [verb, name] = content.split(' ');
  if (verb === 'poison') die();
  if (verb === 'differ') {
    await reply(existsSync(`${process.env.MARKS}/differ_${name}`) ? 'something else' : name);
    dieOnce(content);
  }
  if (verb === 'hang') await sleep(3_600_000);
  if (verb === 'die-before') dieOnce(content);
  await sleep(5);
  if (verb === 'twice') await Promise.all([reply(name), reply(name)]);
  else {
    const sent = reply(name);
    if (verb === 'die-during') setTimeout(() => dieOnce(content), 40);
    await sent;
  }
  if (verb === 'die-after') dieOnce(content);
  await sleep(5);
}

writeFileSync(`${process.env.MARKS}/pid`, String(process.pid));
const { url } = await (await fetch(`${API}/gateway/bot`)).json();
const socket = new WebSocket(url);
socket.addEventListener('message', ({ data }) => {
  const { op, t, d } = JSON.parse(data);
  if (op === 10) socket.send(JSON.stringify({ op: 2, d: { token: 'placeholder', intents: 513 } }));
  if (op === 9) die();
  if (op === 0 && t === 'MESSAGE_CREATE') handle(d);
});
