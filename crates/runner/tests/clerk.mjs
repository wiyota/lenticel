// A small program that takes jobs, as requests to its own server. Nothing here knows Lenticel.
//
// "say x" is passed on, "die-before x" and "die-after x" also kill the program before or after
// that, but only the first time, and "die-always x" does each time. With `TELEGRAM`, it handles
// updates of a bot there the same way.
import { randomUUID } from 'node:crypto';
import { existsSync, writeFileSync } from 'node:fs';
import { createServer } from 'node:http';

function isFirst(text) {
  const mark = `${process.env.MARKS}/${text.replaceAll(' ', '_')}`;
  if (existsSync(mark)) return false;
  writeFileSync(mark, '');
  return true;
}
const post = (url, body) => fetch(url, {
  method: 'POST',
  headers: { 'content-type': 'application/json' },
  body: JSON.stringify(body),
}).then((response) => response.json());
const die = () => process.kill(process.pid, 'SIGKILL');

async function handle(text) {
  const [verb, name] = text.split(' ');
  if (verb === 'die-before' && isFirst(text)) die();
  const id = randomUUID();
  await post('https://api.example.com/say', { name, id });
  if (verb === 'die-always' || (verb === 'die-after' && isFirst(text))) die();
  return `did ${name} as ${id}`;
}

createServer(async (request, response) => {
  let text = '';
  for await (const chunk of request) text += chunk;
  response.setHeader('x-path', request.url);
  response.end(await handle(text));
}).listen(Number(process.env.PORT));

if (process.env.TELEGRAM) {
  let offset;
  for (;;) {
    const { result } = await post('https://api.telegram.org/bot42:placeholder/getUpdates', { offset, timeout: 2 });
    for (const { update_id, message } of result) {
      offset = update_id + 1;
      handle(message.text);
    }
  }
}
