// A small bot that speaks Telegram's Bot API itself. Nothing here knows Lenticel.
//
// "say x" is answered, "die-before x" and "die-after x" also kill the bot before or after that, but
// only the first time, and "lose x" loses the answer that brought it, once.
import { existsSync, writeFileSync } from 'node:fs';

const API = 'https://api.telegram.org/bot42:placeholder';
function isFirst(text) {
  const mark = `${process.env.MARKS}/${text.replaceAll(' ', '_')}`;
  if (existsSync(mark)) return false;
  writeFileSync(mark, '');
  return true;
}
const call = (method, body) => fetch(`${API}/${method}`, {
  method: 'POST',
  headers: { 'content-type': 'application/json' },
  body: JSON.stringify(body),
}).then((response) => response.json());

async function handle(text) {
  const [verb, name] = text.split(' ');
  if (verb === 'die-before' && isFirst(text)) process.kill(process.pid, 'SIGKILL');
  await call('sendMessage', { chat_id: 1, text: name });
  if (verb === 'die-after' && isFirst(text)) process.kill(process.pid, 'SIGKILL');
}

await call('deleteWebhook', { drop_pending_updates: true });
await call('getUpdates', { offset: -1 });
const hook = await call('setWebhook', { url: 'https://example.com' });
if (hook.ok) throw new Error('the updates would go elsewhere');
let offset;
for (;;) {
  const { result } = await call('getUpdates', { offset, timeout: 2, allowed_updates: ['message'] });
  for (const { update_id, message } of result) {
    if (message.text.startsWith('lose') && isFirst(message.text)) break;
    offset = update_id + 1;
    handle(message.text);
  }
}
