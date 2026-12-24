// An ordinary app on Slack's own library: nothing here knows Lenticel.
//
// Answers "trial <n>" with a message, adds a reaction, and edits its answer. "/double <n>" is
// answered at once.
import bolt from '@slack/bolt';

// Lenticel puts the real tokens in. The trial writes its messages with the token of this app too.
const app = new bolt.App({ token: 'xoxb-placeholder', appToken: 'xapp-placeholder', socketMode: true, ignoreSelf: false });

app.message(/^trial (\d+)$/, async ({ context, message, client }) => {
  const number = context.matches[1];
  const { channel, ts } = message;
  const text = `answer ${number} (${Math.random().toString(36).slice(2, 8)})`;
  const answer = await client.chat.postMessage({ channel, text });
  await client.reactions.add({ channel, timestamp: ts, name: 'white_check_mark' });
  await client.chat.update({ channel, ts: answer.ts, text: `${text} done` });
});

app.command('/double', async ({ command, ack }) => {
  await ack(`${2 * Number(command.text)}`);
});

await app.start();
console.log('app: ready');
