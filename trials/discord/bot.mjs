// An ordinary bot: nothing here knows Lenticel.
//
// Answers "trial <n>" of a webhook with a message, every fifth time with a file, adds a
// reaction, and edits its answer.
import { AttachmentBuilder, Client, Events, GatewayIntentBits } from 'discord.js';

const { Guilds, GuildMessages, MessageContent } = GatewayIntentBits;
const client = new Client({ intents: [Guilds, GuildMessages, MessageContent] });

client.once(Events.ClientReady, () => console.log('bot: ready'));
client.on(Events.Error, (error) => console.log('bot: error', error.message));
client.on(Events.MessageCreate, async (message) => {
  const number = message.webhookId && /^trial (\d+)$/.exec(message.content)?.[1];
  if (!number) return;
  const content = `answer ${number} (${Math.random().toString(36).slice(2, 8)})`;
  const files = number % 5 === 0
    ? [new AttachmentBuilder(Buffer.from(`file ${number}`), { name: 'answer.txt' })]
    : [];
  const answer = await message.channel.send({ content, files });
  await message.react('✅');
  await answer.edit(`${content} done`);
});

// Lenticel puts the real token in.
client.login('placeholder');
