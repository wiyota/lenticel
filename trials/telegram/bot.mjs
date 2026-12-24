// An ordinary bot on grammY: nothing here knows Lenticel.
//
// Answers "trial <n>" with a message, adds a reaction, and edits its answer.
import { Bot } from 'grammy';

// Lenticel puts the real token in.
const bot = new Bot('42:placeholder');

bot.hears(/^trial (\d+)$/, async (context) => {
  const text = `answer ${context.match[1]} (${Math.random().toString(36).slice(2, 8)})`;
  const answer = await context.reply(text);
  await context.react('👍');
  await context.api.editMessageText(context.chat.id, answer.message_id, `${text} done`);
});

await bot.start({ onStart: () => console.log('bot: ready') });
