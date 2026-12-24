"""The same bot as bot.mjs, on python-telegram-bot. Nothing here knows Lenticel."""

import secrets

from telegram.ext import Application, MessageHandler, filters


async def answer(update, context):
    text = f"answer {context.matches[0].group(1)} ({secrets.token_hex(3)})"
    sent = await update.message.reply_text(text)
    await update.message.set_reaction("👍")
    await context.bot.edit_message_text(f"{text} done", sent.chat.id, sent.message_id)


async def ready(_):
    print("bot: ready", flush=True)


# Lenticel puts the real token in.
bot = Application.builder().token("42:placeholder").post_init(ready).build()
bot.add_handler(MessageHandler(filters.Regex(r"^trial (\d+)$"), answer))
bot.run_polling()
