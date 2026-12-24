"""The same bot as bot.mjs, on TwitchIO. Nothing here knows Lenticel."""

import asyncio
import re
import secrets

import twitchio
from twitchio import eventsub

CHANNEL = BOT = "42"


class Bot(twitchio.Client):
    async def setup_hook(self):
        # Lenticel puts the real token in.
        await self.add_token("placeholder", "placeholder")
        chat = eventsub.ChatMessageSubscription(broadcaster_user_id=CHANNEL, user_id=BOT)
        await self.subscribe_websocket(chat, token_for=BOT)
        rewards = eventsub.ChannelPointsRedeemAddSubscription(broadcaster_user_id=CHANNEL)
        await self.subscribe_websocket(rewards, token_for=BOT)
        print("bot: ready", flush=True)

    async def event_message(self, payload):
        if found := re.fullmatch(r"trial (\d+)", payload.text):
            text = f"answer {found[1]} ({secrets.token_hex(3)})"
            await payload.broadcaster.send_message(text, sender=BOT, token_for=BOT)

    async def event_custom_redemption_add(self, payload):
        await payload.fulfill(token_for=BOT)


async def main():
    async with Bot(client_id="app", client_secret="placeholder", bot_id=BOT) as bot:
        await bot.start(with_adapter=False, load_tokens=False, save_tokens=False)


asyncio.run(main())
