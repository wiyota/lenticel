// Discord's REST API with the token of the test bot.
import { readFileSync } from 'node:fs';
import { homedir } from 'node:os';
import { join } from 'node:path';
import { setTimeout as sleep } from 'node:timers/promises';

const API = `${process.env.DISCORD_API ?? 'https://discord.com'}/api/v10`;
export const TOKEN_FILE = process.env.DISCORD_TOKEN_FILE ?? join(homedir(), '.config/lenticel/discord-token');
export const token = readFileSync(TOKEN_FILE, 'utf8').trim();

export async function call(method, path, body, headers = { authorization: `Bot ${token}` }) {
  for (;;) {
    const response = await fetch(`${API}${path}`, {
      method,
      headers: {
        ...headers,
        'content-type': 'application/json',
        'user-agent': 'DiscordBot (lenticel-trial, 0.0.1)',
      },
      body: body && JSON.stringify(body),
    });
    if (response.status === 429) {
      await sleep((await response.json()).retry_after * 1000);
      continue;
    }
    // Paths of webhooks contain their secret.
    if (!response.ok) throw new Error(`${method} ${path.split('/')[1]}: ${response.status} ${await response.text()}`);
    return response.status === 204 ? undefined : response.json();
  }
}

/** A new channel in the only server of the bot. The caller deletes it. */
export async function makeChannel() {
  const guilds = await call('GET', '/users/@me/guilds');
  if (guilds.length !== 1) throw new Error(`the bot has to be in one server, but is in ${guilds.length}`);
  return call('POST', `/guilds/${guilds[0].id}/channels`, { name: `lenticel-trial-${Date.now()}`, type: 0 });
}
