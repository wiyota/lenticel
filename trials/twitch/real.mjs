// The real Twitch, or another one at TWITCH_API, with the credentials of a test app.
import { readFileSync } from 'node:fs';
import { homedir } from 'node:os';
import { join } from 'node:path';

/** The app's id, its secret and a refresh token, one a line. */
export const CREDENTIALS = process.env.TWITCH_CREDENTIALS ?? join(homedir(), '.config/lenticel/twitch-credentials');
const at = (host) => process.env.TWITCH_API ?? `https://${host}`;

/** Asks for a token with the parameters `form`. */
export async function token(form, path = 'token') {
  const response = await fetch(`${at('id.twitch.tv')}/oauth2/${path}`, { method: 'POST', body: new URLSearchParams(form) });
  return { status: response.status, ...await response.json() };
}

export class RealTwitch {
  socketUrl = process.env.TWITCH_API ? `${process.env.TWITCH_API.replace('http', 'ws')}/ws` : 'wss://eventsub.wss.twitch.tv/ws';

  constructor(file = CREDENTIALS) {
    [this.id, this.secret, this.refreshToken] = readFileSync(file, 'utf8').trim().split(/\s+/);
  }

  refresh() {
    return token({ client_id: this.id, client_secret: this.secret, grant_type: 'refresh_token', refresh_token: this.refreshToken });
  }

  async logIn() {
    const answer = await this.refresh();
    if (!answer.access_token) throw new Error(`Twitch says ${answer.message}`);
    this.token = answer.access_token;
    this.user = (await this.call('GET', 'users')).data[0].id;
  }

  /** Returns the answer with its status and headers. */
  async call(method, path, body) {
    const response = await fetch(`${at('api.twitch.tv')}/helix/${path}`, {
      method,
      headers: { authorization: `Bearer ${this.token}`, 'client-id': this.id, 'content-type': 'application/json' },
      ...(body && { body: JSON.stringify(body) }),
    });
    const text = await response.text();
    return { status: response.status, headers: Object.fromEntries(response.headers), ...(text && JSON.parse(text)) };
  }

  say(message) {
    return this.call('POST', 'chat/messages', { broadcaster_id: this.user, sender_id: this.user, message });
  }
}
