// The real Slack, or another one at SLACK_API, with the tokens of the test app.
import { readFileSync } from 'node:fs';
import { homedir } from 'node:os';
import { join } from 'node:path';
import { setTimeout as sleep } from 'node:timers/promises';

const API = process.env.SLACK_API ?? 'https://slack.com';
export const TOKEN_FILE = process.env.SLACK_TOKEN_FILE ?? join(homedir(), '.config/lenticel/slack-tokens');

export class RealSlack {
  url = process.env.SLACK_API;

  constructor(file = TOKEN_FILE) {
    this.tokens = file;
    [this.appToken, this.botToken] = readFileSync(file, 'utf8').trim().split(/\s+/);
  }

  /** Makes the channel for the trial. The app is in it then. */
  async listen() {
    const { channel } = await this.call('conversations.create', { name: `lenticel-trial-${Date.now()}` });
    this.channel = channel.id;
  }

  /** Slack lets apps archive channels, but not delete them. */
  async close() {
    if (!process.env.KEEP) await this.call('conversations.archive', { channel: this.channel });
  }

  async call(method, args = {}, token = this.botToken) {
    for (;;) {
      const response = await fetch(`${API}/api/${method}`, {
        method: 'POST',
        headers: { authorization: `Bearer ${token}` },
        body: new URLSearchParams(args),
      });
      if (response.status === 429) {
        await sleep(Number(response.headers.get('retry-after') ?? 1) * 1000);
        continue;
      }
      const answer = await response.json();
      if (!answer.ok) throw new Error(`${method}: ${answer.error}`);
      return answer;
    }
  }

  /** Address for a connection of Socket Mode. */
  async link() {
    return (await this.call('apps.connections.open', {}, this.appToken)).url;
  }

  say(text, more = {}) {
    return this.call('chat.postMessage', { channel: this.channel, text, ...more });
  }

  async messages() {
    const all = [];
    let cursor;
    do {
      const page = await this.call('conversations.history', { channel: this.channel, limit: 200, ...(cursor && { cursor }) });
      all.push(...page.messages);
      cursor = page.response_metadata?.next_cursor;
    } while (cursor);
    return all.map(({ ts, text, reactions = [] }) => ({ ts, text, reactions: reactions.map(({ name }) => name) }));
  }
}
