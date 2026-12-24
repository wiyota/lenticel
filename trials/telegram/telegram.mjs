// A simulated Telegram: as much of the Bot API as the trial needs.
//
// It keeps an update until a later one is asked for, and answers only the newest of several
// requests for updates, as the real one does.
import { createServer } from 'node:http';
import { writeFileSync } from 'node:fs';
import { setTimeout as sleep } from 'node:timers/promises';

const TOKEN = '42:real';
/** Milliseconds from a request to what it does, and from there to its answer. */
const LATENCY = 40;
const CHAT = { id: 5, type: 'private', first_name: 'Ada' };
const BOT = {
  id: 42, is_bot: true, first_name: 'Trial', username: 'trial_bot', can_join_groups: true,
  can_read_all_group_messages: true, supports_inline_queries: false, can_connect_to_business: false,
  has_main_web_app: false,
};
const failed = (error_code, description) => ({ ok: false, error_code, description });

export class Telegram {
  #messages = [];
  #updates = [];
  #next = 1000;
  /** Answers the open request for updates. */
  #answer = () => {};
  refused = 0;
  conflicts = 0;
  /** How often an update was given out again because nobody asked for a later one. */
  again = 0;
  #given = new Set();

  /** @param tokens where to write the token of the bot */
  constructor(tokens) {
    this.tokens = tokens;
    writeFileSync(tokens, `${TOKEN}\n`);
    this.http = createServer((request, response) => this.#request(request, response));
  }

  async listen() {
    await new Promise((resolve) => this.http.listen(0, '127.0.0.1', resolve));
    this.url = `http://127.0.0.1:${this.http.address().port}`;
  }

  counts() {
    const { refused, conflicts, again } = this;
    return { givenAgain: again, conflicts, refused, unconfirmed: this.#updates.length };
  }

  get messages() {
    return this.#messages;
  }

  #add(text) {
    const message = { message_id: this.#messages.length + 1, date: Math.floor(Date.now() / 1000), text, reactions: [] };
    this.#messages.push(message);
    return message;
  }

  #shown({ reactions, ...message }, from) {
    return { ...message, chat: CHAT, from };
  }

  /** Someone writes `text`. */
  say(text) {
    const message = this.#shown(this.#add(text), { id: 5, is_bot: false, first_name: 'Ada' });
    this.#updates.push({ update_id: this.#next, message });
    this.#next += 1;
    this.#answer();
  }

  async #getUpdates({ offset, timeout = 0, limit = 100 }) {
    this.#answer('conflict');
    this.#updates = this.#updates.filter(({ update_id }) => update_id >= (offset ?? 0));
    let is = 'ready';
    if (!this.#updates.length) {
      let answer;
      is = await new Promise((resolve) => {
        answer = resolve;
        this.#answer = answer;
        setTimeout(resolve, timeout * 1000);
      });
      // Another request may be open by now.
      if (this.#answer === answer) this.#answer = () => {};
    }
    if (is === 'conflict') {
      this.conflicts += 1;
      return failed(409, 'Conflict: terminated by other getUpdates request; make sure that only one bot instance is running');
    }
    const result = this.#updates.slice(0, limit);
    for (const { update_id } of result) {
      if (this.#given.has(update_id)) this.again += 1;
      this.#given.add(update_id);
    }
    return { ok: true, result };
  }

  async #request(request, response) {
    const chunks = [];
    try {
      for await (const chunk of request) chunks.push(chunk);
    } catch {
      return;
    }
    const type = request.headers['content-type'] ?? '';
    const body = Buffer.concat(chunks).toString();
    const args = type.includes('json') ? JSON.parse(body || '{}') : Object.fromEntries(new URLSearchParams(body));
    const [, token, method] = request.url.split('/');
    let answer;
    if (token !== `bot${TOKEN}`) {
      this.refused += 1;
      answer = failed(401, 'Unauthorized');
    } else if (method === 'getUpdates') {
      answer = await this.#getUpdates(args);
    } else {
      await sleep(LATENCY);
      answer = this.#carryOut(method, args);
      await sleep(LATENCY);
    }
    response.statusCode = answer.error_code ?? 200;
    response.setHeader('content-type', 'application/json');
    response.end(JSON.stringify(answer));
  }

  #carryOut(method, args) {
    const message = this.#messages[Number(args.message_id) - 1];
    switch (method) {
      case 'getMe':
        return { ok: true, result: BOT };
      case 'sendMessage':
        return { ok: true, result: this.#shown(this.#add(args.text), BOT) };
      case 'editMessageText':
        if (message.text === args.text) {
          return failed(400, 'Bad Request: message is not modified: specified new message content and reply markup are exactly the same as a current content and reply markup of the message');
        }
        message.text = args.text;
        return { ok: true, result: this.#shown(message, BOT) };
      case 'setMessageReaction':
        message.reactions = ['👍'];
        return { ok: true, result: true };
      default:
        return failed(404, 'Not Found');
    }
  }
}
