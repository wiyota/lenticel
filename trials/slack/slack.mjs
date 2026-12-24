// A simulated Slack: as much of the Web API and of Socket Mode as the trial needs.
//
// It behaves as badly as the real one may. An envelope goes to any one of the open connections. An
// event without a reply comes again in a new envelope, a few times. Some come again although they
// had one. Connections are closed after a while, with a warning before.
import { createServer } from 'node:http';
import { writeFileSync } from 'node:fs';
import { setTimeout as sleep } from 'node:timers/promises';
import { WebSocketServer } from 'ws';

const APP_TOKEN = 'xapp-real';
const BOT_TOKEN = 'xoxb-real';
/** How long Slack waits for a reply. */
const PATIENCE = 3000;
/** Pauses before an event comes again. The real ones over HTTP are 0, 1 and 5 minutes. */
const RETRIES = [0, 6000, 30_000];
const REPEATED = 0.2;
/** Milliseconds from a request to what it does, and from there to its answer. */
const LATENCY = 40;

export class Slack {
  #messages = [];
  /** Event ids that went without a reply to the end. */
  lost = [];
  refused = 0;
  repeated = 0;
  retried = 0;
  connections = 0;
  #sockets = new Set();
  #waiting = new Map();
  #numbers = 0;

  /**
   * @param life shortest and longest time a connection stays open, in milliseconds.
   * @param tokens where to write the tokens of the app.
   */
  constructor(life, tokens) {
    this.life = life;
    this.tokens = tokens;
    writeFileSync(tokens, `${APP_TOKEN}\n${BOT_TOKEN}\n`);
    this.http = createServer((request, response) => this.#request(request, response));
    new WebSocketServer({ server: this.http }).on('connection', (socket) => this.#connected(socket));
  }

  async listen() {
    await new Promise((resolve) => this.http.listen(0, '127.0.0.1', resolve));
    this.url = `http://127.0.0.1:${this.http.address().port}`;
  }

  async close() {}

  counts() {
    const { lost, refused, repeated, retried, connections } = this;
    return { givenUp: lost.length, retried, repeated, connections, refused };
  }

  async messages() {
    return this.#messages;
  }

  #next(prefix) {
    this.#numbers += 1;
    return `${prefix}${this.#numbers}`;
  }

  /** Someone writes `text`. */
  say(text, user = 'U1') {
    const ts = `${Date.now() / 1000}`.padEnd(14, '0') + this.#next('');
    this.#messages.push({ ts, text, reactions: [] });
    const event = { type: 'message', channel: 'C1', channel_type: 'channel', user, text, ts, event_ts: ts };
    const payload = {
      type: 'event_callback', event_id: this.#next('Ev'), event_time: Math.floor(Date.now() / 1000),
      team_id: 'T1', api_app_id: 'A1', event,
      authorizations: [{ team_id: 'T1', user_id: 'UBOT', is_bot: true, is_enterprise_install: false }],
    };
    this.#deliver(payload, 0);
    return ts;
  }

  /** A user sends a command. Returns what the app answers, or nothing if it is too late. */
  async command(command, text) {
    const payload = {
      command, text, team_id: 'T1', user_id: 'U1', channel_id: 'C1', api_app_id: 'A1',
      response_url: 'https://hooks.slack.com/commands/T1/1/secret', trigger_id: '1.1.1',
    };
    return this.#send({ type: 'slash_commands', payload, accepts_response_payload: true });
  }

  async #deliver(payload, attempt) {
    const again = attempt && { retry_attempt: attempt, retry_reason: 'timeout' };
    const reply = await this.#send({ type: 'events_api', payload, accepts_response_payload: false, ...again });
    if (reply) {
      if (Math.random() < REPEATED) {
        this.repeated += 1;
        this.#send({ type: 'events_api', payload, accepts_response_payload: false, retry_attempt: 1, retry_reason: 'timeout' });
      }
    } else if (attempt < RETRIES.length) {
      this.retried += 1;
      setTimeout(() => this.#deliver(payload, attempt + 1), RETRIES[attempt]);
    } else this.lost.push(payload.event_id);
  }

  async #send(envelope) {
    const sockets = [...this.#sockets];
    const socket = sockets[Math.floor(Math.random() * sockets.length)];
    if (!socket) return undefined;
    const envelope_id = this.#next('envelope-');
    socket.send(JSON.stringify({ envelope_id, ...envelope }));
    return new Promise((resolve) => {
      this.#waiting.set(envelope_id, resolve);
      setTimeout(() => {
        this.#waiting.delete(envelope_id);
        resolve(undefined);
      }, PATIENCE);
    });
  }

  #connected(socket) {
    this.connections += 1;
    socket.send(JSON.stringify({ type: 'hello', num_connections: this.#sockets.size + 1, connection_info: { app_id: 'A1' } }));
    this.#sockets.add(socket);
    const pings = setInterval(() => socket.ping(), 10_000);
    const [shortest, longest] = this.life;
    const refresh = setTimeout(() => {
      socket.send(JSON.stringify({ type: 'disconnect', reason: 'warning' }));
      setTimeout(() => {
        this.#sockets.delete(socket);
        socket.send(JSON.stringify({ type: 'disconnect', reason: 'refresh_requested' }));
        // What was sent may still be answered.
        setTimeout(() => socket.close(), 200);
      }, 2000);
    }, shortest + Math.random() * (longest - shortest));
    socket.on('message', (text) => {
      const reply = JSON.parse(text);
      this.#waiting.get(reply.envelope_id)?.(reply);
    });
    socket.on('error', () => {});
    socket.on('close', () => {
      this.#sockets.delete(socket);
      clearInterval(pings);
      clearTimeout(refresh);
    });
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
    await sleep(LATENCY);
    const answer = this.#answer(request.url, request.headers.authorization, args);
    await sleep(LATENCY);
    response.setHeader('content-type', 'application/json');
    response.end(JSON.stringify(answer));
  }

  #answer(path, token, args) {
    const method = path.replace('/api/', '');
    if (token !== `Bearer ${method === 'apps.connections.open' ? APP_TOKEN : BOT_TOKEN}`) {
      this.refused += 1;
      return { ok: false, error: 'invalid_auth' };
    }
    const message = this.#messages.find(({ ts }) => ts === (args.ts ?? args.timestamp));
    switch (method) {
      case 'apps.connections.open':
        return { ok: true, url: `${this.url.replace('http', 'ws')}/link?ticket=${this.#next('')}` };
      case 'auth.test':
        return { ok: true, team_id: 'T1', user_id: 'UBOT', bot_id: 'BBOT' };
      case 'chat.postMessage': {
        const ts = this.say(args.text, 'UBOT');
        return { ok: true, channel: args.channel, ts, message: { text: args.text } };
      }
      case 'chat.update':
        message.text = args.text;
        return { ok: true, channel: args.channel, ts: args.ts, text: args.text };
      case 'reactions.add':
        if (message.reactions.includes(args.name)) return { ok: false, error: 'already_reacted' };
        message.reactions.push(args.name);
        return { ok: true };
      case 'conversations.create':
        return { ok: true, channel: { id: 'C1' } };
      case 'conversations.archive':
        return { ok: true };
      case 'conversations.history':
        return {
          ok: true,
          messages: this.#messages.map(({ reactions, ...rest }) => ({ ...rest, reactions: reactions.map((name) => ({ name })) })),
        };
      default:
        return { ok: false, error: 'unknown_method' };
    }
  }
}
