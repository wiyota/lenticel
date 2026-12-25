// A simulated Discord: as much of the Gateway and the REST API as the trial and its bot need.
//
// A session replays what a connection missed, as the real one does. Connections are cut at random.
import { writeFileSync } from 'node:fs';
import { createServer } from 'node:http';
import { setTimeout as sleep } from 'node:timers/promises';
import { WebSocketServer } from 'ws';

const TOKEN = 'real';
const GUILD = '100';
const BOT = { id: '200', username: 'bot', discriminator: '0000', global_name: null, avatar: null, bot: true };
/** Milliseconds from a request to what it does, and from there to its answer. */
const LATENCY = 40;
const Op = { EVENT: 0, HEARTBEAT: 1, IDENTIFY: 2, RESUME: 6, INVALID: 9, HELLO: 10, ACK: 11 };

export class Discord {
  #channels = new Map();
  #messages = [];
  /** Messages by the nonce that they were sent with, if Discord was asked to check that. */
  #nonces = new Map();
  /** Events of each session, and the connection that has it. */
  #sessions = new Map();
  #sockets = new Set();
  #numbers = 1000;
  counts = { sessions: 0, resumed: 0, cut: 0, sameNonce: 0, refused: 0 };

  /**
   * @param tokenFile where to write the token of the bot
   * @param life how long a connection stays open, in milliseconds
   */
  constructor(tokenFile, life) {
    writeFileSync(tokenFile, TOKEN);
    this.life = life;
    this.http = createServer((request, response) => this.#request(request, response));
    new WebSocketServer({ server: this.http }).on('connection', (socket) => this.#connected(socket));
  }

  async listen() {
    await new Promise((resolve) => this.http.listen(0, '127.0.0.1', resolve));
    this.address = `127.0.0.1:${this.http.address().port}`;
  }

  #next() {
    this.#numbers += 1;
    return String(this.#numbers);
  }

  #connected(socket) {
    this.#sockets.add(socket);
    const send = (op, d) => socket.send(JSON.stringify({ op, d }));
    send(Op.HELLO, { heartbeat_interval: 41_250 });
    const cut = setTimeout(() => {
      this.counts.cut += 1;
      socket.terminate();
    }, this.life());
    socket.on('close', () => {
      clearTimeout(cut);
      this.#sockets.delete(socket);
    });
    socket.on('message', (text) => {
      const { op, d } = JSON.parse(text);
      if (op === Op.HEARTBEAT) send(Op.ACK);
      if (op !== Op.IDENTIFY && op !== Op.RESUME) return;
      if (d.token !== TOKEN) {
        this.counts.refused += 1;
        socket.close(4004);
      } else if (op === Op.IDENTIFY) this.#identified(socket);
      else if (this.#sessions.has(d.session_id)) this.#resumed(socket, d);
      else send(Op.INVALID, false);
    });
  }

  #identified(socket) {
    this.counts.sessions += 1;
    const id = `session-${this.counts.sessions}`;
    const session = { events: [], socket };
    this.#sessions.set(id, session);
    this.#tell(session, 'READY', {
      v: 10, user: BOT, session_id: id, resume_gateway_url: `ws://${this.address}`,
      application: { id: BOT.id, flags: 0 }, guilds: [{ id: GUILD, unavailable: true }],
    });
    this.#tell(session, 'GUILD_CREATE', {
      id: GUILD, name: 'trial', owner_id: '1', member_count: 1, large: false, unavailable: false,
      channels: [...this.#channels.values()], threads: [], members: [], presences: [], voice_states: [],
      roles: [{ id: GUILD, name: '@everyone', permissions: '8', position: 0, color: 0 }],
      emojis: [], stickers: [], stage_instances: [], guild_scheduled_events: [], features: [],
    });
  }

  #resumed(socket, { session_id: id, seq }) {
    this.counts.resumed += 1;
    const session = this.#sessions.get(id);
    session.socket = socket;
    for (const event of session.events.slice(seq)) socket.send(event);
    this.#tell(session, 'RESUMED', {});
  }

  #tell(session, t, d) {
    const event = JSON.stringify({ op: Op.EVENT, t, s: session.events.length + 1, d });
    session.events.push(event);
    if (session.socket.readyState === session.socket.OPEN) session.socket.send(event);
  }

  #say(channel, author, content, more) {
    const message = {
      id: this.#next(), channel_id: channel, author, content, timestamp: new Date().toISOString(),
      edited_timestamp: null, tts: false, mention_everyone: false, mentions: [], mention_roles: [],
      attachments: [], embeds: [], reactions: [], pinned: false, type: 0, ...more,
    };
    this.#messages.push(message);
    for (const session of this.#sessions.values()) {
      this.#tell(session, 'MESSAGE_CREATE', { ...message, guild_id: GUILD });
    }
    return message;
  }

  async #request(request, response) {
    const chunks = [];
    for await (const chunk of request) chunks.push(chunk);
    const { pathname, searchParams } = new URL(request.url, 'http://discord');
    const body = await new Response(chunks.length ? Buffer.concat(chunks) : null, {
      headers: { 'content-type': request.headers['content-type'] ?? 'text/plain' },
    });
    await sleep(LATENCY);
    const isAllowed = pathname.includes('/webhooks/') || request.headers.authorization === `Bot ${TOKEN}`;
    if (!isAllowed) this.counts.refused += 1;
    const answer = isAllowed
      ? await this.#answer(request.method, pathname.replace('/api/v10', ''), body, searchParams)
      : { status: 401, json: { message: '401: Unauthorized' } };
    await sleep(LATENCY);
    if (answer.json === undefined) response.writeHead(answer.status).end();
    else response.writeHead(answer.status ?? 200, { 'content-type': 'application/json' }).end(JSON.stringify(answer.json));
  }

  /** What a request does, and its answer. */
  async #answer(method, path, body, search) {
    const [, kind, id, part, number, , emoji] = path.split('/');
    const at = `${method} /${kind}/${part ?? ''}`;
    if (path === '/gateway/bot') {
      const limit = { total: 1000, remaining: 999, reset_after: 0, max_concurrency: 1 };
      return { json: { url: `ws://${this.address}`, shards: 1, session_start_limit: limit } };
    }
    if (path === '/users/@me/guilds') return { json: [{ id: GUILD, name: 'trial' }] };
    if (at === 'POST /guilds/channels') {
      const channel = { ...await body.json(), id: this.#next(), guild_id: GUILD, position: 0, permission_overwrites: [] };
      this.#channels.set(channel.id, channel);
      return { json: channel };
    }
    if (at === 'POST /channels/webhooks') return { json: { id, token: 'secret' } };
    if (kind === 'webhooks') {
      const author = { ...BOT, id, username: 'trial' };
      return { json: this.#say(id, author, (await body.json()).content, { webhook_id: id }) };
    }
    if (at === 'GET /channels/messages') {
      const before = Number(search.get('before') ?? Infinity);
      return { json: this.#messages.filter((message) => Number(message.id) < before).slice(-100).toReversed() };
    }
    if (at === 'POST /channels/messages') return { json: await this.#post(id, body) };
    const message = this.#messages.find((other) => other.id === number);
    if (at === 'PATCH /channels/messages' && message) {
      message.content = (await body.json()).content;
      return { json: message };
    }
    if (at === 'PUT /channels/messages' && message) {
      message.reactions = [{ emoji: { id: null, name: decodeURIComponent(emoji) }, count: 1, me: true }];
      return { status: 204 };
    }
    if (method === 'DELETE') return { json: {} };
    return { status: 404, json: { message: `no ${method} ${path}` } };
  }

  async #post(channel, body) {
    const isForm = body.headers.get('content-type').startsWith('multipart/');
    const form = isForm ? await body.formData() : null;
    const { content, nonce, enforce_nonce: isChecked } = isForm ? JSON.parse(form.get('payload_json')) : await body.json();
    if (isChecked && this.#nonces.has(nonce)) {
      this.counts.sameNonce += 1;
      return this.#nonces.get(nonce);
    }
    const files = form ? [...form.values()].filter((value) => value instanceof File) : [];
    const attachments = files.map(({ name, size }) => ({ id: this.#next(), filename: name, size, url: '', proxy_url: '' }));
    const message = this.#say(channel, BOT, content, { nonce, attachments });
    if (isChecked) this.#nonces.set(nonce, message);
    return message;
  }
}
