// A simulated Twitch: as much of EventSub, the API and the tokens as the trial needs.
//
// It sends an event to each session that is subscribed to it, once, and never again. What is sent while
// a session is away is lost to that one, as at the real one.
import { createServer } from 'node:http';
import { randomUUID } from 'node:crypto';
import { writeFileSync } from 'node:fs';
import { setTimeout as sleep } from 'node:timers/promises';
import { WebSocketServer } from 'ws';

const APP = { id: 'app', secret: 'app-secret', refresh: 'refresh-real' };
/** Milliseconds from a request to what it does, and from there to its answer. */
const LATENCY = 40;
/** How long a session may be without a subscription. */
const UNUSED = 10_000;
/** How many sessions with subscriptions a user may have, and how many equal subscriptions. */
const MOST = 3;
/** How long the chat drops what it was just told. */
const SAME = 30_000;
export const CHAT = 'channel.chat.message';
const UPDATE = 'channel.update';
export const REDEMPTION = 'channel.channel_points_custom_reward_redemption.add';

const user = (as, id, login) => ({ [`${as}user_id`]: id, [`${as}user_login`]: login, [`${as}user_name`]: login });
/** The bot acts for the owner of the channel, whose token it has. */
const BOT = user('', '42', 'trial_bot');
const CHANNEL = user('broadcaster_', BOT.user_id, BOT.user_login);
const REWARD = { id: randomUUID(), title: 'Trial', cost: 100, prompt: '' };
const frame = (message_type, payload, about = {}) => ({
  metadata: { message_id: randomUUID(), message_type, message_timestamp: new Date().toISOString(), ...about },
  payload,
});

export class Twitch {
  #tokens = new Set();
  #sessions = new Set();
  #recent = new Map();
  #title = 'Trial';
  messages = [];
  redemptions = [];
  counts = { refused: 0, sessions: 0, cut: 0, moved: 0, heardByNobody: 0, tooMany: 0, sameDropped: 0, talkedBack: 0 };

  /** @param credentials where to write what the app logs in with */
  constructor(credentials) {
    this.credentials = credentials;
    writeFileSync(credentials, `${APP.id}\n${APP.secret}\n${APP.refresh}\n`);
    this.http = createServer((request, response) => this.#request(request, response));
    this.sockets = new WebSocketServer({ server: this.http, path: '/ws' });
    this.sockets.on('connection', (socket, request) => this.#connected(socket, new URL(request.url, this.url)));
  }

  async listen() {
    await new Promise((resolve) => this.http.listen(0, '127.0.0.1', resolve));
    this.url = `http://127.0.0.1:${this.http.address().port}`;
  }

  #connected(socket, url) {
    const moved = [...this.#sessions].find(({ id }) => id === url.searchParams.get('moved'));
    const session = moved ?? { id: randomUUID(), subscriptions: [] };
    const former = session.socket;
    session.socket = socket;
    const every = Number(url.searchParams.get('keepalive_timeout_seconds') ?? 10);
    const say = (message) => socket.send(JSON.stringify(message));
    say(frame('session_welcome', {
      session: {
        id: session.id, status: 'connected', keepalive_timeout_seconds: every, reconnect_url: null,
        connected_at: new Date().toISOString(),
      },
    }));
    if (former) {
      this.counts.moved += 1;
      former.close(4004);
    } else {
      this.counts.sessions += 1;
      this.#sessions.add(session);
    }
    const alive = setInterval(() => say(frame('session_keepalive', {})), every * 1000);
    const unused = setTimeout(() => { if (!session.subscriptions.length) socket.close(4003); }, UNUSED);
    socket.on('message', () => {
      this.counts.talkedBack += 1;
      socket.close(4001);
    });
    socket.on('close', () => {
      clearInterval(alive);
      clearTimeout(unused);
      if (session.socket === socket) this.#sessions.delete(session);
    });
    socket.on('error', () => {});
  }

  /** Something happened: `event` of the kind `type`. */
  #tell(type, event) {
    let heard = 0;
    for (const { socket, subscriptions } of this.#sessions) {
      const subscription = subscriptions.find((one) => one.type === type);
      if (!subscription) continue;
      heard += 1;
      const about = { subscription_type: type, subscription_version: subscription.version };
      socket.send(JSON.stringify(frame('notification', { subscription, event }, about)));
    }
    if (!heard) this.counts.heardByNobody += 1;
  }

  /** `chatter` writes `text`. */
  say(text, chatter = user('chatter_', '7', 'bob')) {
    const message = { message_id: randomUUID(), text };
    this.messages.push(message);
    this.#tell(CHAT, {
      ...CHANNEL, ...chatter, message_id: message.message_id,
      message: { text, fragments: [{ type: 'text', text, cheermote: null, emote: null, mention: null }] },
      channel_points_animation_id: null, color: '#00FF7F', badges: [], message_type: 'text', cheer: null, reply: null,
      channel_points_custom_reward_id: null, source_broadcaster_user_id: null, source_broadcaster_user_login: null,
      source_broadcaster_user_name: null, source_message_id: null, source_badges: null, is_source_only: null,
    });
    return message;
  }

  /** Someone redeems the reward of the channel. */
  redeem(user_input) {
    const redemption = { id: randomUUID(), user_input, fulfilled: 0 };
    this.redemptions.push(redemption);
    this.#tell(REDEMPTION, {
      id: redemption.id, ...CHANNEL, ...user('', '7', 'bob'), user_input, status: 'unfulfilled', reward: REWARD,
      redeemed_at: new Date().toISOString(),
    });
  }

  /** Cuts one session off, or has it move to another connection. */
  disturb() {
    const sessions = [...this.#sessions];
    const session = sessions[Math.floor(Math.random() * sessions.length)];
    if (!session) return;
    if (Math.random() < 0.5) {
      this.counts.cut += 1;
      session.socket.terminate();
    } else {
      const reconnect_url = `${this.url.replace('http', 'ws')}/ws?moved=${session.id}`;
      session.socket.send(JSON.stringify(frame('session_reconnect', {
        session: { id: session.id, status: 'reconnecting', keepalive_timeout_seconds: null, reconnect_url },
      })));
    }
  }

  async #request(request, response) {
    const chunks = [];
    try {
      for await (const chunk of request) chunks.push(chunk);
    } catch {
      return;
    }
    const text = Buffer.concat(chunks).toString();
    const url = new URL(request.url, this.url);
    const token = request.headers.authorization?.split(' ')[1];
    await sleep(LATENCY);
    let answer;
    if (url.pathname === '/oauth2/device') {
      answer = [200, { device_code: 'device', user_code: 'ABCD', verification_uri: `${this.url}/activate`, expires_in: 1800, interval: 1 }];
    } else if (url.pathname === '/oauth2/token') {
      const form = new URLSearchParams(text || url.search);
      answer = this.#token(Object.fromEntries(form));
    } else if (!this.#tokens.has(token) || (url.pathname.startsWith('/helix/') && request.headers['client-id'] !== APP.id)) {
      this.counts.refused += 1;
      answer = [401, { error: 'Unauthorized', status: 401, message: 'Invalid OAuth token' }];
    } else {
      answer = this.#carryOut(`${request.method} ${url.pathname}`, url.searchParams, text ? JSON.parse(text) : {});
    }
    await sleep(LATENCY);
    const [status, body] = answer;
    response.writeHead(status, {
      'content-type': 'application/json',
      'ratelimit-limit': 800, 'ratelimit-remaining': 700, 'ratelimit-reset': Math.floor(Date.now() / 1000) + 30,
    });
    response.end(body && JSON.stringify(body));
  }

  #token({ client_id, client_secret, grant_type, refresh_token, device_code }) {
    // The user allows everything at once.
    if (device_code) refresh_token = APP.refresh;
    if (device_code) grant_type = 'refresh_token';
    if (client_id !== APP.id || client_secret !== APP.secret || grant_type !== 'refresh_token' || refresh_token !== APP.refresh) {
      return [400, { status: 400, message: 'Invalid refresh token' }];
    }
    const access_token = randomUUID();
    this.#tokens.add(access_token);
    return [200, { access_token, refresh_token, token_type: 'bearer', expires_in: 14_400, scope: [] }];
  }

  #carryOut(what, asks, body) {
    switch (what) {
      case 'GET /oauth2/validate':
        return [200, {
          client_id: APP.id, login: BOT.user_login, user_id: BOT.user_id, expires_in: 14_000,
          scopes: ['user:read:chat', 'user:write:chat', 'channel:manage:redemptions'],
        }];
      case 'GET /helix/users':
        return [200, {
          data: [{
            id: BOT.user_id, login: BOT.user_login, display_name: BOT.user_login, type: '', broadcaster_type: '',
            description: '', profile_image_url: '', offline_image_url: '', created_at: '2026-01-01T00:00:00Z',
          }],
        }];
      case 'GET /helix/channels':
        return [200, { data: [{ title: this.#title }] }];
      case 'PATCH /helix/channels':
        this.#title = body.title;
        this.#tell(UPDATE, { ...CHANNEL, title: body.title, language: 'en', category_id: '', category_name: '', content_classification_labels: [] });
        return [204];
      case 'POST /helix/eventsub/subscriptions':
        return this.#subscribe(body);
      case 'POST /helix/chat/messages': {
        const last = this.#recent.get(body.message) ?? 0;
        if (Date.now() - last < SAME) {
          this.counts.sameDropped += 1;
          const drop_reason = { code: 'msg_duplicate', message: 'Your message is identical to a previous one.' };
          return [200, { data: [{ message_id: '', is_sent: false, drop_reason }] }];
        }
        this.#recent.set(body.message, Date.now());
        // Twitch tells the bot about its own messages too.
        const { message_id } = this.say(body.message, user('chatter_', BOT.user_id, BOT.user_login));
        return [200, { data: [{ message_id, is_sent: true }] }];
      }
      case 'PATCH /helix/channel_points/custom_rewards/redemptions': {
        const redemption = this.redemptions.find(({ id }) => id === asks.get('id'));
        if (!redemption || redemption.fulfilled) {
          return [404, { error: 'Not Found', status: 404, message: 'No unfulfilled redemption with this id.' }];
        }
        redemption.fulfilled += 1;
        const { id, user_input } = redemption;
        return [200, {
          data: [{
            broadcaster_id: BOT.user_id, broadcaster_login: BOT.user_login, broadcaster_name: BOT.user_name, id,
            ...user('', '7', 'bob'), user_input, status: body.status, redeemed_at: new Date().toISOString(), reward: REWARD,
          }],
        }];
      }
      default:
        return [404, { error: 'Not Found', status: 404, message: what }];
    }
  }

  #subscribe({ type, version, condition, transport }) {
    const session = [...this.#sessions].find(({ id }) => id === transport.session_id);
    if (!session) return [400, { error: 'Bad Request', status: 400, message: 'websocket transport session does not exist' }];
    const used = [...this.#sessions].filter((other) => other === session || other.subscriptions.length);
    if (used.length > MOST) {
      this.counts.tooMany += 1;
      return [429, { error: 'Too Many Requests', status: 429, message: 'number of websocket transports limit exceeded' }];
    }
    if (session.subscriptions.some((other) => other.type === type)) {
      return [409, { error: 'Conflict', status: 409, message: 'subscription already exists' }];
    }
    const subscription = {
      id: randomUUID(), status: 'enabled', type, version, condition, cost: 0, created_at: new Date().toISOString(),
      transport: { method: 'websocket', session_id: session.id, connected_at: new Date().toISOString() },
    };
    session.subscriptions.push(subscription);
    return [202, { data: [subscription], total: 1, total_cost: 0, max_total_cost: 10 }];
  }
}
