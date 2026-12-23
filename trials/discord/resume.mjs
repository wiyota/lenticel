// Asks a real Discord which events a session still replays after its connection broke.
// Prints one line of JSON for each case. See README.md.
import { setTimeout as sleep } from 'node:timers/promises';
import { WebSocket } from 'ws';
import { call, makeChannel, token } from './api.mjs';

/** Guilds and their messages. */
const INTENTS = 1 | (1 << 9);
const PATIENCE = 15_000;

/** One connection. Everything received is kept in `frames`. */
class Connection {
  frames = [];
  closed = undefined;
  #changed = [];

  constructor(url) {
    this.socket = new WebSocket(`${url}/?v=10&encoding=json`);
    this.socket.on('message', (data) => {
      this.frames.push(JSON.parse(data));
      this.#wake();
    });
    this.socket.on('close', (code) => {
      this.closed = code;
      this.#wake();
    });
    this.socket.on('error', () => {});
  }

  #wake() {
    for (const resolve of this.#changed.splice(0)) resolve();
  }

  /** Waits for `check`; undefined when the connection closes or nothing comes. */
  async until(check) {
    const end = Date.now() + PATIENCE;
    for (;;) {
      const found = check(this.frames);
      if (found) return found;
      if (this.closed !== undefined || Date.now() >= end) return undefined;
      await Promise.race([new Promise((resolve) => this.#changed.push(resolve)), sleep(end - Date.now())]);
    }
  }

  send(op, d) {
    this.socket.send(JSON.stringify({ op, d }));
  }

  async hello() {
    if (!(await this.until((frames) => frames.find(({ op }) => op === 10)))) throw new Error('no Hello');
  }

  async beat(seq) {
    this.send(1, seq);
    if (!(await this.until((frames) => frames.find(({ op }) => op === 11)))) throw new Error('no heartbeat answer');
  }

  /** Breaks the connection without a WebSocket close frame, as a killed process does. */
  async cut() {
    this.socket.terminate();
    while (this.closed === undefined) await sleep(5);
  }
}

const { url } = await call('GET', '/gateway/bot');
const channel = await makeChannel();

async function identify() {
  const connection = new Connection(url);
  await connection.hello();
  connection.send(2, { token, intents: INTENTS, properties: { os: 'linux', browser: 'lenticel', device: 'lenticel' } });
  const answer = await connection.until((frames) => frames.find(({ op, t }) => t === 'READY' || op === 9));
  if (answer?.t !== 'READY') return { connection, refused: answer ? 'op 9' : `close ${connection.closed}` };
  return { connection, id: answer.d.session_id, resumeUrl: answer.d.resume_gateway_url };
}

/** A new session that has received three messages. `seqs` are their sequence numbers. */
async function session() {
  await sleep(6000);
  const opened = await identify();
  if (opened.refused) throw new Error(`identify refused: ${opened.refused}`);
  await opened.connection.until((frames) => frames.find(({ t }) => t === 'GUILD_CREATE'));
  for (let number = 0; number < 3; number += 1) await call('POST', `/channels/${channel.id}/messages`, { content: `${number}` });
  const seqs = await opened.connection.until((frames) => {
    const found = frames.filter(({ t }) => t === 'MESSAGE_CREATE').map(({ s }) => s);
    return found.length === 3 && found;
  });
  if (!seqs) throw new Error('the messages did not arrive');
  return { ...opened, seqs };
}

/** Resumes from `seq`. `outcome` says what Discord made of it. */
async function resume({ id, resumeUrl }, seq) {
  const connection = new Connection(resumeUrl);
  await connection.hello();
  connection.send(6, { token, session_id: id, seq });
  const answer = await connection.until((frames) => frames.find(({ op, t }) => t === 'RESUMED' || op === 9));
  const replayed = connection.frames.filter(({ op, t }) => op === 0 && t !== 'RESUMED').map(({ s }) => s);
  const outcome = answer?.t ?? (answer ? `op 9 ${answer.d}` : `close ${connection.closed}`);
  return { connection, outcome, replayed };
}

const cases = {
  async 'cut, resume from the first event'(live) {
    await live.connection.cut();
    return [await resume(live, live.seqs[0])];
  },
  async 'heartbeat with the last event, cut, resume from the first'(live) {
    await live.connection.beat(live.seqs[2]);
    await live.connection.cut();
    return [await resume(live, live.seqs[0])];
  },
  async 'heartbeat with the first event, cut, resume from the first'(live) {
    await live.connection.beat(live.seqs[0]);
    await live.connection.cut();
    return [await resume(live, live.seqs[0])];
  },
  async 'resume from the first event six times, cut after each'(live) {
    await live.connection.cut();
    const outcomes = [];
    for (let time = 0; time < 6; time += 1) {
      const again = await resume(live, live.seqs[0]);
      await again.connection.cut();
      outcomes.push(again);
      if (again.outcome !== 'RESUMED') break;
    }
    return outcomes;
  },
  async 'resume from the last event, cut, resume from the first'(live) {
    await live.connection.cut();
    const last = await resume(live, live.seqs[2]);
    await last.connection.cut();
    return [last, await resume(live, live.seqs[0])];
  },
  async 'cut right after sending Resume, resume again'(live) {
    await live.connection.cut();
    const broken = new Connection(live.resumeUrl);
    await broken.hello();
    broken.send(6, { token, session_id: live.id, seq: live.seqs[0] });
    await sleep(20);
    await broken.cut();
    return [await resume(live, live.seqs[0])];
  },
  async 'identify twice within a second'(live) {
    await live.connection.cut();
    await sleep(6000);
    const first = await identify();
    await first.connection.cut();
    const second = await identify();
    return [first, second].map(({ connection, refused }) => ({ connection, outcome: refused ?? 'READY' }));
  },
};

try {
  for (const [name, run] of Object.entries(cases)) {
    let line;
    try {
      const live = await session();
      const outcomes = await run(live);
      line = { seqs: live.seqs, outcomes: outcomes.map(({ outcome, replayed }) => ({ outcome, replayed })) };
      for (const { connection } of outcomes) await connection.cut();
    } catch (error) {
      line = { failed: error.message };
    }
    console.log(JSON.stringify({ case: name, ...line }));
  }
} finally {
  await call('DELETE', `/channels/${channel.id}`);
}
process.exit();
