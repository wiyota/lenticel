'use strict';

const assert = require('node:assert/strict');
const { execFile } = require('node:child_process');
const { createServer } = require('node:http');
const net = require('node:net');
const { once } = require('node:events');
const path = require('node:path');
const { test } = require('node:test');
const { promisify } = require('node:util');
const { setTimeout: sleep } = require('node:timers/promises');

const chance = require('../chance.cjs');
const { Turns } = require('../turns.cjs');

const turns = new Turns();
turns.watch(net.Socket);

/** Runs `handler` as if `event` arrived in a turn; resolves to when it was found to be over. */
async function turn(id, handler, seed) {
  const socket = { listeners: handler, push(data) { this.listeners(data); } };
  turns.follow(socket);
  turns.begin(id, seed);
  const start = performance.now();
  socket.push('event');
  await new Promise((done) => turns.whenIdle(id, done));
  return performance.now() - start;
}

test('a turn lasts until everything it started is over', async () => {
  const seen = [];
  await turn('1', async () => {
    await sleep(20);
    seen.push('awaited');
    setTimeout(() => setTimeout(() => seen.push('nested'), 20), 20);
    require('node:fs').readFile(__filename, () => seen.push('file'));
    execFile(process.execPath, ['-e', ''], () => seen.push('child'));
  });
  assert.deepEqual(seen.sort(), ['awaited', 'child', 'file', 'nested']);
});

test('a turn does not wait for background timers', async () => {
  let interval;
  const took = await turn('2', () => {
    interval = setInterval(() => {}, 10);
    setTimeout(() => {}, 5000).unref();
  });
  clearInterval(interval);
  assert.ok(took < 1000, `${took} ms`);
});

test('a turn does not wait for work that others started', async () => {
  const other = sleep(5000, undefined, { ref: false });
  const took = await turn('3', () => {});
  assert.ok(took < 1000, `${took} ms`);
  void other;
});

test('a turn does not wait for a promise that nobody waits for', async () => {
  const kept = [];
  const took = await turn('6', async () => {
    kept.push(new Promise(() => {}));
    await sleep(10);
  });
  assert.ok(took < 100, `${took} ms`);
});

test('a turn waits for cryptography in the background only', async () => {
  const crypto = require('node:crypto');
  let isDone = false;
  await turn('12', () => {
    crypto.pbkdf2('a', 'b', 200_000, 64, 'sha512', () => { isDone = true; });
  });
  assert.ok(isDone);
  const took = await turn('13', () => {
    crypto.pbkdf2Sync('a', 'b', 1, 64, 'sha512');
    crypto.randomBytes(8);
  });
  assert.ok(took < 100, `${took} ms`);
});

test('a turn waits for a promise that somebody else settles', async () => {
  let settle;
  const shared = new Promise((done) => { settle = done; });
  setTimeout(settle, 50);
  let seen = false;
  await turn('7', () => {
    shared.then(() => sleep(20)).then(() => { seen = true; });
  });
  assert.ok(seen);
});

test('a turn is over at once when its last timer is cleared', async () => {
  const took = await turn('5', () => {
    const timer = setTimeout(() => {}, 5000);
    clearTimeout(timer);
  });
  assert.ok(took < 100, `${took} ms`);
});

test('a turn waits for a slow answer on a connection that was already open', async () => {
  const server = createServer((request, response) => {
    setTimeout(() => response.end('ok'), Number(request.url.slice(1)));
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  const url = `http://127.0.0.1:${server.address().port}`;
  await (await fetch(`${url}/0`)).text();
  let answer;
  await turn('4', async () => {
    answer = await (await fetch(`${url}/1500`)).text();
  });
  assert.equal(answer, 'ok');
  server.closeAllConnections();
  server.close();
});

test('a turn does not wait for an event that comes later', async () => {
  let click;
  let seen = false;
  const asked = await turn('8', async () => {
    setTimeout(() => {}, 60_000).unref();
    await new Promise((done) => { click = done; });
    await sleep(100);
    seen = true;
  });
  assert.ok(asked >= 900 && asked < 2000, `${asked} ms`);
  await turn('9', () => click());
  assert.ok(seen, 'the rest belongs to the turn of the click');
});

test('a turn does not wait for a timer that is far away', async () => {
  let timer;
  const took = await turn('10', () => { timer = setTimeout(() => {}, 60_000); });
  clearTimeout(timer);
  assert.ok(took < 100, `${took} ms`);
});

/** Runs a program with the preload and returns what it printed. */
async function run(source, env) {
  const child = execFile(process.execPath, ['--input-type=module', '-e', source], {
    env: { ...process.env, ...env, NODE_OPTIONS: `--require ${path.join(__dirname, '../preload.cjs')}` },
  });
  let output = '';
  child.stdout.on('data', (chunk) => { output += chunk; });
  child.stderr.on('data', (chunk) => { output += chunk; });
  await once(child, 'close');
  return output.trim();
}

test('an event draws the same random values again', async () => {
  const crypto = require('node:crypto');
  chance.install(() => turns.chance());
  const values = async () => [
    Math.random(), crypto.randomInt(1000), crypto.randomInt(5, 7), crypto.randomUUID(),
    globalThis.crypto.randomUUID(), crypto.randomBytes(5000).toString('hex'),
    crypto.getRandomValues(new Uint16Array(3)).join(), crypto.randomFillSync(Buffer.alloc(4), 1, 2).join(),
    (await promisify(crypto.randomBytes)(8)).toString('hex'), await promisify(crypto.randomInt)(10 ** 9),
  ];
  const draw = async (id, seed) => {
    let drawn;
    await turn(id, async () => {
      drawn = await values();
      await sleep(10);
      drawn.push(Math.random());
    }, seed);
    return drawn;
  };
  const first = await draw('20', '01'.repeat(32));
  const others = [await draw('21', '02'.repeat(32)), await draw('22'), await draw('23'), await values()];
  assert.deepEqual(await draw('24', '01'.repeat(32)), first);
  for (const other of others) assert.notEqual(other[0], first[0]);
  assert.equal(new Set(first).size, first.length);
  assert.match(first[3], /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/);
  assert.match(first[7], /^0,\d+,\d+,0$/);
  await turn('25', () => assert.throws(() => crypto.randomBytes(-1), RangeError), '01'.repeat(32));
});

test('connections to a routed host reach Lenticel from every client', async () => {
  const server = createServer((request, response) => response.end(`${request.headers.host}${request.url} `));
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  const address = `127.0.0.1:${server.address().port}`;
  const output = await run(`
    import https from 'node:https';
    import http from 'node:http';
    import { connect } from 'node:tls';
    const get = (client, url) => new Promise((done, fail) => client.get(url, async (response) => {
      let text = '';
      for await (const chunk of response) text += chunk;
      done(text);
    }).on('error', fail));
    const raw = new Promise((done) => {
      const socket = connect(443, 'api.example.com', { servername: 'api.example.com' }, () => {
        socket.end('GET /tls HTTP/1.0\\r\\nhost: raw\\r\\n\\r\\n');
      });
      let text = '';
      socket.on('data', (chunk) => { text += chunk; }).on('end', () => done(text.split('\\r\\n\\r\\n')[1]));
    });
    process.stdout.write(await (await fetch('https://api.example.com/fetch')).text());
    process.stdout.write(await get(https, 'https://api.example.com/https'));
    process.stdout.write(await get(http, 'http://example.org/http'));
    process.stdout.write(await raw);
  `, { LENTICEL_ROUTES: `*.example.com=${address},example.org=${address}` });
  assert.equal(output, 'api.example.com/fetch api.example.com/https example.org/http raw/tls');
  server.closeAllConnections();
  server.close();
});

test('the runner learns over the control socket when a turn is over', async () => {
  const events = net.createServer();
  const control = net.createServer();
  for (const server of [events, control]) {
    server.listen(0, '127.0.0.1');
    await once(server, 'listening');
  }
  const at = (server) => `127.0.0.1:${server.address().port}`;
  const printed = run(`
    import net from 'node:net';
    const socket = net.connect(80, 'events.example.com');
    socket.on('data', async (data) => {
      if (String(data) === 'stop') return socket.destroy();
      await new Promise((done) => setTimeout(done, 50));
      // Standard output is a socket here. It never answers.
      console.log('handled', String(data));
    });
  `, { LENTICEL_EVENTS: `events.example.com=${at(events)}`, LENTICEL_CONTROL: at(control) });
  const [[runner], [source]] = await Promise.all([once(control, 'connection'), once(events, 'connection')]);
  runner.setEncoding('utf8');
  for (const id of ['1', '2']) {
    runner.write(`begin ${id}\n`);
    assert.deepEqual(await once(runner, 'data'), [`begun ${id}\n`]);
    source.write(id);
    await sleep(20);
    const start = performance.now();
    runner.write(`wait ${id}\n`);
    assert.deepEqual(await once(runner, 'data'), [`idle ${id}\n`]);
    assert.ok(performance.now() - start > 10, 'the handler was still running');
  }
  source.write('stop');
  assert.equal(await printed, 'handled 1\nhandled 2');
  events.close();
  control.close();
});

test('a request says if no event caused it', async () => {
  const marked = {};
  const service = createServer((request, response) => {
    marked[request.url] = request.headers['lenticel-turn'];
    response.end('ok');
  });
  const events = net.createServer();
  const control = net.createServer();
  for (const server of [service, events, control]) {
    server.listen(0, '127.0.0.1');
    await once(server, 'listening');
  }
  const at = (server) => `127.0.0.1:${server.address().port}`;
  const printed = run(`
    import https from 'node:https';
    import net from 'node:net';
    const ask = async (who) => {
      await (await fetch('https://api.example.com/fetch-' + who, { method: 'POST', body: 'text' })).text();
      await new Promise((done) => {
        const request = https.request('https://api.example.com/https-' + who, { method: 'POST' });
        request.on('response', (response) => response.resume().on('end', done));
        request.write('te');
        request.end('xt');
      });
    };
    let isBusy = false;
    const starting = new Promise((done) => {
      const poll = setInterval(() => { if (isBusy) { clearInterval(poll); done(ask('start')); } }, 5);
    });
    const socket = net.connect(80, 'events.example.com');
    socket.once('data', async () => {
      isBusy = true;
      await ask('turn');
      await starting;
      socket.destroy();
    });
  `, {
    LENTICEL_EVENTS: `events.example.com=${at(events)}`,
    LENTICEL_ROUTES: `api.example.com=${at(service)}`,
    LENTICEL_CONTROL: at(control),
  });
  const [[runner], [source]] = await Promise.all([once(control, 'connection'), once(events, 'connection')]);
  runner.write('begin 1\n');
  await once(runner, 'data');
  source.write('event');
  assert.equal(await printed, '');
  assert.deepEqual(marked, {
    '/fetch-start': 'none', '/https-start': 'none', '/fetch-turn': undefined, '/https-turn': undefined,
  });
  service.closeAllConnections();
  for (const server of [service, events, control]) server.close();
});

test('a turn is what the answer with its event caused, if the program asks again and again', async () => {
  const asked = [];
  const polls = [];
  let isPolled = () => {};
  const polled = async () => {
    while (polls.length === 0) await new Promise((done) => { isPolled = done; });
    return polls.shift();
  };
  const service = createServer((request, response) => {
    if (request.url.startsWith('/poll')) {
      polls.push(response);
      isPolled();
      return;
    }
    asked.push([request.url, request.headers['lenticel-turn']]);
    setTimeout(() => response.end('ok'), 50);
  });
  const control = net.createServer();
  for (const server of [service, control]) {
    server.listen(0, '127.0.0.1');
    await once(server, 'listening');
  }
  const at = (server) => `127.0.0.1:${server.address().port}`;
  const printed = run(`
    import https from 'node:https';
    const agent = new https.Agent({ keepAlive: true });
    const viaHttps = (path) => new Promise((done, fail) => {
      https.get('https://api.example.com' + path, { agent }, async (response) => {
        let text = '';
        for await (const chunk of response) text += chunk;
        done(text);
      }).on('error', fail);
    });
    const viaFetch = async (path) => (await fetch('https://api.example.com' + path)).text();
    const sleep = (time) => new Promise((done) => setTimeout(done, time));
    const handle = async (event, ask) => {
      await ask('/first/' + event);
      void sleep(200).then(() => ask('/last/' + event));
    };
    for (const ask of [viaHttps, viaFetch]) {
      for (;;) {
        const event = await ask('/poll?timeout=9');
        if (event === 'next') break;
        if (event !== 'nothing') void handle(event, ask);
      }
    }
    process.exit();
  `, { LENTICEL_ROUTES: `api.example.com=${at(service)}`, LENTICEL_CONTROL: at(control), LENTICEL_POLLS: '/poll' });
  const [runner] = await once(control, 'connection');
  runner.setEncoding('utf8');
  let id = 0;
  for (const client of ['https', 'fetch']) {
    for (const _ of [1, 2, 3]) {
      id += 1;
      const poll = await polled();
      runner.write(`begin ${id}\n`);
      assert.deepEqual(await once(runner, 'data'), [`begun ${id}\n`]);
      poll.end(String(id));
      (await polled()).end('nothing');
      polls.push(await polled());
      const start = performance.now();
      runner.write(`wait ${id}\n`);
      assert.deepEqual(await once(runner, 'data'), [`idle ${id}\n`]);
      assert.ok(performance.now() - start < 900, `${client} without patience`);
      assert.deepEqual(asked.splice(0), [[`/first/${id}`, undefined], [`/last/${id}`, undefined]]);
    }
    (await polled()).end('next');
  }
  assert.equal(await printed, '');
  service.closeAllConnections();
  for (const server of [service, control]) server.close();
});
