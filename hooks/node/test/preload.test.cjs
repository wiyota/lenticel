'use strict';

const assert = require('node:assert/strict');
const { execFile } = require('node:child_process');
const { createServer } = require('node:http');
const net = require('node:net');
const { once } = require('node:events');
const path = require('node:path');
const { test } = require('node:test');
const { setTimeout: sleep } = require('node:timers/promises');

const { Turns } = require('../turns.cjs');

const turns = new Turns();

/** Runs `handler` as if `event` arrived in a turn; resolves to when it was found to be over. */
async function turn(id, handler) {
  const socket = { listeners: handler, push(data) { this.listeners(data); } };
  turns.follow(socket);
  turns.begin(id);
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

test('a turn waits for an answer on a connection that was already open', async () => {
  const server = createServer((_, response) => setTimeout(() => response.end('ok'), 50));
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  const url = `http://127.0.0.1:${server.address().port}/`;
  await (await fetch(url)).text();
  let answer;
  await turn('4', async () => {
    answer = await (await fetch(url)).text();
  });
  assert.equal(answer, 'ok');
  server.closeAllConnections();
  server.close();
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
