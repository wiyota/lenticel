// What only Bun has. Node.js skips it.
'use strict';

const assert = require('node:assert/strict');
const { once } = require('node:events');
const net = require('node:net');
const { test } = require('node:test');

const { run, turn } = require('./helpers.cjs');

const only = { skip: !process.versions.bun };

/** A service for HTTP and WebSockets that tells what it was asked. */
function service(sockets = {}) {
  const asked = [];
  const server = Bun.serve({
    port: 0,
    hostname: '127.0.0.1',
    async fetch(request, upgrader) {
      const { host } = request.headers;
      const { pathname } = new URL(request.url);
      if (request.headers.has('upgrade')) {
        asked.push(`WS ${request.headers.get('host')}${pathname}`);
        return upgrader.upgrade(request) ? undefined : new Response('', { status: 400 });
      }
      const mark = request.headers.get('lenticel-turn') ?? 'turn';
      asked.push(`${request.method} ${request.headers.get('host')}${pathname} ${mark} ${await request.text()}`.trim());
      if (pathname === '/old') return new Response('', { status: 302, headers: { location: '/new' } });
      if (pathname === '/away') return Response.redirect('https://other.example.org/there', 307);
      return new Response(`answer ${pathname}`);
    },
    websocket: { open() {}, message() {}, ...sockets },
  });
  return { asked, at: `127.0.0.1:${server.port}`, close: () => server.stop(true) };
}

test('connections of the clients that Bun has built in reach Lenticel', only, async () => {
  const { asked, at, close } = service({ open: (socket) => socket.send('hello') });
  const output = await run(`
    import nodeFetch from 'node-fetch';
    import { fetch as undiciFetch, request } from 'undici';
    import NodeSocket, { WebSocket as Named } from 'ws';
    import { createRequire } from 'node:module';
    const require = createRequire(import.meta.url);
    const api = 'https://api.example.com';
    const hears = (socket) => new Promise((done, fail) => {
      socket.onerror = fail;
      socket.onmessage = ({ data }) => { console.log(socket.url, data); socket.close(); done(); };
    });
    const moved = await fetch(new Request(api + '/old', { method: 'POST', body: 'text' }));
    console.log(moved.url, moved.redirected, await moved.text());
    console.log((await fetch(api + '/old', { redirect: 'manual' })).status);
    console.log((await fetch(api + '/away', { method: 'PUT', body: 'text' })).url);
    await nodeFetch(api + '/node-fetch');
    await require('node-fetch')(api + '/required');
    await undiciFetch(api + '/undici');
    console.log(await (await request(api + '/request', { headers: ['x-a', '1'] })).body.text());
    await hears(new WebSocket('wss://api.example.com/global'));
    await hears(new NodeSocket('wss://api.example.com/ws', { headers: { 'x-a': '1' } }));
    await hears(new (require('ws'))('wss://api.example.com/required', []));
    console.log(Named === NodeSocket);
    process.exit();
  `, { LENTICEL_ROUTES: `*.example.com=${at},*.example.org=${at}`, HTTP_PROXY: 'http://127.0.0.1:9', NO_PROXY: '', no_proxy: '' });
  close();
  assert.deepEqual(output.split('\n'), [
    'https://api.example.com/new true answer /new',
    '302',
    'https://other.example.org/there',
    'answer /request',
    'wss://api.example.com/global hello',
    'wss://api.example.com/ws hello',
    'wss://api.example.com/required hello',
    'true',
  ]);
  assert.deepEqual(asked, [
    'POST api.example.com/old none text',
    'GET api.example.com/new none',
    'GET api.example.com/old none',
    'PUT api.example.com/away none text',
    'PUT other.example.org/there none text',
    'GET api.example.com/node-fetch none',
    'GET api.example.com/required none',
    'GET api.example.com/undici none',
    'GET api.example.com/request none',
    'WS api.example.com/global',
    'WS api.example.com/ws',
    'WS api.example.com/required',
  ]);
});

for (const [name, open] of [
  ['the global WebSocket', "const socket = new WebSocket(url); socket.addEventListener('message', ({ data }) => handle(data));"],
  ['the package ws', "const socket = new (require('ws'))(url); socket.on('message', (data) => handle(String(data)));"],
]) {
  test(`events over ${name} belong to their turn`, only, async () => {
    let connected;
    const connection = new Promise((done) => { connected = done; });
    const { asked, at, close } = service({ open: connected });
    const control = net.createServer().listen(0, '127.0.0.1');
    await once(control, 'listening');
    const printed = run(`
      const url = 'wss://events.example.com/';
      const handle = async (event) => {
        if (event === 'stop') process.exit();
        await new Promise((done) => setTimeout(done, 50));
        await fetch('https://api.example.com/first/' + event);
        void Bun.sleep(100).then(() => fetch('https://api.example.com/last/' + event));
      };
      ${open}
    `, {
      LENTICEL_EVENTS: `events.example.com=${at}`,
      LENTICEL_ROUTES: `api.example.com=${at}`,
      LENTICEL_CONTROL: `127.0.0.1:${control.address().port}`,
    });
    const [runner] = await once(control, 'connection');
    runner.setEncoding('utf8');
    const socket = await connection;
    asked.length = 0;
    for (const id of ['1', '2']) {
      runner.write(`begin ${id}\n`);
      assert.deepEqual(await once(runner, 'data'), [`begun ${id}\n`]);
      socket.send(id);
      await Bun.sleep(20);
      const start = performance.now();
      runner.write(`wait ${id}\n`);
      assert.deepEqual(await once(runner, 'data'), [`idle ${id}\n`]);
      assert.ok(performance.now() - start < 900, 'without patience');
      assert.deepEqual(asked.splice(0), [`GET api.example.com/first/${id} turn`, `GET api.example.com/last/${id} turn`]);
    }
    socket.send('stop');
    assert.equal(await printed, '');
    close();
    control.close();
  });
}

test('a turn waits for commands of the shell and processes', only, async () => {
  const seen = [];
  await turn('50', async () => {
    Bun.spawn(['sleep', '1.3']).exited.then(() => seen.push('process'));
    await Bun.$`sleep 1.5`;
    seen.push('command');
  });
  assert.deepEqual(seen.sort(), ['command', 'process']);
});

test('a turn waits a while for what is not counted', only, async () => {
  const { port1, port2 } = new MessageChannel();
  let seen = false;
  // The answer comes from outside of the turn.
  setTimeout(() => port2.postMessage('late'), 300);
  await turn('51', async () => {
    await new Promise((done) => { port1.onmessage = done; });
    seen = true;
  });
  port1.close();
  assert.ok(seen);
});

test('a turn does not wait for code that can never go on', only, async () => {
  const took = await turn('52', async () => {
    await new Promise(() => {});
  });
  assert.ok(took < 200, `${took} ms`);
});

test('a turn does not wait for who lost a race', only, async () => {
  let timer;
  const took = await turn('53', async () => {
    const late = new Promise((done) => { timer = setTimeout(done, 60_000); });
    await Promise.race([Bun.sleep(10), late]);
  });
  clearTimeout(timer);
  assert.ok(took < 200, `${took} ms`);
});

test('an error that nobody handles stays one', only, async () => {
  const output = await run(`
    import { readFile } from 'node:fs/promises';
    process.on('unhandledRejection', ({ code }) => { console.log(code); process.exit(); });
    readFile('/nowhere');
  `, {});
  assert.equal(output, 'ENOENT');
});
