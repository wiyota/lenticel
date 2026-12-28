// Jobs that the runner hands to the program's own server.
'use strict';

const assert = require('node:assert/strict');
const { once } = require('node:events');
const { createServer } = require('node:http');
const net = require('node:net');
const { test } = require('node:test');
const { setTimeout: sleep } = require('node:timers/promises');

const { run } = require('./helpers.cjs');

/** What every program does: `work` for a job, some of it only after the reply. */
const WORK = `
  import { randomUUID } from 'node:crypto';
  const ask = (path) => fetch('https://api.example.com' + path, { method: 'POST', body: 'text' }).then((answer) => answer.text());
  await ask('/start');
  const port = Number(process.env.PORT);
  const work = async (name) => {
    await ask('/first/' + name);
    setTimeout(() => ask('/late/' + name), 200);
    return name + ' ' + randomUUID();
  };
`;

const onNode = (listener) => `
  import http from 'node:http';
  ${WORK}
  http.createServer(${listener}).listen(port);
`;

const PROGRAMS = {
  'node:http': [onNode(`async (request, response) => {
    let name = '';
    for await (const chunk of request) name += chunk;
    response.end(await work(name));
  }`)],
  'node:http with events': [onNode(`(request, response) => {
    let name = '';
    request.on('data', (chunk) => { name += chunk; });
    request.on('end', () => work(name).then((text) => response.end(text)));
  }`)],
  ...(process.versions.bun && {
    'Bun.serve': [`${WORK}
      Bun.serve({ port, async fetch(request) { return new Response(await work(await request.text())); } });
    `],
    'Bun.serve on its own port, with routes': [`${WORK}
      Bun.serve({ routes: { '/': { POST: async (request) => new Response(await work(await request.text())) } } });
    `],
    'Bun.serve that is changed': [`${WORK}
      const server = Bun.serve({ port, fetch: () => new Response('no') });
      server.reload({ fetch: async (request) => new Response(await work(await request.text())) });
    `],
  }),
};

/** A port that was free just now. */
async function freePort() {
  const server = net.createServer().listen(0, '127.0.0.1');
  await once(server, 'listening');
  const { port } = server.address();
  server.close();
  await once(server, 'close');
  return port;
}

/** Hands over a job as the runner does, once the program listens. */
async function hand(port, body) {
  for (;;) {
    try {
      const headers = { connection: 'close' };
      return await (await fetch(`http://127.0.0.1:${port}/`, { method: 'POST', body, headers })).text();
    } catch (error) {
      if (error.cause?.code !== 'ECONNREFUSED' && error.code !== 'ConnectionRefused') throw error;
      await sleep(20);
    }
  }
}

for (const [name, [source]] of Object.entries(PROGRAMS)) {
  test(`a job over ${name} is a turn`, async () => {
    const asked = [];
    const service = createServer((request, response) => {
      asked.push(`${request.url} ${request.headers['lenticel-turn'] ?? 'turn'}`);
      response.end('ok');
    });
    const control = net.createServer();
    for (const server of [service, control]) {
      server.listen(0, '127.0.0.1');
      await once(server, 'listening');
    }
    const at = (server) => `127.0.0.1:${server.address().port}`;
    const port = await freePort();
    const printed = run(source, {
      PORT: port,
      LENTICEL_SERVES: port,
      LENTICEL_ROUTES: `api.example.com=${at(service)}`,
      LENTICEL_CONTROL: at(control),
    });
    const [runner] = await once(control, 'connection');
    runner.setEncoding('utf8');
    while (asked.length === 0) await sleep(5);
    const seeds = { a: 'aa'.repeat(32), b: 'bb'.repeat(32) };
    const replies = [];
    for (const [turn, job] of ['a', 'a', 'b'].entries()) {
      runner.write(`begin ${turn} ${seeds[job]}\n`);
      assert.deepEqual(await once(runner, 'data'), [`begun ${turn}\n`]);
      replies.push(await hand(port, job));
      const start = performance.now();
      runner.write(`wait ${turn}\n`);
      assert.deepEqual(await once(runner, 'data'), [`idle ${turn}\n`]);
      assert.ok(performance.now() - start < 900, 'nothing is left to wait for');
      assert.equal(asked.at(-1), `/late/${job} turn`, 'the turn lasts until the last request');
    }
    runner.destroy();
    assert.equal(await printed, '');
    assert.deepEqual(asked, [
      '/start none',
      '/first/a turn', '/late/a turn',
      '/first/a turn', '/late/a turn',
      '/first/b turn', '/late/b turn',
    ]);
    const [first, again, other] = replies;
    assert.match(first, /^a [0-9a-f-]{36}$/);
    assert.equal(again, first, 'the same random values');
    assert.notEqual(other.slice(2), first.slice(2));
    service.closeAllConnections();
    for (const server of [service, control]) server.close();
  });
}
