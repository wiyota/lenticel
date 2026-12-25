// What the tests share. It installs the hooks here too, for handlers that a test runs itself.
'use strict';

const { execFile } = require('node:child_process');
const { once } = require('node:events');
const net = require('node:net');
const path = require('node:path');

const { router } = require('../redirect.cjs');
const { Turns } = require('../turns.cjs');

const turns = new Turns();
turns.watch(net.Socket);
if (process.versions.bun) require('../clients.cjs').redirect(router(), turns);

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

/** Runs a program with the preload and returns what it printed. */
async function run(source, env) {
  const preload = path.join(__dirname, '../preload.cjs');
  const [args, options] = process.versions.bun
    ? [['-e', source], { BUN_OPTIONS: `"--preload=${preload}"` }]
    : [['--input-type=module', '-e', source], { NODE_OPTIONS: `--require ${preload}` }];
  const child = execFile(process.execPath, args, { env: { ...process.env, ...env, ...options } });
  let output = '';
  child.stdout.on('data', (chunk) => { output += chunk; });
  child.stderr.on('data', (chunk) => { output += chunk; });
  await once(child, 'close');
  return output.trim();
}

module.exports = { run, turn, turns };
