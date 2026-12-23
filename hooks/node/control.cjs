// The runner's side channel: one short line per message. See README.md.
'use strict';

const net = require('node:net');

function attach(address, turns) {
  const colon = address.lastIndexOf(':');
  const socket = net.connect({ host: address.slice(0, colon), port: Number(address.slice(colon + 1)) });
  let rest = '';
  socket.setEncoding('utf8');
  socket.setNoDelay(true);
  // The program ends when its own work ends.
  socket.unref();
  socket.on('error', (error) => {
    process.stderr.write(`lenticel: lost the runner: ${error.message}\n`);
  });
  // Without the runner nothing this program does can be recorded, and a new one
  // will be started for the same work.
  socket.on('close', () => process.kill(process.pid, 'SIGKILL'));
  socket.on('data', (chunk) => {
    const lines = (rest + chunk).split('\n');
    rest = lines.pop();
    for (const line of lines) {
      const [verb, id, seed] = line.split(' ');
      if (verb === 'begin') {
        turns.begin(id, seed);
        socket.write(`begun ${id}\n`);
      } else if (verb === 'wait') {
        turns.whenIdle(id, () => socket.write(`idle ${id}\n`));
      }
    }
  });
}

module.exports = { attach };
