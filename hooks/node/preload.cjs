// Connects an unmodified Node.js or Bun program to Lenticel. Load it with
// NODE_OPTIONS="--require /path/to/preload.cjs", or BUN_OPTIONS="--preload=/path/to/preload.cjs", and set:
//
//   LENTICEL_EVENTS   connections that bring events, e.g. "*.discord.gg=127.0.0.1:9100"
//   LENTICEL_ROUTES   connections for everything else, e.g. "discord.com=127.0.0.1:9101"
//   LENTICEL_POLLS    ends of the paths at which the program asks for events, e.g. "/getUpdates"
//   LENTICEL_SERVES   port of the program's own server, if the runner calls it, e.g. "8080"
//   LENTICEL_CONTROL  address of the runner's control socket
//
// Several routes are separated by commas. See README.md for the control protocol.
'use strict';

const { Socket } = require('node:net');

const chance = require('./chance.cjs');
const { redirect, router } = require('./redirect.cjs');
const { Turns } = require('./turns.cjs');

if (process.versions.bun && !Socket.prototype._writeGeneric) {
  throw new Error(`lenticel: needs Bun 1.5 or later, this is ${process.versions.bun}`);
}
const turns = new Turns(process.env.LENTICEL_POLLS);
turns.watch(Socket);
const find = router(process.env.LENTICEL_EVENTS, process.env.LENTICEL_ROUTES);
redirect({
  find,
  onEventSocket: (socket) => turns.follow(socket),
  onRoutedSocket: (socket) => turns.route(socket),
});
// Bun has clients of its own, which do not use sockets of `node:net`.
if (process.versions.bun) require('./clients.cjs').redirect(find, turns);
if (process.env.LENTICEL_SERVES) require('./serves.cjs').serve(Number(process.env.LENTICEL_SERVES), turns);
if (process.env.LENTICEL_CONTROL) {
  chance.install(() => turns.chance());
  require('./control.cjs').attach(process.env.LENTICEL_CONTROL, turns);
}
