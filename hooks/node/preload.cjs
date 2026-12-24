// Connects an unmodified Node.js program to Lenticel. Load it with
// NODE_OPTIONS="--require /path/to/preload.cjs" and set:
//
//   LENTICEL_EVENTS   connections that bring events, e.g. "*.discord.gg=127.0.0.1:9100"
//   LENTICEL_ROUTES   connections for everything else, e.g. "discord.com=127.0.0.1:9101"
//   LENTICEL_POLLS    ends of the paths at which the program asks for events, e.g. "/getUpdates"
//   LENTICEL_CONTROL  address of the runner's control socket
//
// Several routes are separated by commas. See README.md for the control protocol.
'use strict';

const { Socket } = require('node:net');

const chance = require('./chance.cjs');
const { redirect } = require('./redirect.cjs');
const { Turns } = require('./turns.cjs');

const turns = new Turns(process.env.LENTICEL_POLLS);
turns.watch(Socket);
redirect({
  events: process.env.LENTICEL_EVENTS,
  routes: process.env.LENTICEL_ROUTES,
  onEventSocket: (socket) => turns.follow(socket),
  onRoutedSocket: (socket) => turns.route(socket),
});
if (process.env.LENTICEL_CONTROL) {
  chance.install(() => turns.chance());
  require('./control.cjs').attach(process.env.LENTICEL_CONTROL, turns);
}
