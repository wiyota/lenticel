// Sends connections for chosen hosts to Lenticel, whatever library opens them.
//
// Every Node.js client ends up in net.Socket#connect or tls.connect, so these
// two are enough. A redirected TLS connection is plain: Lenticel speaks TLS to
// the real host itself.
'use strict';

const { syncBuiltinESMExports } = require('node:module');
const net = require('node:net');
const tls = require('node:tls');

/** Reads "host=address:port,*.suffix=address:port". */
function parse(text = '') {
  return text.split(',').filter(Boolean).map((route) => {
    const match = /^(\*\.)?([^=*]+)=(.+):(\d+)$/.exec(route.trim());
    if (!match) throw new Error(`lenticel: unreadable route "${route}"`);
    const [, wildcard, name, host, port] = match;
    const matches = wildcard
      ? (asked) => asked.endsWith(`.${name}`)
      : (asked) => asked === name;
    return { matches, address: { host, port: Number(port) } };
  });
}

function connectOptions(args) {
  // net.connect passes on its own arguments already normalized, as [options, callback].
  const list = Array.isArray(args[0]) ? args[0] : args;
  const callback = list.findLast((arg) => typeof arg === 'function');
  if (typeof list[0] === 'object' && list[0] !== null) return { options: list[0], callback };
  const host = typeof list[1] === 'string' ? list[1] : undefined;
  const extra = list.find((arg) => typeof arg === 'object' && arg !== null);
  return { options: { ...extra, port: list[0], host }, callback };
}

/**
 * Which connections go to Lenticel, as in `LENTICEL_EVENTS` and `LENTICEL_ROUTES`.
 *
 * The returned function takes the name of a host and tells where its connections go, if that is Lenticel.
 *
 * @returns {((host?: string) => { address: { host: string, port: number }, bringsEvents: boolean } | undefined)
 *   & { addresses: { host: string, port: number }[] }}
 */
function router(events, others) {
  const routes = [
    ...parse(events).map((route) => ({ ...route, bringsEvents: true })),
    ...parse(others).map((route) => ({ ...route, bringsEvents: false })),
  ];
  const find = (host = '') => {
    const asked = String(host).toLowerCase();
    return routes.find((route) => route.matches(asked));
  };
  return Object.assign(find, { addresses: routes.map(({ address }) => address) });
}

/** @param {{ find: ReturnType<typeof router>, onEventSocket: Function, onRoutedSocket: Function }} options */
function redirect({ find: findHost, onEventSocket, onRoutedSocket }) {
  const find = ({ host, servername }) => {
    const route = findHost(host ?? servername);
    return route && { address: route.address, announce: route.bringsEvents ? onEventSocket : onRoutedSocket };
  };

  const connect = net.Socket.prototype.connect;
  net.Socket.prototype.connect = function lenticelConnect(...args) {
    const { options, callback } = connectOptions(args);
    const target = find(options);
    if (!target) return connect.apply(this, args);
    target.announce(this);
    return connect.call(this, { ...options, ...target.address, path: undefined }, callback);
  };

  const secureConnect = tls.connect;
  tls.connect = function lenticelSecureConnect(...args) {
    const { options, callback } = connectOptions(args);
    const target = find(options);
    if (!target) return secureConnect.apply(this, args);
    const socket = new net.Socket({ signal: options.signal });
    target.announce(socket);
    // What clients look at to see that the connection is secure.
    Object.assign(socket, {
      encrypted: true,
      authorized: true,
      authorizationError: null,
      alpnProtocol: false,
      servername: options.servername ?? options.host,
      getPeerCertificate: () => ({}),
      getProtocol: () => 'TLSv1.3',
      getSession: () => undefined,
      isSessionReused: () => false,
      setServername: () => {},
    });
    if (callback) socket.once('secureConnect', callback);
    socket.once('connect', () => socket.emit('secureConnect'));
    return connect.call(socket, target.address);
  };
  syncBuiltinESMExports();
}

module.exports = { redirect, router };
