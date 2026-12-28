// Has the requests that arrive at the program's own server belong to the open turn.
//
// The runner hands the program a job as a request to the server at `LENTICEL_SERVES`, and nobody
// else calls it. Node.js reads from such connections in its HTTP server alone, so that is where
// they are followed. `Bun.serve` has no connections to follow, only handlers.
'use strict';

const http = require('node:http');

/**
 * @param {number} port where the runner calls the program
 * @param {import('./turns.cjs').Turns} turns
 */
function serve(port, turns) {
  const { emit } = http.Server.prototype;
  http.Server.prototype.emit = function lenticelEmit(name, ...args) {
    const isCalled = name === 'connection' || name === 'request';
    if (!isCalled || this.address()?.port !== port) return emit.call(this, name, ...args);
    if (name === 'request') {
      // The rest of a body comes without a cause in Bun.
      if (process.versions.bun) turns.follow(args[0]);
      return turns.receive(() => emit.call(this, name, ...args));
    }
    const [socket] = args;
    // The parser would read past `push`, straight from the handle.
    if (socket._handle) socket._handle.isStreamBase = false;
    turns.follow(socket);
    return emit.call(this, name, ...args);
  };
  if (process.versions.bun) serveInBun(port, turns);
}

function serveInBun(port, turns) {
  /** `handler` of a request, which gets its server last. */
  const received = (handler) => function lenticelHandler(...args) {
    if (args.at(-1)?.port !== port) return handler.apply(this, args);
    return turns.receive(() => handler.apply(this, args));
  };
  /** The same for each function in `handlers`, such as those for the methods of a route. */
  const receivedIn = (handlers) => {
    if (typeof handlers === 'function') return received(handlers);
    if (handlers === null || Object.getPrototypeOf(handlers) !== Object.prototype) return handlers;
    return Object.fromEntries(Object.entries(handlers).map(([name, one]) => [name, receivedIn(one)]));
  };
  const watched = (options) => ({
    ...options,
    ...(options.fetch && { fetch: received(options.fetch) }),
    ...(options.routes && { routes: receivedIn(options.routes) }),
  });
  const { serve: start } = Bun;
  Bun.serve = function lenticelServe(options) {
    const server = start.call(this, watched(options));
    const { reload } = server;
    server.reload = (changed) => reload.call(server, watched(changed));
    return server;
  };
}

module.exports = { serve };
