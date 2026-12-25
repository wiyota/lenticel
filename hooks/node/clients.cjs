// Sends the connections of Bun's own clients to Lenticel: `fetch`, `WebSocket`, and the packages
// `node-fetch`, `undici` and `ws`, in whose place Bun puts versions that use them.
'use strict';

const { syncBuiltinESMExports } = require('node:module');

/** @typedef {ReturnType<typeof import('./redirect.cjs').router>} Find */

/** As in the Fetch standard. */
const MOST_REDIRECTS = 20;
const REDIRECTS = new Set([301, 302, 303, 307, 308]);

/** The URL that a client was asked for, if it is one. */
function urlOf(input) {
  const text = input instanceof Request ? input.url : String(input);
  return URL.canParse(text) ? new URL(text) : null;
}

/** Where `url` goes instead. Lenticel speaks TLS to the real host itself. */
function routed(url, { address }, protocol) {
  const other = new URL(url);
  other.protocol = protocol;
  other.host = `${address.host}:${address.port}`;
  return other.href;
}

/** The headers of a request to `url`, in any of the forms that clients take. */
function headersFor(url, headers, isOfBackground) {
  // The package `undici` also takes names and values in turns.
  const isFlat = Array.isArray(headers) && typeof headers[0] === 'string';
  const pairs = isFlat ? headers.flatMap((name, at) => (at % 2 ? [] : [[name, headers[at + 1]]])) : headers;
  const all = new Headers(pairs ?? undefined);
  if (!all.has('host')) all.set('host', url.host);
  if (isOfBackground) all.set('lenticel-turn', 'none');
  return all;
}

/**
 * @param {typeof fetch} original
 * @param {Find} find
 * @param {import('./turns.cjs').Turns} turns
 */
function fetchVia(original, find, turns) {
  const follow = async (response, url, input, init, count) => {
    const { redirect = input instanceof Request ? input.redirect : 'follow' } = init;
    const location = response.headers.get('location');
    if (redirect === 'manual' || !REDIRECTS.has(response.status) || location === null) return response;
    if (redirect === 'error') throw new TypeError(`unexpected redirect of ${url.href}`);
    if (count === MOST_REDIRECTS) throw new TypeError(`too many redirects of ${url.href}`);
    const next = new URL(location, url);
    const { method = input instanceof Request ? input.method : 'GET' } = init;
    const headers = new Headers(init.headers ?? (input instanceof Request ? input.headers : undefined));
    if (next.origin !== url.origin) for (const name of ['authorization', 'cookie', 'host']) headers.delete(name);
    const again = { ...init, headers };
    if (response.status === 303 || (response.status < 303 && method.toUpperCase() === 'POST')) {
      Object.assign(again, { method: method.toUpperCase() === 'HEAD' ? 'HEAD' : 'GET', body: undefined });
      for (const name of ['content-length', 'content-type']) headers.delete(name);
    } else {
      again.method = method;
      if (input instanceof Request && input.body && init.body === undefined) {
        throw new TypeError(`cannot send the body of ${url.href} again after a redirect`);
      }
    }
    const answer = await ask(next, again, count + 1);
    Object.defineProperty(answer, 'redirected', { value: true, configurable: true });
    return answer;
  };
  const ask = (input, init = {}, count = 0) => {
    const url = urlOf(input);
    const route = url && /^https?:$/.test(url.protocol) && find(url.hostname);
    const path = url ? url.pathname + url.search : '';
    return turns.request({ path, isRouted: Boolean(route) }, (isOfBackground) => {
      if (!route) return original(input, init);
      const to = routed(url, route, 'http:');
      const given = init?.headers ?? (input instanceof Request ? input.headers : undefined);
      return original(input instanceof Request ? new Request(to, input) : to, {
        ...init,
        headers: headersFor(url, given, isOfBackground),
        redirect: 'manual',
        proxy: undefined,
        tls: undefined,
      }).then((response) => {
        Object.defineProperty(response, 'url', { value: url.href, configurable: true });
        return follow(response, url, input, init ?? {}, count);
      });
    });
  };
  const { prototype: _, ...others } = Object.getOwnPropertyDescriptors(original);
  return Object.defineProperties((input, init) => ask(input, init), others);
}

/** The same for `request` of the package `undici`. */
function requestVia(original, find, turns) {
  return function request(input, options = {}) {
    const url = urlOf(input?.href ?? input);
    const route = url && find(url.hostname);
    const path = url ? url.pathname + url.search : '';
    return turns.request({ path, isRouted: Boolean(route) }, (isOfBackground) => {
      if (!route) return original(input, options);
      const headers = Object.fromEntries(headersFor(url, options.headers, isOfBackground));
      return original(routed(url, route, 'http:'), { ...options, headers });
    });
  };
}

/** The options for a WebSocket to `url`, in place of what the program gave. */
function socketOptions(url, options) {
  const headers = Object.fromEntries(headersFor(url, options?.headers, false));
  return { ...options, headers, proxy: undefined, tls: undefined, agent: undefined };
}

/** @param {typeof WebSocket} Original */
function webSocketVia(Original, find, turns) {
  return class WebSocket extends Original {
    constructor(address, given) {
      const url = urlOf(address);
      const route = url && find(url.hostname);
      if (route) {
        const options = typeof given === 'string' || Array.isArray(given) ? { protocols: given } : given;
        turns.lasting(() => super(routed(url, route, 'ws:'), socketOptions(url, options)));
        Object.defineProperty(this, 'url', { value: url.href });
      } else {
        turns.lasting(() => (given === undefined ? super(address) : super(address, given)));
      }
      // The first listener, so all others run in the context that it sets.
      const enter = route?.bringsEvents ? () => turns.enterEvent() : () => turns.enterReaction();
      for (const type of ['open', 'message', 'ping', 'pong', 'error', 'close']) super.addEventListener(type, enter);
    }
  };
}

/** The same for the package `ws`. */
function wsVia(Original, find, turns) {
  return class WebSocket extends Original {
    #url;
    #bringsEvents = false;

    constructor(address, protocols, options) {
      const url = address === null ? null : urlOf(address);
      const route = url && find(url.hostname);
      if (!route) {
        turns.lasting(() => super(address, protocols, options));
        return;
      }
      const isList = typeof protocols === 'string' || Array.isArray(protocols);
      const given = socketOptions(url, isList ? options : protocols ?? options);
      turns.lasting(() => super(routed(url, route, 'ws:'), isList ? protocols : [], given));
      this.#url = url.href;
      this.#bringsEvents = route.bringsEvents;
    }

    get url() {
      return this.#url ?? super.url;
    }

    emit(...args) {
      const run = () => super.emit(...args);
      // The constructor of the original may emit already.
      return #url in this && this.#bringsEvents ? turns.receive(run) : turns.reacts(run);
    }
  };
}

/** Puts `exports` in the place of a package that Bun has built in. */
function replacePackage(name, change) {
  const original = require(name);
  const exports = change(original);
  // `require` gives these, and `import` what is in the original by now.
  require.cache[name] = { id: name, filename: name, loaded: true, exports };
  Object.assign(original, { ...exports, default: exports.default ?? exports });
}

/** Bun's clients take the proxy that the environment names, but the runner is on this machine. */
function passProxies(addresses) {
  const known = process.env.no_proxy || process.env.NO_PROXY;
  const all = [known, ...new Set(addresses.map(({ host }) => host))].filter(Boolean).join(',');
  process.env.no_proxy = all;
  process.env.NO_PROXY = all;
}

/**
 * @param {Find} find
 * @param {import('./turns.cjs').Turns} turns
 */
function redirect(find, turns) {
  passProxies(find.addresses);
  globalThis.fetch = fetchVia(globalThis.fetch, find, turns);
  globalThis.WebSocket = webSocketVia(globalThis.WebSocket, find, turns);
  for (const name of ['node-fetch', 'isomorphic-fetch']) {
    replacePackage(name, (original) => {
      const fetch = fetchVia(original, find, turns);
      return Object.assign(fetch, { fetch, default: fetch });
    });
  }
  replacePackage('undici', (original) => Object.assign(original, {
    fetch: fetchVia(original.fetch, find, turns),
    request: requestVia(original.request, find, turns),
    WebSocket: globalThis.WebSocket,
  }));
  replacePackage('ws', (original) => {
    const WebSocket = wsVia(original, find, turns);
    return Object.assign(WebSocket, { WebSocket });
  });
  syncBuiltinESMExports();
}

module.exports = { redirect };
