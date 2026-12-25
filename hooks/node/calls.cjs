// Follows the work of a turn in Bun.
//
// Bun does not tell about promises, as Node.js does, so two things take the place of that. Calls
// that end by themselves are counted, which tells how long the turn is busy. And whatever goes on
// because of an event has a token of the turn in its context, even across `await`. Nothing else
// keeps the token, so once it can be collected as garbage, no code of the turn can run any more.
// (That ends of work and garbage are the same thing: Tel and Mattern, "The derivation of distributed
// termination detection algorithms from garbage collection schemes", 1993.)
'use strict';

const { ChildProcess } = require('node:child_process');
const crypto = require('node:crypto');
const dns = require('node:dns');
const fs = require('node:fs');
const http = require('node:http');
const https = require('node:https');
const { syncBuiltinESMExports } = require('node:module');
const timers = require('node:timers');
const { promisify } = require('node:util');
const zlib = require('node:zlib');

const { edenGC, fullGC } = require('bun:jsc');

/** What the code of an event has in its context until the turn is over. */
class Token {}

/**
 * In the context of what may stay after the turn, such as connections and long timers.
 *
 * It was caused by an event too, but says nothing about the end of the turn.
 */
const LASTING = Object.freeze({});

/**
 * One round of the loop in which the program asks for events.
 *
 * The code that waits for the answer has it in its context. That code belongs to no turn until the
 * answer is there, and to the turn of the answer from then on.
 */
class Round {
  #outer;
  isAnswered = false;

  /** @param {unknown} outer the context of the code that asks */
  constructor(outer) {
    this.#outer = outer instanceof Round ? outer : null;
  }

  /** Functions further up may still wait in the context of earlier rounds. */
  answered() {
    this.isAnswered = true;
    if (this.#outer && !this.#outer.isAnswered) this.#outer.answered();
    this.#outer = null;
  }
}

/** The shortest time from one search for garbage to the next. */
const SEARCH_MS = 5;
/** How many times longer than a search the time to the next one is, at least. */
const RARITY = 10;

/** How long a process may keep its output open after its end. */
const DRAIN_MS = 1000;

/** Functions that take a callback for something else than their end. */
const NOT_ENDING = new Set(['watch', 'watchFile', 'unwatchFile', 'createReadStream', 'createWriteStream']);

/**
 * Replaces the method `name` of `owner`, and keeps what else hangs on the function.
 *
 * `counted` is for the form of it that returns a promise, if it has one for `util.promisify`.
 */
function replace(owner, name, make, counted = (start) => start()) {
  const original = owner?.[name];
  if (typeof original !== 'function') return;
  const { value, writable, configurable } = Object.getOwnPropertyDescriptor(owner, name) ?? { writable: true };
  if (value && !writable && !configurable) return;
  const method = { [name](...args) { return make(this, original, args); } }[name];
  const { prototype: _, ...others } = Object.getOwnPropertyDescriptors(original);
  const promised = original[promisify.custom];
  if (promised) {
    const value = function promise(...args) { return counted(() => promised.apply(this, args)); };
    others[promisify.custom] = { value, configurable: true };
  }
  Object.defineProperties(method, others);
  if (writable) owner[name] = method;
  else Object.defineProperty(owner, name, { value: method, writable, configurable });
}

/** The names of the functions of `owner` that do not block. */
function callsOf(owner) {
  return Object.getOwnPropertyNames(owner).filter((name) => {
    const { value } = Object.getOwnPropertyDescriptor(owner, name);
    return typeof value === 'function' && name !== 'constructor' && !/^[A-Z]|Sync$/.test(name) && !NOT_ENDING.has(name);
  });
}

class Work {
  #turns;
  #context;
  /** The token of the open turn, until the runner waits for its end. */
  #token = null;
  /** The tokens of each turn that were given out. */
  #given = new WeakMap();
  /** The round in which the program asked last. */
  #round = null;
  #polls;
  #calls = 0;
  /** When to search for garbage again. */
  #searchAt = 0;
  /** Whether there was a search since the runner waits. */
  #hasSearched = false;

  /**
   * @param {import('./turns.cjs').Turns} turns
   * @param {import('node:async_hooks').AsyncLocalStorage} context what caused the running code
   * @param {import('./polls.cjs').Polls} polls
   */
  constructor(turns, context, polls) {
    this.#turns = turns;
    this.#context = context;
    this.#polls = polls;
    if (polls.areExpected) {
      // The program starts in it. What it starts there may be the loop.
      context.enterWith(new Round(null));
      this.#watchRequests();
    }
    this.#watchTimers();
    this.#watchChildren();
    this.#watchRaces();
    this.#watchCalls();
    syncBuiltinESMExports();
  }

  /** Whether code of `strand` was caused by an event. */
  isCause(strand) {
    return strand instanceof Round ? strand.isAnswered : Boolean(strand);
  }

  /** What the code belongs to that an event of `turn` causes. */
  strandOf(turn) {
    if (this.#token?.turn === turn) return this.#token.token;
    const token = this.#given.get(turn)?.at(-1)?.deref() ?? new Token();
    this.#gives(turn, token);
    if (!turn.waiter) this.#token = { turn, token };
    return token;
  }

  /** `turn` lasts as long as code that has `token`. */
  #gives(turn, token) {
    const given = this.#given.get(turn) ?? [];
    if (!given.some((other) => other.deref() === token)) given.push(new WeakRef(token));
    this.#given.set(turn, given);
  }

  /** What the code belongs to that goes on because of an answer to `strand`. */
  resumed(strand) {
    return strand === LASTING ? this.#strand() : strand;
  }

  /** Runs `receive`, which hands events to the program. */
  arrive(_, receive) {
    this.#round?.answered();
    return this.#turns.receive(receive);
  }

  /** The program asks for events now, in the code that is running. */
  polls() {
    this.#round = new Round(this.#context.getStore());
    // For the code that called this too, so what waits for the answer has it in its context.
    this.#context.enterWith(this.#round);
  }

  /** The runner has begun to wait for the end of `turn`. */
  waits(turn) {
    if (this.#token?.turn === turn) this.#token = null;
    this.#searchAt = 0;
    this.#hasSearched = false;
  }

  /**
   * Whether code of `turn` can still run, once nothing is left of what was counted.
   *
   * It may wait for something that was not, or for an event.
   */
  isHeld(turn) {
    const given = this.#given.get(turn) ?? [];
    const now = performance.now();
    if (given.length > 0 && now >= this.#searchAt) {
      // A token is usually young. To search among young objects takes under a millisecond, however
      // much the program keeps, and to search everything may take many.
      if (this.#hasSearched) fullGC();
      else edenGC();
      this.#hasSearched = true;
      const end = performance.now();
      this.#searchAt = end + Math.max(SEARCH_MS, RARITY * (end - now));
    }
    const left = given.filter((token) => token.deref());
    this.#given.set(turn, left);
    return left.length > 0;
  }

  /** The context of code that an event causes now. */
  #strand() {
    const turn = this.#turns.cause();
    return turn && this.strandOf(turn);
  }

  /** The turn that has to wait for what the running code starts. */
  #begins() {
    const turn = this.#turns.cause();
    if (!turn) return null;
    // Code that an earlier turn left waiting is part of this one from now on.
    const strand = this.#context.getStore();
    if (strand instanceof Token && strand !== this.#token?.token) this.#gives(turn, strand);
    return turn;
  }

  /** Starts something that ends by itself. Returns what to call at its end. */
  #counts(turn, timer = null) {
    this.#calls += 1;
    const id = this.#calls;
    const type = timer ? 'Timeout' : 'Call';
    this.#turns.started(turn, id, { type, strand: null, timer, job: null });
    return () => this.#turns.finished(id);
  }

  /** Runs `start` for something that may stay after the turn. */
  lasting(start) {
    return this.#turns.cause() ? this.#context.run(LASTING, start) : start();
  }

  /** Runs `react` because of something that `lasting` started. */
  reacts(react) {
    return this.#context.getStore() === LASTING ? this.#context.run(this.#strand(), react) : react();
  }

  /** Calls `start`. If that returns a promise, the turn waits for it. */
  counted(start) {
    const turn = this.#begins();
    if (!turn) return start();
    const ended = this.#counts(turn);
    let result;
    try {
      result = start();
    } catch (error) {
      ended();
      throw error;
    }
    return this.#untilSettled(result, ended);
  }

  #untilSettled(result, ended) {
    if (!(result instanceof Promise) || result.constructor !== Promise) {
      ended();
      return result;
    }
    // The caller gets the new promise, so an error that nobody handles is still one.
    return result.then(
      (value) => { ended(); return value; },
      (error) => { ended(); throw error; },
    );
  }

  /** Has the turn wait for calls of `owner`: until their callback, or until their promise is settled. */
  #watchOwner(owner, names = callsOf(owner)) {
    for (const name of names) {
      replace(owner, name, (self, original, args) => {
        const callback = args.at(-1);
        if (typeof callback !== 'function') return this.counted(() => original.apply(self, args));
        const turn = this.#begins();
        if (!turn) return original.apply(self, args);
        const ended = this.#counts(turn);
        const strand = this.resumed(this.#context.getStore());
        const context = this.#context;
        const called = function called(...results) {
          try {
            return context.run(strand, () => callback.apply(this, results));
          } finally {
            ended();
          }
        };
        try {
          return original.call(self, ...args.slice(0, -1), called);
        } catch (error) {
          ended();
          throw error;
        }
      }, (start) => this.counted(start));
    }
  }

  #watchCalls() {
    for (const owner of [fs, fs.promises, dns, dns.promises, dns.Resolver.prototype, dns.promises.Resolver.prototype]) {
      this.#watchOwner(owner);
    }
    this.#watchOwner(zlib);
    this.#watchOwner(crypto, [
      'pbkdf2', 'scrypt', 'hkdf', 'randomBytes', 'randomFill', 'randomInt', 'generateKey', 'generateKeyPair',
      'generatePrime', 'checkPrime', 'sign', 'verify', 'diffieHellman',
    ]);
    this.#watchOwner(Object.getPrototypeOf(crypto.webcrypto.subtle));
    const bodies = ['arrayBuffer', 'blob', 'bytes', 'formData', 'json', 'text'];
    for (const { prototype } of [Response, Request, Blob]) this.#watchOwner(prototype, bodies);
    this.#watchOwner(Bun, ['sleep', 'write', 'build', 'zstdCompress', 'zstdDecompress']);
    this.#watchOwner(Bun.password, ['hash', 'verify']);
    this.#watchOwner(Bun.dns);
    replace(Bun, 'spawn', (self, original, args) => {
      const child = this.lasting(() => original.apply(self, args));
      this.counted(() => child.exited).catch?.(() => {});
      return child;
    });
    this.#watchOwner(Bun.RedisClient.prototype);
    // These start when somebody waits for them. Bun names their classes nowhere else.
    this.#watchLazy(Object.getPrototypeOf(Bun.$`:`));
    const database = new Bun.SQL('sqlite://:memory:');
    this.#watchLazy(Object.getPrototypeOf(database`select 1`));
    database.close();
  }

  /** The same for promises of a class of their own. */
  #watchLazy(prototype) {
    const work = this;
    const { then } = prototype;
    prototype.then = { then(onValue, onError) {
      const turn = work.#begins();
      if (!turn) return then.call(this, onValue, onError);
      const ended = work.#counts(turn);
      return then.call(
        this,
        (value) => { ended(); return onValue ? onValue(value) : value; },
        (error) => { ended(); if (onError) return onError(error); throw error; },
      );
    } }.then;
  }

  #watchTimers() {
    // A timer says only later that it is background work, with `unref`. So none has the token.
    const run = (callback, self, args) => {
      const strand = this.#strand();
      // Work that repeats from the start on is no part of the loop that asks for events.
      const context = strand ?? (this.#polls.areExpected ? new Round(null) : undefined);
      return this.#context.run(context, () => callback.apply(self, args));
    };
    const once = (hasDelay) => (self, original, [callback, ...args]) => {
      const turn = typeof callback === 'function' && this.#begins();
      const [delay, ...values] = hasDelay ? args : [undefined, ...args];
      if (!turn) {
        if (!this.#polls.areExpected || typeof callback !== 'function') return original.call(self, callback, ...args);
        const later = function later() { return run(callback, this, values); };
        return delay === undefined ? original.call(self, later) : original.call(self, later, delay);
      }
      let ended = () => {};
      const later = function later() {
        try {
          return run(callback, this, values);
        } finally {
          ended();
        }
      };
      const timer = this.#context.run(LASTING, () => original.call(self, later, delay));
      ended = this.#counts(turn, timer);
      return timer;
    };
    const again = (self, original, [callback, delay, ...values]) => {
      if (typeof callback !== 'function') return original.call(self, callback, delay, ...values);
      const later = function later() { return run(callback, this, values); };
      return this.lasting(() => original.call(self, later, delay));
    };
    for (const [name, make] of [['setTimeout', once(true)], ['setImmediate', once(false)], ['setInterval', again]]) {
      replace(globalThis, name, make, (start) => this.counted(start));
      timers[name] = globalThis[name];
    }
    this.#watchOwner(timers.promises, ['setTimeout', 'setImmediate']);
  }

  #watchChildren() {
    replace(ChildProcess.prototype, 'spawn', (self, original, args) => {
      const turn = this.#begins();
      if (!turn) return original.apply(self, args);
      const ended = this.#counts(turn);
      const { setTimeout } = this.#untouched;
      self.once('close', ended).once('error', ended);
      // Something that it started may keep its output open.
      self.once('exit', () => setTimeout(ended, DRAIN_MS).unref());
      return original.apply(self, args);
    });
  }

  /** The timers that no turn waits for. */
  #untouched = { setTimeout: globalThis.setTimeout };

  /** A race waits for its first promise only, however long the others take. */
  #watchRaces() {
    for (const name of ['race', 'any']) {
      replace(Promise, name, (self, original, args) => this.lasting(() => original.apply(self, args)));
    }
  }

  /** Requests of `node:http` that ask for events. */
  #watchRequests() {
    for (const [owner, name] of [[http, 'request'], [http, 'get'], [https, 'request'], [https, 'get']]) {
      replace(owner, name, (self, original, args) => {
        const [first, second] = args;
        const url = typeof first === 'string' && URL.canParse(first) ? new URL(first) : first;
        const path = second?.path ?? url?.path ?? (url instanceof URL ? url.pathname : undefined);
        if (typeof path === 'string' && this.#polls.isPoll(path)) this.polls();
        return original.apply(self, args);
      });
    }
  }

  /** @param {typeof import('node:net').Socket} Socket */
  watch(Socket) {
    const work = this;
    const { connect, emit } = Socket.prototype;
    Socket.prototype.connect = function lenticelConnect(...args) {
      return work.lasting(() => connect.apply(this, args));
    };
    Socket.prototype.emit = function lenticelEmit(...args) {
      return work.reacts(() => emit.apply(this, args));
    };
  }
}

module.exports = { Work };
