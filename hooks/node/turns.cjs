// Knows which asynchronous work belongs to the current turn, and when it is over.
'use strict';

const { AsyncLocalStorage, createHook, executionAsyncId } = require('node:async_hooks');

const { Chance } = require('./chance.cjs');
const { ofBackground, ofBackgroundMany } = require('./origin.cjs');

// Work that ends by itself, by the hook that tells its end. Sockets, servers and
// the like are left out: they stay open after the turn that happened to create them.
const ENDS_WITH_CALLBACK = new Set([
  'PROMISE', 'Timeout', 'Immediate', 'TickObject', 'Microtask',
  'TCPCONNECTWRAP', 'PIPECONNECTWRAP', 'GETADDRINFOREQWRAP', 'GETNAMEINFOREQWRAP', 'QUERYWRAP',
  'FSREQCALLBACK', 'FSREQPROMISE',
]);
/** The same, but only if the program did not wait for the result on the spot. */
const CRYPTO = new Set([
  'PBKDF2REQUEST', 'KEYPAIRGENREQUEST', 'RANDOMBYTESREQUEST', 'SCRYPTREQUEST', 'SIGNREQUEST',
]);

/**
 * Whether the turn has to wait for this work.
 *
 * A promise counts only if it waits for another one, as `await` and `then`
 * create them. One that nobody waits for says nothing: queues, for example,
 * keep a promise ready for a next user who may never come.
 */
function isCounted(type, trigger) {
  if (type === 'PROMISE') return trigger !== executionAsyncId();
  return type === 'PROCESSWRAP' || ENDS_WITH_CALLBACK.has(type) || CRYPTO.has(type);
}

/** Node.js reports a cleared timer only when the event loop turns, so a waiting turn turns it. */
const POLL_MS = 5;

/** How long a turn has to do nothing but wait before it is over without what it waits for. */
const PATIENCE_MS = 1000;
/** The longest timer that the turn waits for. */
const LONGEST_SLEEP_MS = 5000;

/** How a turn depends on a piece of unfinished work. */
const Part = Object.freeze({
  /** It ends by itself, so the turn lasts at least as long. */
  BUSY: 'busy',
  /** It may wait for an event that only comes in another turn, such as an answer to a question. */
  WAITING: 'waiting',
  /** It has nothing to do with the turn. */
  BACKGROUND: 'background',
});

function partOf({ type, timer, job }) {
  if (type === 'PROMISE') return Part.WAITING;
  // Without a callback the job was over at once, but Node.js only tells when it frees it.
  if (job !== null) return job.deref()?.ondone ? Part.BUSY : Part.BACKGROUND;
  if (timer === null) return Part.BUSY;
  // A timer that repeats or was unref'd is background work.
  if (timer._repeat != null || timer.hasRef?.() === false) return Part.BACKGROUND;
  // So is a long one: libraries set many as timeouts. Code that awaits one is still waiting.
  return timer._idleTimeout > LONGEST_SLEEP_MS ? Part.BACKGROUND : Part.BUSY;
}

class Turn {
  /** Unfinished work by its async id. */
  #pending = new Map();
  /** Connections on which a request has no answer yet. */
  #asking = new Set();
  #lastActive = performance.now();

  /**
   * @param {string} id
   * @param {string} [seed]
   */
  constructor(id, seed) {
    this.id = id;
    this.chance = seed && new Chance(seed);
    this.waiter = null;
    this.poll = null;
  }

  started(id, work) {
    this.#pending.set(id, work);
    this.#lastActive = performance.now();
  }

  finished(id) {
    this.#pending.delete(id);
    this.#lastActive = performance.now();
  }

  typeOf(id) {
    return this.#pending.get(id)?.type;
  }

  asks(socket) {
    this.#asking.add(socket);
  }

  answered(socket) {
    if (this.#asking.delete(socket)) this.#lastActive = performance.now();
  }

  isIdle() {
    if (this.#asking.size > 0) return false;
    let isWaiting = false;
    for (const work of this.#pending.values()) {
      const part = partOf(work);
      if (part === Part.BUSY) return false;
      isWaiting ||= part === Part.WAITING;
    }
    return !isWaiting || performance.now() - this.#lastActive >= PATIENCE_MS;
  }
}

class Turns {
  /** The turn whose event caused the running code. It may be over by now. */
  #context = new AsyncLocalStorage();
  /** Turn of each unfinished piece of work. */
  #owners = new Map();
  /** Turn of each connection on which a request has no answer yet. */
  #asking = new WeakMap();
  /** Connections that bring events. */
  #sources = new WeakSet();
  /** Connections for requests that go to Lenticel. */
  #routed = new WeakSet();
  /** Work caused by events outside of a turn, such as the program's start, has no turn. */
  #current = null;

  constructor() {
    const finished = (id) => this.#finished(id);
    createHook({
      init: (id, type, trigger, resource) => {
        const turn = this.#cause();
        if (!turn || !isCounted(type, trigger)) return;
        this.#owners.set(id, turn);
        turn.started(id, {
          type,
          timer: type === 'Timeout' ? resource : null,
          job: CRYPTO.has(type) ? new WeakRef(resource) : null,
        });
      },
      after: (id) => {
        const type = this.#owners.get(id)?.typeOf(id);
        if (ENDS_WITH_CALLBACK.has(type) || CRYPTO.has(type)) finished(id);
      },
      promiseResolve: finished,
      destroy: finished,
    }).enable();
  }

  /**
   * The turn that new work belongs to, if any.
   *
   * What an earlier turn left waiting goes on because of a later event, so it
   * is part of the turn that is open now.
   */
  #cause() {
    return this.#context.getStore() && this.#current;
  }

  /** The random values of the turn whose code is running. */
  chance() {
    return this.#cause()?.chance;
  }

  /** Watches all other connections that the program opens: a request lasts until data comes back. */
  watch(Socket) {
    const turns = this;
    const { _writeGeneric: write, push, _destroy: destroy } = Socket.prototype;
    const answered = (socket) => {
      const turn = turns.#asking.get(socket);
      turns.#asking.delete(socket);
      turn?.answered(socket);
      return turn;
    };
    // Node.js writes again what was written before the connection was open.
    const early = new WeakSet();
    Socket.prototype._writeGeneric = function lenticelWrite(isMany, data, ...args) {
      if (early.delete(this)) return write.call(this, isMany, data, ...args);
      if (this.connecting) early.add(this);
      const turn = turns.#cause();
      if (!turn && turns.#routed.has(this)) {
        return write.call(this, isMany, isMany ? ofBackgroundMany(data) : ofBackground(data), ...args);
      }
      // Standard output is a socket too, but one that never answers.
      if (turn && this.readable && this.server == null && !turns.#sources.has(this)) {
        answered(this);
        turns.#asking.set(this, turn);
        turn.asks(this);
      }
      return write.call(this, isMany, data, ...args);
    };
    Socket.prototype.push = function lenticelPush(...args) {
      const turn = answered(this);
      if (!turn) return push.apply(this, args);
      // What the program does with the answer belongs to the turn that asked.
      return turns.#context.run(turn, () => push.apply(this, args));
    };
    Socket.prototype._destroy = function lenticelDestroy(...args) {
      answered(this);
      return destroy.apply(this, args);
    };
  }

  /** `socket` carries requests to Lenticel, which has to know those that belong to no turn. */
  route(socket) {
    this.#routed.add(socket);
  }

  /** Everything that `socket` receives from now on belongs to the turn open at that moment. */
  follow(socket) {
    this.#sources.add(socket);
    const { push } = socket;
    const context = this.#context;
    const current = () => this.#current;
    socket.push = function lenticelPush(...args) {
      return context.run(current(), () => push.apply(this, args));
    };
  }

  begin(id, seed) {
    this.#current = new Turn(id, seed);
  }

  /** Calls `done` once all work of the current turn is over. */
  whenIdle(id, done) {
    const turn = this.#current;
    if (turn?.id !== id) return;
    turn.waiter = done;
    turn.poll ??= this.#context.exit(() => setInterval(() => this.#check(turn), POLL_MS));
    this.#check(turn);
  }

  #finished(id) {
    const turn = this.#owners.get(id);
    if (!turn) return;
    this.#owners.delete(id);
    turn.finished(id);
    this.#check(turn);
  }

  #check(turn) {
    if (!turn.waiter || !turn.isIdle()) return;
    // Something may still start in the same round of the event loop.
    this.#context.exit(() => setImmediate(() => {
      if (!turn.waiter || !turn.isIdle()) return;
      const { waiter } = turn;
      turn.waiter = null;
      clearInterval(turn.poll);
      // It stays the current turn: the runner may still wait for one of its requests.
      waiter();
    }));
  }
}

module.exports = { Turns };
