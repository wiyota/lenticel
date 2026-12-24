// Knows which asynchronous work belongs to the current turn, and when it is over.
'use strict';

const { AsyncLocalStorage, AsyncResource, createHook, executionAsyncId } = require('node:async_hooks');

const { Chance } = require('./chance.cjs');
const { ofBackground, ofBackgroundMany } = require('./origin.cjs');
const { Polls, Wakes, isLater } = require('./polls.cjs');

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

  /** The unfinished work goes on because of `strand`, though it still waits. */
  passes(id, strand) {
    const work = this.#pending.get(id);
    if (work && isLater(strand, work.strand)) work.strand = strand;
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

  /** @param {Polls} polls */
  isIdle(polls) {
    if (this.#asking.size > 0) return false;
    let isWaiting = false;
    for (const work of this.#pending.values()) {
      const part = partOf(work);
      if (part === Part.BUSY) return false;
      isWaiting ||= part === Part.WAITING && !polls.isWaitingIn(work.strand);
    }
    return !isWaiting || performance.now() - this.#lastActive >= PATIENCE_MS;
  }
}

class Turns {
  /** What caused the running code: a turn, which may be over by now, or a strand of `#polls`. */
  #context = new AsyncLocalStorage();
  /** Turn of each unfinished piece of work. */
  #owners = new Map();
  /** Turn of each connection on which a request has no answer yet, and what caused the request. */
  #asking = new WeakMap();
  /** Connections that bring events. */
  #sources = new WeakSet();
  /** Connections for requests that go to Lenticel. */
  #routed = new WeakSet();
  /** Work caused by events outside of a turn, such as the program's start, has no turn. */
  #current = null;
  #polls;
  /** What caused each callback that is running, the innermost last. */
  #running = [];
  /** What `Promise.race` and `Promise.any` wait for, by the promise they returned. */
  #races = new Map();
  /** The promises of the race that is starting, its own first. */
  #starting = null;

  /** @param {string} [polls] the paths at which the program asks for events, as in `LENTICEL_POLLS` */
  constructor(polls) {
    this.#polls = new Polls(polls);
    if (polls) this.#followWakes();
    const finished = (id) => this.#finished(id);
    createHook({
      init: (id, type, trigger, resource) => {
        const turn = this.#cause();
        if (!turn) return;
        if (type === 'PROMISE') this.#starting?.push(id);
        if (!isCounted(type, trigger)) return;
        this.#owners.set(id, turn);
        turn.started(id, {
          type,
          strand: this.#context.getStore(),
          timer: type === 'Timeout' ? resource : null,
          job: CRYPTO.has(type) ? new WeakRef(resource) : null,
        });
      },
      after: (id) => {
        const type = this.#owners.get(id)?.typeOf(id);
        if (ENDS_WITH_CALLBACK.has(type) || CRYPTO.has(type)) finished(id);
      },
      promiseResolve: (id) => {
        finished(id);
        this.#races.get(id)?.forEach(finished);
        this.#races.delete(id);
      },
      destroy: (id) => {
        finished(id);
        this.#races.delete(id);
      },
    }).enable();
    this.#watchRaces();
  }

  /** A race waits for its first promise only, however long the others take. */
  #watchRaces() {
    const turns = this;
    for (const name of ['race', 'any']) {
      const start = Promise[name];
      Promise[name] = { [name](...args) {
        const outer = turns.#starting;
        turns.#starting = [];
        try {
          return start.apply(this, args);
        } finally {
          const [race, ...waits] = turns.#starting;
          if (race !== undefined) turns.#races.set(race, waits);
          turns.#starting = outer;
        }
      } }[name];
    }
  }

  /**
   * Has code that waited for events belong to those that made it go on.
   *
   * It may wait for a promise, or have its own context restored as they arrive, as clients of HTTP do.
   */
  #followWakes() {
    const wakes = new Wakes();
    createHook({
      init(id, type, trigger) {
        if (type === 'PROMISE' && trigger !== executionAsyncId()) wakes.waits(id, trigger);
      },
      promiseResolve: (id) => wakes.settled(id, this.#context.getStore()),
      before: (id) => {
        const strand = wakes.begins(id) ?? this.#running.at(-1);
        if (isLater(strand, this.#context.getStore())) this.#context.enterWith(strand);
        const cause = this.#context.getStore();
        for (const wait of wakes.above(id)) this.#owners.get(wait)?.passes(wait, cause);
        this.#running.push(cause);
      },
      after: (id) => {
        this.#running.pop();
        wakes.ends(id);
      },
      destroy: (id) => wakes.forget(id),
    }).enable();
    // Since Node.js 24 this restores the context only after the hook above.
    const turns = this;
    const { runInAsyncScope } = AsyncResource.prototype;
    AsyncResource.prototype.runInAsyncScope = function lenticelRun(callback, self, ...args) {
      const strand = turns.#running.at(-1);
      return runInAsyncScope.call(this, () => {
        const run = () => callback.apply(self, args);
        return isLater(strand, turns.#context.getStore()) ? turns.#context.run(strand, run) : run();
      });
    };
    // Nothing that runs then ends as usual.
    process.on('uncaughtExceptionMonitor', () => { this.#running = []; });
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
      const asked = turns.#asking.get(socket);
      turns.#asking.delete(socket);
      asked?.turn.answered(socket);
      return asked?.strand;
    };
    // Node.js writes again what was written before the connection was open.
    const early = new WeakSet();
    Socket.prototype._writeGeneric = function lenticelWrite(isMany, data, ...args) {
      if (early.delete(this)) return write.call(this, isMany, data, ...args);
      if (this.connecting) early.add(this);
      if (turns.#routed.has(this) && turns.#polls.sends(this, isMany ? data[0].chunk : data)) {
        answered(this);
        return write.call(this, isMany, data, ...args);
      }
      const turn = turns.#cause();
      if (!turn && turns.#routed.has(this)) {
        return write.call(this, isMany, isMany ? ofBackgroundMany(data) : ofBackground(data), ...args);
      }
      // Standard output is a socket too, but one that never answers.
      if (turn && this.readable && this.server == null && !turns.#sources.has(this)) {
        answered(this);
        turns.#asking.set(this, { turn, strand: turns.#context.getStore() });
        turn.asks(this);
      }
      return write.call(this, isMany, data, ...args);
    };
    Socket.prototype.push = function lenticelPush(...args) {
      const events = turns.#polls.answer(this);
      if (events) return turns.#arrive(events, () => push.apply(this, args));
      // What the program does with the answer belongs to the turn that asked.
      const strand = answered(this);
      if (!strand) return push.apply(this, args);
      return turns.#context.run(strand, () => push.apply(this, args));
    };
    Socket.prototype._destroy = function lenticelDestroy(...args) {
      answered(this);
      return destroy.apply(this, args);
    };
  }

  /** Runs `receive`, which hands the events of `strand` to the program. */
  #arrive(strand, receive) {
    this.#running.push(strand);
    try {
      return this.#context.run(strand, receive);
    } finally {
      this.#running.pop();
    }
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
    if (!turn.waiter || !turn.isIdle(this.#polls)) return;
    // Something may still start in the same round of the event loop.
    this.#context.exit(() => setImmediate(() => {
      if (!turn.waiter || !turn.isIdle(this.#polls)) return;
      const { waiter } = turn;
      turn.waiter = null;
      clearInterval(turn.poll);
      // It stays the current turn: the runner may still wait for one of its requests.
      waiter();
    }));
  }
}

module.exports = { Turns };
