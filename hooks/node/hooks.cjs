// Follows the work of a turn in Node.js, which tells about each promise and operation.
'use strict';

const { AsyncResource, createHook, executionAsyncId } = require('node:async_hooks');

const { Wakes, isLater } = require('./polls.cjs');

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

class Work {
  #context;
  #turns;
  /** What caused each callback that is running, the innermost last. */
  #running = [];
  /** What `Promise.race` and `Promise.any` wait for, by the promise they returned. */
  #races = new Map();
  /** The promises of the race that is starting, its own first. */
  #starting = null;

  /**
   * @param {import('./turns.cjs').Turns} turns
   * @param {import('node:async_hooks').AsyncLocalStorage} context what caused the running code
   * @param {import('./polls.cjs').Polls} polls
   */
  constructor(turns, context, polls) {
    this.#turns = turns;
    this.#context = context;
    if (polls.areExpected) this.#followWakes();
    const finished = (id) => turns.finished(id);
    createHook({
      init: (id, type, trigger, resource) => {
        const turn = turns.cause();
        if (!turn) return;
        if (type === 'PROMISE') this.#starting?.push(id);
        if (!isCounted(type, trigger)) return;
        turns.started(turn, id, {
          type,
          strand: context.getStore(),
          timer: type === 'Timeout' ? resource : null,
          job: CRYPTO.has(type) ? new WeakRef(resource) : null,
        });
      },
      after: (id) => {
        const type = turns.typeOf(id);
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

  /** Whether code of `strand` was caused by an event. */
  isCause(strand) {
    return Boolean(strand);
  }

  /** What the code belongs to that an event of `turn` causes. */
  strandOf(turn) {
    return turn;
  }

  /** What the code belongs to that goes on because of an answer to `strand`. */
  resumed(strand) {
    return strand;
  }

  /** Runs `receive`, which hands the events of `strand` to the program. */
  arrive(strand, receive) {
    this.#running.push(strand);
    try {
      return this.#context.run(strand, receive);
    } finally {
      this.#running.pop();
    }
  }

  /** The runner has begun to wait for the end of `turn`. */
  waits() {}

  /** Whether code waits for something else than the work that was told. */
  isHeld() {
    return false;
  }

  /** Nothing more to know about connections. */
  watch() {}

  /** A race waits for its first promise only, however long the others take. */
  #watchRaces() {
    const work = this;
    for (const name of ['race', 'any']) {
      const start = Promise[name];
      Promise[name] = { [name](...args) {
        const outer = work.#starting;
        work.#starting = [];
        try {
          return start.apply(this, args);
        } finally {
          const [race, ...waits] = work.#starting;
          if (race !== undefined) work.#races.set(race, waits);
          work.#starting = outer;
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
        for (const wait of wakes.above(id)) this.#turns.passes(wait, cause);
        this.#running.push(cause);
      },
      after: (id) => {
        this.#running.pop();
        wakes.ends(id);
      },
      destroy: (id) => wakes.forget(id),
    }).enable();
    // Since Node.js 24 this restores the context only after the hook above.
    const work = this;
    const { runInAsyncScope } = AsyncResource.prototype;
    AsyncResource.prototype.runInAsyncScope = function lenticelRun(callback, self, ...args) {
      const strand = work.#running.at(-1);
      return runInAsyncScope.call(this, () => {
        const run = () => callback.apply(self, args);
        return isLater(strand, work.#context.getStore()) ? work.#context.run(strand, run) : run();
      });
    };
    // Nothing that runs then ends as usual.
    process.on('uncaughtExceptionMonitor', () => { this.#running = []; });
  }
}

module.exports = { Work };
