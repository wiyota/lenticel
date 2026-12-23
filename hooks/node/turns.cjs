// Knows which asynchronous work belongs to the current turn, and when it is over.
'use strict';

const { AsyncLocalStorage, createHook, executionAsyncId } = require('node:async_hooks');

// Work that ends by itself, by the hook that tells its end. Sockets, servers and
// the like are left out: they stay open after the turn that happened to create them.
const ENDS_WITH_CALLBACK = new Set([
  'PROMISE', 'Timeout', 'Immediate', 'TickObject', 'Microtask',
  'TCPCONNECTWRAP', 'PIPECONNECTWRAP', 'GETADDRINFOREQWRAP', 'GETNAMEINFOREQWRAP', 'QUERYWRAP',
  'FSREQCALLBACK', 'FSREQPROMISE',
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
  return type === 'PROCESSWRAP' || ENDS_WITH_CALLBACK.has(type);
}

/** Node.js reports a cleared timer only when the event loop turns, so a waiting turn turns it. */
const POLL_MS = 5;

/** A timer that repeats or was unref'd is background work, not part of the turn. */
const isBackground = ({ timer }) =>
  timer !== null && (timer._repeat != null || timer.hasRef?.() === false);

class Turn {
  /** @param {string} id */
  constructor(id) {
    this.id = id;
    /** Unfinished work by its async id. */
    this.pending = new Map();
    this.waiter = null;
    this.poll = null;
  }

  isIdle() {
    for (const work of this.pending.values()) if (!isBackground(work)) return false;
    return true;
  }
}

class Turns {
  #context = new AsyncLocalStorage();
  /** Turn of each unfinished piece of work. */
  #owners = new Map();
  /** Work caused by events outside of a turn, such as the program's start, has no turn. */
  #current = null;

  constructor() {
    const finished = (id) => this.#finished(id);
    createHook({
      init: (id, type, trigger, resource) => {
        const turn = this.#context.getStore();
        if (!turn || !isCounted(type, trigger)) return;
        this.#owners.set(id, turn);
        turn.pending.set(id, { type, timer: type === 'Timeout' ? resource : null });
      },
      after: (id) => {
        const type = this.#owners.get(id)?.pending.get(id)?.type;
        if (ENDS_WITH_CALLBACK.has(type)) finished(id);
      },
      promiseResolve: finished,
      destroy: finished,
    }).enable();
  }

  /** Everything that `socket` receives from now on belongs to the turn open at that moment. */
  follow(socket) {
    const { push } = socket;
    const context = this.#context;
    const current = () => this.#current;
    socket.push = function lenticelPush(...args) {
      return context.run(current(), () => push.apply(this, args));
    };
  }

  begin(id) {
    this.#current = new Turn(id);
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
    turn.pending.delete(id);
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
