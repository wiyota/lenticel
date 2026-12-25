// Knows which asynchronous work belongs to the current turn, and when it is over.
'use strict';

const { AsyncLocalStorage } = require('node:async_hooks');

const { Chance } = require('./chance.cjs');
const { ofBackground, ofBackgroundMany } = require('./origin.cjs');
const { Polls, isLater } = require('./polls.cjs');
// Bun does not tell about promises, so there it takes other means.
const { Work } = process.versions.bun ? require('./calls.cjs') : require('./hooks.cjs');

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
  // Bun does not tell about a cleared one.
  if (timer._destroyed) return Part.BACKGROUND;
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

  /**
   * @param {Polls} polls
   * @param {(turn: Turn) => boolean} isHeld whether code of the turn waits for something not told here
   */
  isIdle(polls, isHeld = () => false) {
    if (this.#asking.size > 0) return false;
    let isWaiting = false;
    for (const work of this.#pending.values()) {
      const part = partOf(work);
      if (part === Part.BUSY) return false;
      isWaiting ||= part === Part.WAITING && !polls.isWaitingIn(work.strand);
    }
    isWaiting ||= isHeld(this);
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
  #work;

  /** @param {string} [polls] the paths at which the program asks for events, as in `LENTICEL_POLLS` */
  constructor(polls) {
    this.#polls = new Polls(polls);
    this.#work = new Work(this, this.#context, this.#polls);
  }

  /**
   * The turn that new work belongs to, if any.
   *
   * What an earlier turn left waiting goes on because of a later event, so it
   * is part of the turn that is open now.
   */
  cause() {
    return this.#work.isCause(this.#context.getStore()) ? this.#current : null;
  }

  /** The random values of the turn whose code is running. */
  chance() {
    return this.cause()?.chance;
  }

  /** `turn` has to wait for `work`, until `finished` is called with the same `id`. */
  started(turn, id, work) {
    this.#owners.set(id, turn);
    turn.started(id, work);
  }

  finished(id) {
    const turn = this.#owners.get(id);
    if (!turn) return;
    this.#owners.delete(id);
    turn.finished(id);
    this.#check(turn);
  }

  typeOf(id) {
    return this.#owners.get(id)?.typeOf(id);
  }

  /** The unfinished work `id` goes on because of `strand`, though it still waits. */
  passes(id, strand) {
    this.#owners.get(id)?.passes(id, strand);
  }

  /**
   * Follows a request that is not made through a `Socket`.
   *
   * @template T
   * @param {{ path: string, isRouted: boolean }} request `isRouted` if it goes to Lenticel
   * @param {(isOfBackground: boolean) => Promise<T>} send tells Lenticel if no event caused it
   */
  request({ path, isRouted }, send) {
    const key = {};
    if (isRouted && this.#polls.sends(key, `GET ${path} HTTP/1.1\r\n`)) {
      this.#work.polls();
      return send(false).then((answer) => {
        this.#work.arrive(this.#polls.answer(key), () => {});
        return answer;
      });
    }
    return this.#work.counted(() => send(isRouted && !this.cause()));
  }

  /** Watches all other connections that the program opens: a request lasts until data comes back. */
  watch(Socket) {
    this.#work.watch(Socket);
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
      const turn = turns.cause();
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
      if (events) return turns.#work.arrive(events, () => push.apply(this, args));
      // What the program does with the answer belongs to the turn that asked.
      const strand = answered(this);
      if (!strand) return push.apply(this, args);
      return turns.#context.run(turns.#work.resumed(strand), () => push.apply(this, args));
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
    const turns = this;
    const { push } = socket;
    socket.push = function lenticelPush(...args) {
      return turns.receive(() => push.apply(this, args));
    };
  }

  /** Starts something that may stay after the turn that caused it, such as a connection. */
  lasting(start) {
    return this.#work.lasting(start);
  }

  /** Runs `react` because of something that `lasting` started. */
  reacts(react) {
    return this.#work.reacts(react);
  }

  /** From now on the running code belongs to the open turn, because it got an event. */
  enterEvent() {
    this.#context.enterWith(this.#current && this.#work.strandOf(this.#current));
  }

  /** The same for code that runs because of something that `lasting` started. */
  enterReaction() {
    this.#context.enterWith(this.#work.resumed(this.#context.getStore()));
  }

  /** Runs `deliver`, which hands an event to the program, as part of the open turn. */
  receive(deliver) {
    return this.#context.run(this.#current && this.#work.strandOf(this.#current), deliver);
  }

  begin(id, seed) {
    this.#current = new Turn(id, seed);
  }

  /** Calls `done` once all work of the current turn is over. */
  whenIdle(id, done) {
    const turn = this.#current;
    if (turn?.id !== id) return;
    turn.waiter = done;
    this.#work.waits(turn);
    turn.poll ??= this.#context.exit(() => setInterval(() => this.#check(turn), POLL_MS));
    this.#check(turn);
  }

  #check(turn) {
    if (!turn.waiter || !turn.isIdle(this.#polls)) return;
    // Something may still start in the same round of the event loop.
    this.#context.exit(() => setImmediate(() => {
      if (!turn.waiter || !turn.isIdle(this.#polls, (held) => this.#work.isHeld(held))) return;
      const { waiter } = turn;
      turn.waiter = null;
      clearInterval(turn.poll);
      // It stays the current turn: the runner may still wait for one of its requests.
      waiter();
    }));
  }
}

module.exports = { Turns };
