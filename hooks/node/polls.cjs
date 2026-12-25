// Follows programs that ask for their events again and again, such as with Telegram's getUpdates.
//
// The answer to such a request is an event. The program waits for it in a loop that began before
// any turn, and a promise goes on in the context of the code that waits for it. So here the code
// belongs to the turn that settled the promise: that is what caused it to go on.
'use strict';

const { startIn } = require('./origin.cjs');

/** Reads "/getUpdates,/sync": the ends of the paths that a program asks for events at. */
function parse(text = '') {
  const ends = text.split(',').filter(Boolean).map((end) => end.trim().toLowerCase());
  return (line) => {
    const [path] = line.split(' ')[1].split('?');
    return ends.some((end) => path.toLowerCase().endsWith(end));
  };
}

/** What one answer to a request for events caused. A later one has a higher number. */
class Strand {
  constructor(number) {
    this.number = number;
  }
}

/**
 * Which promises wait for which, to know what goes on when one is settled.
 *
 * Node.js tells which promise an `await` waits for, but not which function it holds up. That shows in
 * the order in which things begin: a function that is called makes its promise and runs up to its
 * first `await`, and only then the caller awaits that promise. Later the function has gone on, and
 * holds itself up again at the end.
 */
class Wakes {
  /** The waits for each promise. */
  #waiters = new Map();
  /** What each wait waits for. */
  #awaited = new Map();
  /** What settled the promise of each wait, if that is known. */
  #woken = new Map();
  /** The promise of the function that each wait holds up. */
  #held = new Map();
  /** The waits that began since the running callback did, of functions not known yet. */
  #fresh = [];

  /** The wait `id` for the promise `awaited` begins. */
  waits(id, awaited) {
    // Ids grow, so the first wait after that promise was made is its own function's.
    const first = this.#fresh.findIndex((wait) => wait > awaited);
    if (first >= 0) this.#held.set(...this.#fresh.splice(first, 1), awaited);
    this.#fresh.push(id);
    this.#awaited.set(id, awaited);
    const waiters = this.#waiters.get(awaited);
    if (waiters) waiters.add(id);
    else this.#waiters.set(awaited, new Set([id]));
  }

  /** `strand` settled the promise `id`. A promise that it is settled with may do so again. */
  settled(id, strand) {
    for (const waiter of this.#waiters.get(id) ?? []) this.#woken.set(waiter, strand);
  }

  /** The wait `id` is over. Returns what ended it, if that is known. */
  begins(id) {
    this.#fresh = [];
    return this.#woken.get(id);
  }

  /** What the wait `id` held up has run up to its end or its next wait. */
  ends(id) {
    const held = this.#held.get(id);
    const last = this.#fresh.at(-1);
    if (held !== undefined && last !== undefined) this.#held.set(last, held);
    this.#fresh = [];
    this.forget(id);
  }

  /** The waits that go on only after the wait `id`. */
  above(id) {
    const above = new Set([id]);
    for (const wait of above) {
      for (const waiter of this.#waiters.get(this.#held.get(wait)) ?? []) above.add(waiter);
    }
    above.delete(id);
    return above;
  }

  forget(id) {
    this.#woken.delete(id);
    this.#held.delete(id);
    const awaited = this.#awaited.get(id);
    if (awaited === undefined) return;
    this.#awaited.delete(id);
    const waiters = this.#waiters.get(awaited);
    waiters?.delete(id);
    if (waiters?.size === 0) this.#waiters.delete(awaited);
  }
}

/** The connections on which the program asks for events. */
class Polls {
  #isPoll;
  /** Whether the program asks for its events this way at all. */
  areExpected;
  /** The strand of the answer, by the connection that it comes on. */
  #strands = new WeakMap();
  #answers = 0;
  /** Whether the program asked again since the last answer. */
  isAsked = false;

  /** @param {string} [paths] as in `LENTICEL_POLLS` */
  constructor(paths) {
    this.#isPoll = parse(paths);
    this.areExpected = Boolean(paths);
  }

  /** Whether `path` is one that the program asks for events at. */
  isPoll(path) {
    return this.#isPoll(`GET ${path}`);
  }

  /** The program sends `data` on `socket`. Returns whether that asks for events. */
  sends(socket, data) {
    const line = startIn(data);
    if (line) {
      this.#strands.delete(socket);
      if (this.#isPoll(line)) {
        this.#strands.set(socket, null);
        this.isAsked = true;
      }
    }
    // What does not start a request goes on with the last one.
    return this.#strands.has(socket);
  }

  /** The strand of what `socket` receives, if it is an answer with events. */
  answer(socket) {
    if (!this.#strands.has(socket)) return undefined;
    let strand = this.#strands.get(socket);
    if (!strand) {
      this.#answers += 1;
      strand = new Strand(this.#answers);
      this.#strands.set(socket, strand);
      this.isAsked = false;
    }
    return strand;
  }

  /** Whether what `strand` caused may be nothing but the wait for the next events. */
  isWaitingIn(strand) {
    return this.isAsked && strand instanceof Strand && strand.number === this.#answers;
  }
}

/** Whether code of `former` that `strand` made go on belongs to `strand` from then on. */
function isLater(strand, former) {
  return strand instanceof Strand && !(former instanceof Strand && former.number >= strand.number);
}

module.exports = { Polls, Wakes, isLater };
