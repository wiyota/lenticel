// Gives a turn the same random values each time it runs.
//
// A program that starts over has to ask for the same things again, or its
// requests do not match the ones that were recorded. So a turn draws from a
// stream that depends on nothing but its event. All other work gets real
// randomness.
'use strict';

const crypto = require('node:crypto');
const { syncBuiltinESMExports } = require('node:module');

const { createHash } = crypto;
const BLOCK = 4096;

/** The random values of one turn. */
class Chance {
  #seed;
  #block = Buffer.alloc(0);
  #blocks = 0;

  /** @param {string} seed In hexadecimal. The runner keeps it secret, so nobody else can tell what follows. */
  constructor(seed) {
    this.#seed = Buffer.from(seed, 'hex');
  }

  /** Overwrites `bytes`. */
  fill(bytes) {
    for (let at = 0; at < bytes.length;) {
      if (this.#block.length === 0) this.#block = this.#next();
      const copied = this.#block.copy(bytes, at);
      this.#block = this.#block.subarray(copied);
      at += copied;
    }
    return bytes;
  }

  #next() {
    const hash = createHash('shake256', { outputLength: BLOCK });
    return hash.update(this.#seed).update(String(this.#blocks++)).digest();
  }

  /** A number from 0 to 1, without 1. */
  number() {
    const bits = this.fill(Buffer.alloc(8)).readBigUInt64LE();
    return Number(bits >> 11n) / 2 ** 53;
  }

  uuid() {
    const bytes = this.fill(Buffer.alloc(16));
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    return bytes.toString('hex').replace(/^(.{8})(.{4})(.{4})(.{4})/, '$1-$2-$3-$4-');
  }
}

/** The bytes of `view`, or `size` of its elements from `offset` on. */
function bytesOf(view, offset = 0, size = undefined) {
  if (!ArrayBuffer.isView(view)) return new Uint8Array(view, offset, size);
  const width = view.BYTES_PER_ELEMENT ?? 1;
  const length = size === undefined ? view.byteLength - offset * width : size * width;
  return new Uint8Array(view.buffer, view.byteOffset + offset * width, length);
}

/** Draws from `current()`, which is undefined outside of turns. */
function install(current) {
  // In a turn the original runs too: it checks the arguments and makes the result.
  const replace = (owner, name, draw) => {
    const original = owner[name];
    owner[name] = {
      [name](...args) {
        const chance = current();
        if (!chance) return original.apply(this, args);
        const callback = args.at(-1);
        if (typeof callback !== 'function') return draw(chance, original.apply(this, args), args);
        const drawn = [];
        const others = args.slice(0, -1);
        // Drawn now, because callbacks may come in another order the next time.
        const later = new Chance(chance.fill(Buffer.alloc(32)).toString('hex'));
        return original.call(this, ...others, (error, result) => {
          if (!error) drawn.push(draw(later, result, others));
          callback(error, ...drawn);
        });
      },
    }[name];
  };
  const fill = (chance, view, [, offset, size] = []) => {
    chance.fill(bytesOf(view, offset, size));
    return view;
  };
  const uuid = (chance) => chance.uuid();
  replace(Math, 'random', (chance) => chance.number());
  replace(crypto, 'randomBytes', (chance, bytes) => fill(chance, bytes));
  replace(crypto, 'randomFillSync', fill);
  replace(crypto, 'randomFill', fill);
  replace(crypto, 'randomUUID', uuid);
  replace(crypto, 'randomInt', (chance, _, args) => {
    const [min, max] = args.length > 1 ? args : [0, args[0]];
    return min + Math.floor(chance.number() * (max - min));
  });
  const { prototype } = crypto.webcrypto.constructor;
  replace(prototype, 'randomUUID', uuid);
  replace(prototype, 'getRandomValues', (chance, view) => fill(chance, view));
  syncBuiltinESMExports();
}

module.exports = { Chance, install };
