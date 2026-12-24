// Tells Lenticel which requests no event caused.
//
// A program that starts sends requests of its own, such as the list of its
// commands, and its first events may already be there. Lenticel records the
// requests of a turn, to answer them again if the turn has to be repeated.
// Those others must not be among them, because a repeated turn does not send them.
'use strict';

const HEADER = 'lenticel-turn: none\r\n';
const START = /^[A-Z]+ [^\r\n]* HTTP\/1\.1\r\n/;

/** The first line of `data`, if it starts an HTTP request. */
function startIn(data) {
  // Characters and bytes are the same in latin1.
  return START.exec(typeof data === 'string' ? data : data.latin1Slice(0, 16_384))?.[0];
}

/** `data` with the header, if it starts an HTTP request. */
function ofBackground(data) {
  const line = startIn(data);
  if (!line) return data;
  if (typeof data === 'string') return line + HEADER + data.slice(line.length);
  return Buffer.concat([Buffer.from(line + HEADER, 'latin1'), data.subarray(line.length)]);
}

/** The same for several writes that go out together. */
function ofBackgroundMany(writes) {
  const [first, ...others] = writes;
  const marked = [{ ...first, chunk: ofBackground(first.chunk) }, ...others];
  marked.allBuffers = writes.allBuffers;
  return marked;
}

module.exports = { ofBackground, ofBackgroundMany, startIn };
