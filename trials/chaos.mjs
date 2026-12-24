// What the trials share: programs that run on this machine, and a runner that is killed or frozen
// at random moments.
import { spawn } from 'node:child_process';
import { createWriteStream, mkdtempSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { setTimeout as sleep } from 'node:timers/promises';
import { fileURLToPath } from 'node:url';

export const range = (text) => text.split('-').map(Number);
export const between = ([shortest, longest]) => shortest + Math.random() * (longest - shortest);

/** `none`, `kill`, or `pause`: another runner takes over while the first is frozen. */
export const MODE = process.env.MODE ?? 'kill';
const LIFE = range(process.env.LIFE ?? '3000-9000');

const target = process.env.CARGO_TARGET_DIR ?? join(dirname(fileURLToPath(import.meta.url)), '../target');

export class Chaos {
  #children = new Set();
  #log;
  #state = 'running';
  #seenReady;
  /** Settled once the program under the runner said that it is ready. */
  ready = new Promise((resolve) => { this.#seenReady = resolve; });
  /** How often a runner was killed or frozen. */
  disturbed = 0;

  /**
   * @param {string} name of the platform and of the example that runs a program on it
   * @param {string} greeting what the program prints when it is ready
   */
  constructor(name, greeting) {
    this.name = name;
    this.greeting = greeting;
    this.out = mkdtempSync(join(tmpdir(), `lenticel-${name}-`));
    this.logFile = join(this.out, 'runner.log');
    this.#log = createWriteStream(this.logFile);
  }

  #start(command, args, env) {
    const child = spawn(command, args, { stdio: ['ignore', 'pipe', 'pipe'], env: { ...process.env, ...env } });
    child.stdout.pipe(this.#log, { end: false });
    child.stderr.pipe(this.#log, { end: false });
    child.stdout.on('data', (text) => {
      if (String(text).includes(this.greeting)) this.#seenReady();
    });
    child.gone = new Promise((resolve) => child.once('close', (code) => resolve(code)));
    this.#children.add(child);
    child.gone.then(() => this.#children.delete(child));
    return child;
  }

  /** From now on the runner is left alone. */
  calm() {
    this.#state = 'finishing';
  }

  /**
   * Runs `command` under Lenticel, and disturbs the runner until `calm`. Only ends with an error.
   *
   * @param {string} tokens the file with the credentials
   * @param {string[]} command the program and its arguments
   * @param {Record<string, string>} env of the runner
   * @param {number} count how many runners share the program. A single one is replaced when it is
   *   frozen, and has to end then. One of several is only frozen for a while.
   */
  async run(tokens, command, env = {}, count = 1) {
    const socket = join(this.out, 'plot.sock');
    this.#start(join(target, 'debug/lenticel-plotd'), [socket]);
    await sleep(300);
    const example = join(target, 'debug/examples', this.name);
    const start = () => this.#start(example, [socket, tokens, ...command], env);
    const runners = Array.from({ length: count }, start);
    await this.ready;
    for (;;) {
      const ended = await Promise.race([...runners.map(({ gone }) => gone.then((code) => ({ code }))), sleep(between(LIFE))]);
      if (ended) throw new Error(`the runner stopped by itself with ${ended.code}; see ${this.out}`);
      if (this.#state !== 'running' || MODE === 'none') continue;
      this.disturbed += 1;
      const at = Math.floor(Math.random() * count);
      const former = runners[at];
      if (MODE === 'kill') {
        former.kill('SIGKILL');
        await former.gone;
        runners[at] = start();
      } else if (count > 1) {
        former.kill('SIGSTOP');
        await sleep(4000);
        former.kill('SIGCONT');
      } else {
        former.kill('SIGSTOP');
        runners[at] = start();
        await sleep(4000);
        former.kill('SIGCONT');
        if (await Promise.race([former.gone, sleep(20_000, 'alive')]) === 'alive') {
          throw new Error(`the former runner goes on; see ${this.out}`);
        }
      }
    }
  }

  close() {
    for (const child of this.#children) child.kill('SIGKILL');
  }
}

/**
 * What each message "trial <n>" led to, among `messages` with their text and reactions. It has to be one
 * answer "answer <n> ...", which was edited to end with "done", and one reaction.
 */
export function results(messages) {
  return messages.filter(({ text }) => text.startsWith('trial ')).map(({ text, reactions }) => {
    const answers = messages.filter((other) => other.text.startsWith(`${text.replace('trial', 'answer')} `));
    return {
      text,
      answers: answers.length,
      edited: answers.filter((answer) => answer.text.endsWith(' done')).length,
      reactions: reactions.length,
    };
  });
}
export const isDone = ({ text, ...counts }) => Object.values(counts).every((count) => count === 1);
/** The same, but maybe more than once, which no waiting changes. */
export const isOver = ({ text, ...counts }) => Object.values(counts).every((count) => count > 0);

/** Prints what `last`, the results, amount to, with `more`. */
export function report(last, chaos, more) {
  const wrong = last.filter((result) => !isDone(result));
  console.log(JSON.stringify({
    mode: MODE,
    asked: last.length,
    handledOnce: last.length - wrong.length,
    unanswered: last.filter(({ answers }) => answers === 0).length,
    answeredTwice: last.filter(({ answers }) => answers > 1).length,
    disturbed: chaos.disturbed,
    ...more,
    log: chaos.logFile,
  }, null, 2));
  if (wrong.length) console.log('wrong:', JSON.stringify(wrong));
}
