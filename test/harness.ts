import { onTestFinished } from 'vitest';
import type { Message, Welcome } from '../src/stream/frames.ts';
import { dialWith, type Stream, type StreamInternals, type StreamOptions } from '../src/stream/stream.ts';
import { FakeServer, testTimeout, TimeoutError, within, type FakeConn } from './fake-server.ts';
import { goldenNamed } from './golden.ts';

export const testToken = 'pk_live_test';

export class FakeClock {
  at: number;

  constructor(at: number) {
    this.at = at;
  }
}

export class Recorder {
  readonly sleeps: number[] = [];
  readonly #waiters: Array<(ms: number) => void> = [];
  readonly #unseen: number[] = [];
  readonly #clock: FakeClock | null;

  constructor(clock: FakeClock | null = null) {
    this.#clock = clock;
  }

  internals(): StreamInternals {
    return {
      now: () => (this.#clock === null ? Date.now() : this.#clock.at),
      sleep: (ms, signal) => {
        this.sleeps.push(ms);
        if (this.#clock !== null) this.#clock.at += ms;
        const waiter = this.#waiters.shift();
        if (waiter !== undefined) waiter(ms);
        else this.#unseen.push(ms);
        return signal.aborted ? Promise.reject(signal.reason) : Promise.resolve();
      },
      pulse: (_ms, signal) => new Promise((_, reject) => signal.addEventListener('abort', () => reject(signal.reason), { once: true })),
      jitter: () => 0,
    };
  }

  slept(): Promise<number> {
    const ms = this.#unseen.shift();
    if (ms !== undefined) return Promise.resolve(ms);
    return within(new Promise((resolve) => this.#waiters.push(resolve)), testTimeout, 'a backoff');
  }
}

export class Pacer {
  readonly #asked: number[] = [];
  readonly #askWaiters: Array<(ms: number) => void> = [];
  readonly #pending: Array<() => void> = [];

  readonly pulse = (ms: number, signal: AbortSignal): Promise<void> => {
    const waiter = this.#askWaiters.shift();
    if (waiter !== undefined) waiter(ms);
    else this.#asked.push(ms);
    return new Promise((resolve, reject) => {
      const release = () => {
        signal.removeEventListener('abort', onAbort);
        resolve();
      };
      const onAbort = () => {
        const i = this.#pending.indexOf(release);
        if (i >= 0) this.#pending.splice(i, 1);
        reject(signal.reason);
      };
      this.#pending.push(release);
      signal.addEventListener('abort', onAbort, { once: true });
    });
  };

  async next(want: number): Promise<void> {
    const seen = this.#asked.shift();
    const ms =
      seen ?? (await within(new Promise<number>((resolve) => this.#askWaiters.push(resolve)), testTimeout, `the heartbeat to wait ${want} ms`));
    if (ms !== want) throw new Error(`the heartbeat waited ${ms} ms, want ${want}`);
  }

  fire(): void {
    const release = this.#pending.shift();
    if (release === undefined) throw new Error('the heartbeat was not waiting');
    release();
  }
}

export async function startServer(refuse?: (attempt: number) => number): Promise<FakeServer> {
  const fs = await FakeServer.start(refuse);
  onTestFinished(() => fs.close());
  return fs;
}

export function welcomeFrame(edit?: (w: Welcome) => void): string {
  const w = JSON.parse(goldenNamed('welcome')) as Welcome & { type: string };
  edit?.(w);
  return JSON.stringify(w);
}

export interface Dialed {
  s: Stream;
  it: AsyncIterator<Message>;
  rec: Recorder;
  c: FakeConn;
}

export async function dialWelcomed(
  fs: FakeServer,
  welcome: string,
  options: StreamOptions = {},
  clock: FakeClock | null = null,
  pacer: Pacer | null = null,
): Promise<Dialed> {
  const rec = new Recorder(clock);
  const internals = rec.internals();
  if (pacer !== null) internals.pulse = pacer.pulse;
  const pending = dialWith(testToken, { url: fs.url, ...options }, internals);
  pending.catch(() => undefined);
  const c = await fs.accept();
  c.send(welcome);
  const s = await within(pending, testTimeout, 'the dial');
  onTestFinished(() => s.close());
  return { s, it: s[Symbol.asyncIterator](), rec, c };
}

export function dialTest(fs: FakeServer, options: StreamOptions = {}): Promise<Dialed> {
  return dialWelcomed(fs, welcomeFrame(), options);
}

export function joinedReply(id: string | undefined, joined: string[], refused: Record<string, string> = {}): string {
  return JSON.stringify({
    type: 'joined',
    id,
    rooms: joined.map((room) => ({ room, class: 'bulk', kind: 'trade' })),
    refused: Object.keys(refused)
      .sort()
      .map((room) => ({ room, code: refused[room], message: 'refused' })),
  });
}

export async function joinAll(d: Dialed, ...rooms: string[]): Promise<void> {
  const done = d.s.join(rooms);
  const m = await d.c.expect('join');
  if (JSON.stringify(m.rooms) !== JSON.stringify(rooms)) throw new Error(`joined ${m.rooms}, want ${rooms}`);
  d.c.send(joinedReply(m.id, rooms));
  await within(done, testTimeout, 'the join');
}

type Of<T extends Message['type']> = Extract<Message, { type: T }>;

export async function next(it: AsyncIterator<Message>): Promise<Message> {
  const r = await within(it.next(), testTimeout, 'a message');
  if (r.done === true) throw new Error('the stream ended');
  return r.value;
}

export async function nextAs<T extends Message['type']>(it: AsyncIterator<Message>, type: T): Promise<Of<T>> {
  const m = await next(it);
  if (m.type !== type) throw new Error(`got a ${m.type} message, want a ${type}`);
  return m as Of<T>;
}

export async function reconnected(it: AsyncIterator<Message>): Promise<Of<'reconnected'>> {
  const drop = await nextAs(it, 'disconnected');
  const r = await nextAs(it, 'reconnected');
  if (r.cause !== drop.cause) throw new Error(`reconnected after ${String(r.cause)}, but the drop reported ${String(drop.cause)}`);
  return r;
}

export async function ended(it: AsyncIterator<Message>): Promise<unknown> {
  let r: IteratorResult<Message>;
  try {
    r = await within(it.next(), testTimeout, 'the stream to end');
  } catch (err) {
    if (err instanceof TimeoutError) throw err;
    return err;
  }
  if (r.done === true) return 'done';
  throw new Error(`got a ${r.value.type} message before the stream ended`);
}
