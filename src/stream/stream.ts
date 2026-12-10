import { PulsightError } from '../errors.ts';
import { abortable, ClockEstimator, Limiter, offsetSample, type ClockOffset } from './clock.ts';
import {
  BufferOverflowError,
  causeOf,
  CloseError,
  DisconnectedError,
  reconnectsOn,
  RequestError,
  statusAbnormal,
  statusMessageTooBig,
  statusNormal,
  statusStreamLimit,
  StreamClosedError,
  waitsLonger,
  type CloseEventLike,
  type Code,
} from './errors.ts';
import {
  frameText,
  parseFrame,
  type ErrorFrame,
  type Frame,
  type JoinedFrame,
  type JoinedRoom,
  type Limits,
  type Message,
  type PongFrame,
  type RoomClass,
  type RoomResult,
  type Welcome,
} from './frames.ts';

/** The production Datastream endpoint. */
export const DEFAULT_STREAM_URL = 'wss://stream.pulsight.xyz/';

const defaultBuffer = 4096;
const readLimit = 16 << 20;
const heartbeatInterval = 15_000;
const heartbeatTimeout = 10_000;
const readerTurn = 100;
const dialTimeout = 30_000;
const closeTimeout = 5_000;
const clockPingTimeout = 10_000;
const serverPingTimeout = 60_000;
const timingBurst = 4;
const timingBurstGap = 250;
const minBackoff = 1_000;
const maxBackoff = 30_000;
const busyFloor = 5_000;
const socketOpen = 1;
const closeFellBehind = 'the client fell behind';

/** The members of a WebSocket the stream uses; the platform's `WebSocket` and the `ws` package's both have them. */
export interface StreamSocket {
  readonly readyState: number;
  binaryType: string;
  onopen: ((event: any) => void) | null;
  onmessage: ((event: any) => void) | null;
  onclose: ((event: any) => void) | null;
  onerror: ((event: any) => void) | null;
  send(data: string): void;
  close(code?: number, reason?: string): void;
}

export type WebSocketConstructor = new (url: string) => StreamSocket;

export interface StreamOptions {
  /** The endpoint; {@link DEFAULT_STREAM_URL} by default. */
  url?: string;
  /** Asks for the latency stamps (`timing=1`) and measures the clock offset with the SDK's own pings. */
  timing?: boolean;
  /** How many messages the stream holds for the caller, 4096 by default, besides the `disconnected` messages, which never count. */
  buffer?: number;
  /** The WebSocket constructor for a runtime without a global one. */
  WebSocket?: WebSocketConstructor;
  /** Aborts the opening attempt. */
  signal?: AbortSignal;
}

export interface CallOptions {
  signal?: AbortSignal;
}

/** A room the stream holds, and rejoins after a reconnect. */
export interface Room {
  name: string;
  class: RoomClass;
  kind: string | null;
}

export interface StreamInternals {
  now(): number;
  sleep(ms: number, signal: AbortSignal): Promise<void>;
  pulse(ms: number, signal: AbortSignal): Promise<void>;
  jitter(n: number): number;
}

interface Config extends StreamInternals {
  url: URL;
  timing: boolean;
  buffer: number;
  WebSocket: WebSocketConstructor;
}

interface SessionEnd {
  cause: CloseError | null;
  end: unknown;
}

interface Call {
  sess: Session;
  resolve(frame: Frame): void;
  reject(err: unknown): void;
}

interface Waiter {
  resolve(result: IteratorResult<Message>): void;
  reject(err: unknown): void;
}

const errStale = new Error('pulsight stream: the connection changed before the request was sent');
const errSessionEnded = new Error('pulsight stream: the connection ended before the server answered');

class Session {
  readonly ws: StreamSocket;
  readonly welcome: Welcome;
  readonly opened: number;
  readonly limiter: Limiter;
  readonly stop = new AbortController();
  readonly ended: Promise<SessionEnd>;
  over = false;
  fatal: ErrorFrame | null = null;
  rejoin: Map<string, string[]> | null;
  results = new Map<string, RoomResult>();
  order: string[] = [];
  hold: Message[] = [];
  cause: CloseError | null = null;
  attempts = 0;
  received = 0;
  beat: { id: string; t0: number } | null = null;
  #settle!: (end: SessionEnd) => void;
  #closeTimer: ReturnType<typeof setTimeout> | undefined;

  constructor(ws: StreamSocket, welcome: Welcome, opened: number, rejoining: boolean) {
    this.ws = ws;
    this.welcome = welcome;
    this.opened = opened;
    this.limiter = new Limiter(welcome.limits.client_messages_per_second);
    this.rejoin = rejoining ? new Map() : null;
    this.ended = new Promise((resolve) => {
      this.#settle = resolve;
    });
  }

  finish(end: SessionEnd): void {
    if (this.over) return;
    this.over = true;
    clearTimeout(this.#closeTimer);
    this.#settle(end);
  }

  closeAndWait(end: SessionEnd): void {
    closeQuietly(this.ws, statusNormal, '');
    clearTimeout(this.#closeTimer);
    this.#closeTimer = setTimeout(() => this.finish(end), closeTimeout);
  }

  abandon(reason: string, end: SessionEnd): void {
    closeQuietly(this.ws, statusNormal, reason);
    this.finish(end);
  }

  release(): void {
    clearTimeout(this.#closeTimer);
    this.stop.abort();
    detach(this.ws);
    if (this.ws.readyState <= socketOpen) closeQuietly(this.ws, statusNormal, '');
  }

  async send(msg: object, signal?: AbortSignal): Promise<void> {
    const text = JSON.stringify(msg);
    await this.limiter.wait(signal);
    if (this.over || this.ws.readyState !== socketOpen) throw errSessionEnded;
    this.ws.send(text);
  }
}

function tooBig(text: string): CloseError | null {
  if (text.length <= readLimit) return null;
  return new CloseError({
    status: statusMessageTooBig,
    reason: `a message of ${text.length} UTF-16 code units exceeded the SDK's read bound of ${readLimit}`,
  });
}

function closeQuietly(ws: StreamSocket, code?: number, reason?: string): void {
  try {
    if (code === undefined) ws.close();
    else ws.close(code, reason);
  } catch {
    return;
  }
}

function detach(ws: StreamSocket): void {
  ws.onopen = null;
  ws.onmessage = null;
  ws.onerror = null;
  ws.onclose = null;
}

const envelopeBytes = utf8Length(JSON.stringify({ type: 'leave', id: 'l18446744073709551615', rooms: [] }));

function utf8Length(s: string): number {
  return new TextEncoder().encode(s).length;
}

export function nextChunk(
  limits: Limits,
  rooms: readonly string[],
  start: number,
): { chunk: string[]; next: number; oversized: string[] } {
  const maxCount = limits.max_rooms_per_message > 0 ? limits.max_rooms_per_message : 100;
  const maxBytes = limits.max_client_message_bytes > 0 ? limits.max_client_message_bytes : 16 << 10;
  const chunk: string[] = [];
  const oversized: string[] = [];
  let size = envelopeBytes;
  for (let i = start; i < rooms.length; i++) {
    const room = rooms[i] as string;
    const n = utf8Length(JSON.stringify(room)) + 1;
    if (envelopeBytes + n > maxBytes) {
      oversized.push(room);
      continue;
    }
    if (chunk.length === maxCount || size + n > maxBytes) return { chunk, next: i, oversized };
    chunk.push(room);
    size += n;
  }
  return { chunk, next: rooms.length, oversized };
}

export function backoff(attempt: number, busy: boolean, jitter: (n: number) => number): number {
  let base = attempt < 5 ? Math.min(minBackoff * 2 ** attempt, maxBackoff) : maxBackoff;
  if (busy && base < 2 * busyFloor) base = 2 * busyFloor;
  const half = base / 2;
  return half + jitter(half + 1);
}

export function retryable(err: unknown, slotMayBeHeld: boolean): [retry: boolean, busy: boolean] {
  if (err instanceof CloseError) {
    if (err.status === statusStreamLimit && slotMayBeHeld) return [true, true];
    return [reconnectsOn(err.status), waitsLonger(err.status)];
  }
  return [true, false];
}

function unique(rooms: readonly string[]): string[] {
  return [...new Set(rooms)];
}

function joinedResult(j: JoinedRoom): RoomResult {
  return { room: j.room, joined: true, class: j.class, kind: j.kind ?? null, from: j.from ?? null, refusal: null };
}

function refusedResult(room: string, code: Code, message: string): RoomResult {
  return { room, joined: false, class: null, kind: null, from: null, refusal: { code, message } };
}

function streamURL(raw: string, timing: boolean): URL {
  let url: URL;
  try {
    url = new URL(raw);
  } catch {
    throw new PulsightError(`pulsight stream: the URL ${JSON.stringify(raw)} does not parse`);
  }
  switch (url.protocol) {
    case 'ws:':
    case 'wss:':
      break;
    case 'http:':
      url.protocol = 'ws:';
      break;
    case 'https:':
      url.protocol = 'wss:';
      break;
    default:
      throw new PulsightError(`pulsight stream: the URL's scheme is ${JSON.stringify(url.protocol)}, not wss`);
  }
  if (timing) url.searchParams.set('timing', '1');
  return url;
}

export function defaultInternals(): StreamInternals {
  return {
    now: () => Date.now(),
    sleep: abortable,
    pulse: abortable,
    jitter: (n) => Math.floor(Math.random() * n),
  };
}

let openStream: (token: string, cfg: Config, signal?: AbortSignal) => Promise<Stream>;

/**
 * An open Datastream connection: iterate it for the server's messages, in order, and change its
 * rooms with {@link Stream.join} and {@link Stream.leave}. It reconnects by itself and rejoins
 * the rooms it holds; leaving the iteration, like {@link Stream.close}, closes it.
 */
export class Stream implements AsyncIterable<Message> {
  readonly #cfg: Config;
  readonly #token: string;
  readonly #abort = new AbortController();
  #inbox: Message[] = [];
  #head = 0;
  #drops = 0;
  #waiters: Waiter[] = [];
  #readyWaiters: Array<() => void> = [];
  #done = false;
  #err: unknown = null;
  #closing = false;
  #finished: Promise<void>;
  #markFinished!: () => void;
  #live: Session | null = null;
  #ready: Session | null = null;
  #welcome: Welcome | null = null;
  readonly #held = new Map<string, Room>();
  #calls = new Map<string, Call>();
  #seq = 0;
  #clock = new ClockEstimator();
  #attempt = 0;

  static {
    openStream = async (token, cfg, signal) => {
      const stream = new Stream(token, cfg);
      const sess = await stream.#connect('', false, signal);
      stream.#live = sess;
      stream.#markReady(sess);
      void stream.#run(sess);
      return stream;
    };
  }

  private constructor(token: string, cfg: Config) {
    this.#token = token;
    this.#cfg = cfg;
    this.#finished = new Promise((resolve) => {
      this.#markFinished = resolve;
    });
  }

  /** The current connection's `welcome`. */
  welcome(): Welcome {
    return structuredClone(this.#welcome as Welcome);
  }

  /** The rooms the stream holds, in the order they were joined. The stream rejoins them after a reconnect. */
  rooms(): Room[] {
    return [...this.#held.values()].map((r) => ({ ...r }));
  }

  /** The clock offset of the sample with the shortest round trip on the current connection; `null` before one, or without `timing`. */
  clockOffset(): ClockOffset | null {
    return this.#clock.best();
  }

  [Symbol.asyncIterator](): AsyncIterator<Message> {
    return {
      next: () => this.#next(),
      return: async () => {
        await this.close();
        return { done: true, value: undefined };
      },
    };
  }

  /**
   * Joins rooms and returns each one's outcome, in the order named. A room the server refuses is
   * never retried. The rooms are split into messages within the welcome's limits.
   */
  async join(rooms: readonly string[], options: CallOptions = {}): Promise<RoomResult[]> {
    const names = unique(rooms);
    const answered = new Map<string, RoomResult>();
    let start = 0;
    while (start < names.length) {
      const sess = await this.#readySession(options.signal);
      const { chunk, next, oversized } = nextChunk(sess.welcome.limits, names, start);
      for (const name of oversized) {
        answered.set(name, refusedResult(name, 'INVALID_ROOM', 'the room name does not fit in a client message'));
      }
      if (chunk.length > 0) {
        const id = this.#nextID('j');
        let reply: Frame;
        try {
          reply = await this.#roundTrip(sess, id, { type: 'join', id, rooms: chunk }, options.signal);
        } catch (err) {
          if (err === errStale) continue;
          if (err === errSessionEnded) throw this.#closing ? new StreamClosedError() : new DisconnectedError();
          throw err;
        }
        if (reply.type === 'joined') {
          for (const j of reply.rooms) answered.set(j.room, joinedResult(j));
          for (const f of reply.refused) answered.set(f.room, refusedResult(f.room, f.code, f.message));
        } else if (reply.type === 'error') {
          throw new RequestError(reply.code, reply.message);
        }
      }
      start = next;
    }
    return names.filter((name) => answered.has(name)).map((name) => answered.get(name) as RoomResult);
  }

  /** Leaves rooms; the stream stops holding them at once. */
  async leave(rooms: readonly string[], options: CallOptions = {}): Promise<void> {
    const names = unique(rooms);
    let start = 0;
    while (start < names.length) {
      const sess = await this.#readySession(options.signal);
      const { chunk, next, oversized } = nextChunk(sess.welcome.limits, names, start);
      this.#release(oversized);
      if (chunk.length > 0) {
        this.#release(chunk);
        const id = this.#nextID('l');
        let reply: Frame | null = null;
        try {
          reply = await this.#roundTrip(sess, id, { type: 'leave', id, rooms: chunk }, options.signal);
        } catch (err) {
          if (err === errStale) continue;
          if (err !== errSessionEnded) throw err;
        }
        if (reply?.type === 'error') throw new RequestError(reply.code, reply.message);
      }
      start = next;
    }
  }

  /** Closes the stream with a normal close; iteration ends and `join` and `leave` refuse. */
  async close(): Promise<void> {
    if (!this.#closing) {
      this.#closing = true;
      this.#live?.closeAndWait({ cause: null, end: new StreamClosedError() });
      this.#abort.abort(new StreamClosedError());
      this.#wakeReady();
      for (const w of this.#waiters.splice(0)) w.resolve({ done: true, value: undefined });
    }
    await this.#finished;
  }

  #next(): Promise<IteratorResult<Message>> {
    if (this.#closing) return Promise.resolve({ done: true, value: undefined });
    if (this.#head < this.#inbox.length) {
      const value = this.#inbox[this.#head] as Message;
      this.#inbox[this.#head++] = undefined as unknown as Message;
      if (value.type === 'disconnected') this.#drops--;
      if (this.#head === this.#inbox.length) {
        this.#inbox = [];
        this.#head = 0;
      } else if (this.#head > 1024 && this.#head * 2 > this.#inbox.length) {
        this.#inbox = this.#inbox.slice(this.#head);
        this.#head = 0;
      }
      return Promise.resolve({ done: false, value });
    }
    if (this.#done) return Promise.reject(this.#err);
    return new Promise((resolve, reject) => this.#waiters.push({ resolve, reject }));
  }

  get #buffered(): number {
    return this.#inbox.length - this.#head - this.#drops;
  }

  #disconnected(cause: CloseError): void {
    const m: Message = { type: 'disconnected', cause };
    const waiter = this.#waiters.shift();
    if (waiter !== undefined) {
      waiter.resolve({ done: false, value: m });
      return;
    }
    this.#inbox.push(m);
    this.#drops++;
  }

  #deliver(sess: Session, m: Message): Error | null {
    if (sess.rejoin !== null) {
      if (sess.hold.length + 2 > this.#cfg.buffer - this.#buffered) return new BufferOverflowError(this.#cfg.buffer);
      sess.hold.push(m);
      return null;
    }
    const waiter = this.#waiters.shift();
    if (waiter !== undefined) {
      waiter.resolve({ done: false, value: m });
      return null;
    }
    if (this.#buffered >= this.#cfg.buffer) return new BufferOverflowError(this.#cfg.buffer);
    this.#inbox.push(m);
    return null;
  }

  #terminal(): unknown {
    return this.#closing ? new StreamClosedError() : this.#err;
  }

  async #readySession(signal?: AbortSignal): Promise<Session> {
    for (;;) {
      if (this.#closing) throw new StreamClosedError();
      if (this.#ready !== null) return this.#ready;
      if (this.#done) throw this.#terminal();
      signal?.throwIfAborted();
      await new Promise<void>((resolve, reject) => {
        const onAbort = () => reject(signal?.reason);
        this.#readyWaiters.push(() => {
          signal?.removeEventListener('abort', onAbort);
          resolve();
        });
        signal?.addEventListener('abort', onAbort, { once: true });
      });
    }
  }

  #wakeReady(): void {
    for (const wake of this.#readyWaiters.splice(0)) wake();
  }

  #nextID(prefix: string): string {
    this.#seq++;
    return `${prefix}${this.#seq}`;
  }

  #roundTrip(sess: Session, id: string, msg: object, signal?: AbortSignal): Promise<Frame> {
    if (this.#ready !== sess) return Promise.reject(errStale);
    if (signal?.aborted) return Promise.reject(signal.reason);
    return new Promise<Frame>((resolve, reject) => {
      let settled = false;
      const settle = (fn: () => void) => {
        if (settled) return;
        settled = true;
        this.#calls.delete(id);
        signal?.removeEventListener('abort', onAbort);
        fn();
      };
      const onAbort = () => settle(() => reject(signal?.reason));
      this.#calls.set(id, {
        sess,
        resolve: (frame) => settle(() => resolve(frame)),
        reject: (err) => settle(() => reject(err)),
      });
      signal?.addEventListener('abort', onAbort, { once: true });
      sess.send(msg, signal).catch(() => settle(() => reject(signal?.aborted ? signal.reason : errSessionEnded)));
    });
  }

  #resolve(id: string | null | undefined, frame: Frame): void {
    if (id === null || id === undefined) return;
    this.#calls.get(id)?.resolve(frame);
  }

  #keep(rooms: JoinedRoom[]): void {
    for (const r of rooms) {
      this.#held.set(r.room, { name: r.room, class: r.class, kind: r.kind ?? null });
    }
  }

  #release(names: readonly string[]): void {
    for (const name of names) this.#held.delete(name);
  }

  #connect(replaces: string, rejoining: boolean, signal?: AbortSignal): Promise<Session> {
    return new Promise((resolve, reject) => {
      if (signal?.aborted) {
        reject(signal.reason);
        return;
      }
      const url = new URL(this.#cfg.url);
      if (replaces !== '') url.searchParams.set('replaces', replaces);
      let ws: StreamSocket;
      try {
        ws = new this.#cfg.WebSocket(url.toString());
      } catch (err) {
        reject(err);
        return;
      }
      ws.binaryType = 'arraybuffer';
      let fatal: ErrorFrame | null = null;
      let settled = false;
      const cleanup = () => {
        settled = true;
        clearTimeout(timer);
        signal?.removeEventListener('abort', onAbort);
      };
      const fail = (err: unknown) => {
        if (settled) return;
        cleanup();
        detach(ws);
        closeQuietly(ws);
        reject(err);
      };
      const onAbort = () => fail(signal?.reason);
      const timer = setTimeout(() => {
        const late = new Error(`the server did not welcome the connection within ${dialTimeout / 1000} s`);
        fail(new CloseError({ status: statusAbnormal, cause: late }));
      }, dialTimeout);
      signal?.addEventListener('abort', onAbort, { once: true });
      ws.onopen = () => {
        try {
          ws.send(JSON.stringify({ type: 'auth', token: this.#token }));
        } catch (err) {
          fail(new CloseError({ status: statusAbnormal, cause: err }));
        }
      };
      ws.onerror = () => undefined;
      ws.onmessage = (event: { data: unknown }) => {
        if (settled) return;
        const text = frameText(event.data);
        const oversized = tooBig(text);
        if (oversized !== null) {
          fail(oversized);
          return;
        }
        const frame = parseFrame(text);
        if (frame.type === 'welcome') {
          cleanup();
          const sess = new Session(ws, frame.welcome, this.#cfg.now(), rejoining);
          this.#serve(sess);
          resolve(sess);
        } else if (frame.type === 'error' && frame.fatal) {
          fatal = frame;
        }
      };
      ws.onclose = (event: CloseEventLike) => fail(causeOf(event, fatal));
    });
  }

  #serve(sess: Session): void {
    sess.ws.onmessage = (event: { data: unknown }) => {
      if (sess.over) return;
      sess.received++;
      const text = frameText(event.data);
      const oversized = tooBig(text);
      if (oversized !== null) {
        sess.abandon(oversized.reason, { cause: oversized, end: oversized });
        return;
      }
      const err = this.#dispatch(sess, text);
      if (err !== null) sess.abandon(closeFellBehind, { cause: null, end: err });
    };
    sess.ws.onclose = (event: CloseEventLike) => {
      if (sess.over) return;
      const cause = causeOf(event, sess.fatal);
      if (this.#closing) sess.finish({ cause, end: new StreamClosedError() });
      else if (!reconnectsOn(cause.status)) sess.finish({ cause, end: cause });
      else sess.finish({ cause, end: null });
    };
    sess.ws.onerror = () => undefined;
    void this.#heartbeat(sess);
  }

  async #heartbeat(sess: Session): Promise<void> {
    const signal = sess.stop.signal;
    try {
      for (let wait = heartbeatInterval; ; wait = heartbeatInterval - heartbeatTimeout) {
        await this.#cfg.pulse(wait, signal);
        const beat = { id: this.#nextID('h'), t0: this.#cfg.now() };
        const mark = sess.received;
        sess.beat = beat;
        await sess.send({ type: 'ping', id: beat.id, t0_us: Math.round(beat.t0 * 1000) }, signal);
        await this.#cfg.pulse(heartbeatTimeout, signal);
        if (sess.received !== mark) continue;
        await abortable(readerTurn, signal);
        if (sess.received === mark) {
          this.#silence(sess);
          return;
        }
      }
    } catch {
      return;
    }
  }

  #silence(sess: Session): void {
    if (sess.over) return;
    const silent = new Error(`no message arrived in the ${heartbeatTimeout / 1000} s after a ping`);
    const cause = new CloseError({ status: statusAbnormal, cause: silent });
    sess.finish({ cause, end: this.#closing ? new StreamClosedError() : null });
  }

  async #run(first: Session): Promise<void> {
    let sess = first;
    try {
      for (;;) {
        const { cause, end } = await sess.ended;
        this.#endSession(sess);
        if (end !== null) {
          this.#finish(end);
          return;
        }
        if (sess.rejoin === null) this.#disconnected(cause as CloseError);
        sess = await this.#reconnect(cause as CloseError, sess);
      }
    } catch (err) {
      this.#finish(err);
    }
  }

  #finish(err: unknown): void {
    this.#done = true;
    this.#err = this.#closing ? new StreamClosedError() : err;
    this.#abort.abort(new StreamClosedError());
    this.#wakeReady();
    for (const w of this.#waiters.splice(0)) {
      if (this.#closing) w.resolve({ done: true, value: undefined });
      else w.reject(this.#err);
    }
    this.#markFinished();
  }

  #endSession(sess: Session): void {
    sess.finish({ cause: null, end: null });
    sess.release();
    if (this.#ready === sess) this.#ready = null;
    if (this.#live === sess) this.#live = null;
    for (const [id, call] of [...this.#calls]) {
      if (call.sess === sess) {
        this.#calls.delete(id);
        call.reject(errSessionEnded);
      }
    }
  }

  #dispatch(sess: Session, text: string): Error | null {
    const f = parseFrame(text);
    switch (f.type) {
      case 'event':
      case 'gap':
      case 'usage':
      case 'unknown':
        return this.#deliver(sess, f);
      case 'joined':
        return this.#onJoined(sess, f);
      case 'left':
        this.#release(f.rooms);
        this.#resolve(f.id, f);
        return null;
      case 'pong':
        if (sess.beat !== null && f.id === sess.beat.id) this.#measure(sess, sess.beat.t0, f);
        else this.#resolve(f.id, f);
        return null;
      case 'error':
        return this.#onError(sess, f, text);
      case 'welcome':
        return null;
    }
  }

  #onJoined(sess: Session, f: JoinedFrame): Error | null {
    this.#keep(f.rooms);
    this.#release(f.refused.map((r) => r.room));
    if (f.id === undefined) return null;
    if (sess.rejoin === null || !sess.rejoin.has(f.id)) {
      this.#resolve(f.id, f);
      return null;
    }
    for (const j of f.rooms) sess.results.set(j.room, joinedResult(j));
    for (const r of f.refused) sess.results.set(r.room, refusedResult(r.room, r.code, r.message));
    sess.rejoin.delete(f.id);
    return sess.rejoin.size === 0 ? this.#completeRejoin(sess) : null;
  }

  #onError(sess: Session, f: ErrorFrame, raw: string): Error | null {
    if (f.fatal) {
      sess.fatal = f;
      return null;
    }
    if (f.id !== undefined && f.id !== null) {
      const rooms = sess.rejoin?.get(f.id);
      if (rooms === undefined || sess.rejoin === null) {
        this.#resolve(f.id, f);
        return null;
      }
      for (const room of rooms) sess.results.set(room, refusedResult(room, f.code, f.message));
      this.#release(rooms);
      sess.rejoin.delete(f.id);
      return sess.rejoin.size === 0 ? this.#completeRejoin(sess) : null;
    }
    if (f.room !== undefined && f.room !== null) {
      this.#release([f.room]);
      return this.#deliver(sess, { type: 'room_dropped', room: f.room, code: f.code, message: f.message });
    }
    return this.#deliver(sess, { type: 'unknown', frameType: 'error', raw });
  }

  async #reconnect(endCause: CloseError, prev: Session): Promise<Session> {
    let busy = waitsLonger(endCause.status);
    const slotHeldUntil = this.#slotHeldUntil(endCause, prev);
    let cause = endCause;
    let attempts = 0;
    if (prev.rejoin !== null) {
      cause = prev.cause ?? endCause;
      attempts = prev.attempts;
    } else if (this.#cfg.now() - prev.opened >= maxBackoff) {
      this.#attempt = 0;
    }
    for (;;) {
      try {
        await this.#cfg.sleep(backoff(this.#attempt, busy, this.#cfg.jitter), this.#abort.signal);
      } catch {
        throw new StreamClosedError();
      }
      if (this.#closing) throw new StreamClosedError();
      this.#attempt++;
      attempts++;
      let sess: Session;
      try {
        sess = await this.#connect(prev.welcome.connection_id, true, this.#abort.signal);
      } catch (err) {
        if (this.#closing) throw new StreamClosedError();
        const [retry, slow] = retryable(err, this.#cfg.now() < slotHeldUntil);
        if (!retry) throw err;
        busy = slow;
        continue;
      }
      sess.cause = cause;
      sess.attempts = attempts;
      this.#live = sess;
      if (this.#closing) {
        this.#endSession(sess);
        throw new StreamClosedError();
      }
      const err = this.#rejoin(sess);
      if (err !== null) {
        sess.abandon(closeFellBehind, { cause: null, end: err });
        this.#endSession(sess);
        throw err;
      }
      return sess;
    }
  }

  #slotHeldUntil(cause: CloseError, dropped: Session): number {
    if (cause.status !== statusAbnormal) return -Infinity;
    return this.#cfg.now() + dropped.welcome.limits.ping_interval_ms + serverPingTimeout;
  }

  #rejoin(sess: Session): Error | null {
    const order = [...this.#held.keys()];
    sess.rejoin = new Map();
    sess.results = new Map();
    sess.order = order;
    const joins: Array<{ type: 'join'; id: string; rooms: string[] }> = [];
    for (let start = 0; start < order.length; ) {
      const { chunk, next } = nextChunk(sess.welcome.limits, order, start);
      if (chunk.length > 0) {
        const id = this.#nextID('r');
        sess.rejoin.set(id, chunk);
        joins.push({ type: 'join', id, rooms: chunk });
      }
      start = next;
    }
    if (joins.length === 0) return this.#completeRejoin(sess);
    void (async () => {
      for (const join of joins) {
        try {
          await sess.send(join, sess.stop.signal);
        } catch {
          return;
        }
      }
    })();
    return null;
  }

  #completeRejoin(sess: Session): Error | null {
    const rooms = sess.order.filter((name) => sess.results.has(name)).map((name) => sess.results.get(name) as RoomResult);
    const held = sess.hold;
    sess.rejoin = null;
    sess.hold = [];
    const err = this.#deliver(sess, {
      type: 'reconnected',
      cause: sess.cause as CloseError,
      attempts: sess.attempts,
      welcome: structuredClone(sess.welcome),
      rooms,
    });
    if (err !== null) return err;
    for (const m of held) {
      const heldErr = this.#deliver(sess, m);
      if (heldErr !== null) return heldErr;
    }
    this.#markReady(sess);
    return null;
  }

  #markReady(sess: Session): void {
    this.#ready = sess;
    this.#welcome = sess.welcome;
    this.#clock = new ClockEstimator();
    this.#wakeReady();
    if (this.#cfg.timing) void this.#measureClock(sess);
  }

  async #measureClock(sess: Session): Promise<void> {
    for (let i = 0; i < timingBurst; i++) {
      if (i > 0) {
        try {
          await abortable(timingBurstGap, sess.stop.signal);
        } catch {
          return;
        }
      }
      await this.#sampleClock(sess);
    }
  }

  async #sampleClock(sess: Session): Promise<void> {
    const bounded = new AbortController();
    const stop = () => bounded.abort();
    const timer = setTimeout(stop, clockPingTimeout);
    this.#abort.signal.addEventListener('abort', stop, { once: true });
    const id = this.#nextID('p');
    const t0 = this.#cfg.now();
    const t0Us = Math.round(t0 * 1000);
    let reply: Frame;
    try {
      reply = await this.#roundTrip(sess, id, { type: 'ping', id, t0_us: t0Us }, bounded.signal);
    } catch {
      return;
    } finally {
      clearTimeout(timer);
      this.#abort.signal.removeEventListener('abort', stop);
    }
    if (reply.type === 'pong') this.#measure(sess, t0, reply);
  }

  #measure(sess: Session, t0: number, pong: PongFrame): void {
    const t3 = this.#cfg.now();
    if (!this.#cfg.timing || pong.t0_us !== Math.round(t0 * 1000)) return;
    if (this.#ready === sess) this.#clock.add(offsetSample(t0, t3, pong.recv_us, pong.send_us));
  }
}

export async function dialWith(apiToken: string, options: StreamOptions, internals: StreamInternals): Promise<Stream> {
  const WebSocketImpl = options.WebSocket ?? (globalThis as { WebSocket?: WebSocketConstructor }).WebSocket;
  if (WebSocketImpl === undefined) {
    throw new PulsightError('pulsight stream: this runtime has no global WebSocket; pass options.WebSocket');
  }
  const cfg: Config = {
    ...internals,
    url: streamURL(options.url ?? DEFAULT_STREAM_URL, options.timing ?? false),
    timing: options.timing ?? false,
    buffer: options.buffer !== undefined && options.buffer > 0 ? Math.floor(options.buffer) : defaultBuffer,
    WebSocket: WebSocketImpl,
  };
  return openStream(apiToken, cfg, options.signal);
}

/**
 * Opens a stream with an api token that carries the `stream:read` scope, sent in the first
 * message, never in the URL. Opening is one attempt: a refusal, or a connection that ends before
 * the server's `welcome`, rejects with its error; only an open stream reconnects.
 */
export function dial(apiToken: string, options: StreamOptions = {}): Promise<Stream> {
  return dialWith(apiToken, options, defaultInternals());
}
