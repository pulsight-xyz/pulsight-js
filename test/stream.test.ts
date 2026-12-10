import { describe, expect, it } from 'vitest';
import { CreditExhaustedError, MissingScopeError, RateLimitedError } from '../src/errors.ts';
import { BufferOverflowError, CloseError, DisconnectedError, PayloadDecodeError, RequestError, StreamClosedError } from '../src/stream/errors.ts';
import { parseFrame, type Message } from '../src/stream/frames.ts';
import type { Trade } from '../src/stream/payloads.ts';
import { backoff, dialWith } from '../src/stream/stream.ts';
import { testTimeout, within, type ClientMsg, type FakeConn, type FakeServer } from './fake-server.ts';
import { goldenNamed } from './golden.ts';
import {
  dialTest,
  dialWelcomed,
  ended,
  FakeClock,
  joinAll,
  joinedReply,
  next,
  nextAs,
  Pacer,
  reconnected,
  Recorder,
  startServer,
  testToken,
  welcomeFrame,
} from './harness.ts';

const heartbeatInterval = 15_000;
const heartbeatTimeout = 10_000;

async function heartbeatPing(pacer: Pacer, c: FakeConn): Promise<ClientMsg> {
  await pacer.next(heartbeatInterval);
  pacer.fire();
  const ping = await c.expect('ping');
  expect(ping.id).toBeTruthy();
  expect(ping.t0_us).toBeGreaterThan(0);
  await pacer.next(heartbeatTimeout);
  return ping;
}

function pongTo(ping: ClientMsg, skew: number, t0 = ping.t0_us as number): string {
  const recv = (Date.now() + skew) * 1000;
  return `{"type":"pong","id":${JSON.stringify(ping.id)},"t0_us":${t0},"recv_us":${recv},"send_us":${recv + 50},"slot":1}`;
}

async function stillUp(pacer: Pacer, fs: FakeServer): Promise<void> {
  await pacer.next(heartbeatInterval - heartbeatTimeout);
  expect(fs.attempts).toBe(1);
}

function closeError(err: unknown): CloseError {
  if (!(err instanceof CloseError)) throw new Error(`got ${String(err)}, want a CloseError`);
  return err;
}

it('dial authenticates with the token and exposes the welcome', async () => {
  const fs = await startServer();
  const { s, c } = await dialWelcomed(fs, welcomeFrame((w) => (w.timing = true)), { timing: true });
  expect(c.auth).toEqual({ type: 'auth', token: testToken });
  expect([...c.query]).toEqual([['timing', '1']]);
  expect(c.headers.authorization).toBeUndefined();
  const w = s.welcome();
  expect(w.connection_id).not.toBe('');
  expect([w.limits.max_rooms, w.metering.mode, w.timing]).toEqual([20, 'shadow', true]);

  const plain = await startServer();
  const { c: pc } = await dialTest(plain);
  expect(pc.query.has('timing')).toBe(false);
});

it('dial makes one attempt and returns the server refusal', async () => {
  const busy = await startServer(() => 503);
  const err = closeError(await dialWith(testToken, { url: busy.url }, new Recorder().internals()).catch((e: unknown) => e));
  expect(err.status).toBe(1006);
  expect(busy.attempts).toBe(1);

  const refusing = await startServer();
  const pending = dialWith(testToken, { url: refusing.url }, new Recorder().internals()).catch((e: unknown) => e);
  (await refusing.accept()).closeAsGolden('error.fatal.UNAUTHENTICATED');
  const refused = closeError(await pending);
  expect([refused.status, refused.code]).toEqual([4002, 'UNAUTHENTICATED']);
  expect(refusing.attempts).toBe(1);
});

it('the token reaches neither the URL nor an error', async () => {
  const fs = await startServer();
  const pending = dialWith(testToken, { url: fs.url, timing: true }, new Recorder().internals()).catch((e: unknown) => e);
  const c = await fs.accept();
  c.closeAsGolden('error.fatal.MISSING_SCOPE');
  const err = closeError(await pending);
  expect(`${c.path}?${c.query}`).not.toContain(testToken);
  expect(`${err.message} ${String(err.cause)} ${err.stack}`).not.toContain(testToken);
});

it('an injected WebSocket constructor carries the stream', async () => {
  const fs = await startServer();
  const urls: string[] = [];
  const Recording = class extends WebSocket {
    constructor(url: string) {
      super(url);
      urls.push(url);
    }
  };
  const { s } = await dialWelcomed(fs, welcomeFrame(), { WebSocket: Recording });
  expect(urls).toEqual([fs.url]);
  expect(s.welcome().connection_id).not.toBe('');
});

it('join returns each room its own outcome', async () => {
  const fs = await startServer();
  const { s, c } = await dialTest(fs);
  const done = s.join(['trades.mint.A', 'price.mint.A', 'legs.mint.A', 'trades.mint.A']);
  const m = await c.expect('join');
  expect(m.rooms).toEqual(['trades.mint.A', 'price.mint.A', 'legs.mint.A']);
  c.send(
    `{"type":"joined","id":${JSON.stringify(m.id)},"rooms":[` +
      `{"room":"trades.mint.A","class":"bulk","kind":"trade","from":{"slot":7,"tx_index":2}},` +
      `{"room":"legs.mint.A","class":"bulk","from":null}],` +
      `"refused":[{"room":"price.mint.A","code":"ROOM_LIMIT","message":"this stream already holds the 1 rooms its plan allows"}]}`,
  );
  const [trades, price, legs] = await within(done, testTimeout, 'the join');
  expect(trades).toEqual({ room: 'trades.mint.A', joined: true, class: 'bulk', kind: 'trade', from: { slot: 7, tx_index: 2 }, refusal: null });
  expect([price?.joined, price?.refusal?.code, price?.room]).toEqual([false, 'ROOM_LIMIT', 'price.mint.A']);
  expect([legs?.joined, legs?.kind]).toEqual([true, null]);
  expect(s.rooms().map((r) => r.name)).toEqual(['trades.mint.A', 'legs.mint.A']);
});

it('join splits rooms by the welcome limits', async () => {
  const fs = await startServer();
  const { s, c } = await dialWelcomed(
    fs,
    welcomeFrame((w) => {
      w.limits.max_rooms_per_message = 2;
      w.limits.max_client_message_bytes = 120;
    }),
  );
  const long = `trades.mint.${'x'.repeat(100)}`;
  const done = s.join(['r1', 'r2', long, 'r3', 'r4', 'r5']);
  for (const want of [['r1', 'r2'], ['r3', 'r4'], ['r5']]) {
    const m = await c.expect('join');
    expect(m.rooms).toEqual(want);
    c.send(joinedReply(m.id, m.rooms ?? []));
  }
  const rooms = await within(done, testTimeout, 'the join');
  expect(rooms.map((r) => r.room)).toEqual(['r1', 'r2', long, 'r3', 'r4', 'r5']);
  expect([rooms[2]?.joined, rooms[2]?.refusal?.code]).toEqual([false, 'INVALID_ROOM']);
});

it('join refused as a whole is a request error', async () => {
  const fs = await startServer();
  const { s, c } = await dialTest(fs);
  const done = s.join(['trades.mint.A']).catch((e: unknown) => e);
  const m = await c.expect('join');
  c.send(goldenNamed('error.BAD_REQUEST').replace('"j7"', JSON.stringify(m.id)));
  const err = await done;
  expect(err).toBeInstanceOf(RequestError);
  expect((err as RequestError).code).toBe('BAD_REQUEST');
});

it('events arrive typed with their room', async () => {
  const fs = await startServer();
  const { it: messages, c } = await dialTest(fs);
  c.sendGolden('event.trade');
  const ev = await nextAs(messages, 'event');
  if (ev.kind !== 'trade' || ev.data === null) throw new Error(`event ${ev.kind} did not decode: ${String(ev.decodeError)}`);
  const trade: Trade = ev.data;
  expect(ev.room.startsWith('trades.mint.')).toBe(true);
  expect(trade.qty).toBe(35_000_000_000n);
  expect(trade.counter_amount).toBe(1_000_000_000n);
  expect(trade.value.sol).toBe(1_000_000_000n);
  expect(typeof trade.mint_id).toBe('bigint');
  expect(typeof trade.slot).toBe('number');
});

it('a kind, a field or a message the SDK does not know arrives raw', async () => {
  const fs = await startServer();
  const { it: messages, c } = await dialTest(fs);
  c.send('{"type":"event","room":"whales.orca","kind":"whale_alert","data":{"size": 18446744073709551615, "ratio":1.50}}');
  c.send(goldenNamed('event.trade').replace('"data":{', '"data":{"novel":{"x":1},'));
  c.send('{"type":"news","text":"maintenance at noon"}');
  c.send('{"type":"event","room":"trades.mint.A","kind":"trade","data":{"slot":"soon"}}');
  c.send(goldenNamed('event.trade').replace('"sol_usd":200.0', '"sol_usd":1e400'));
  c.sendGolden('gap');

  const unknownKind = await nextAs(messages, 'event');
  expect([unknownKind.kind, unknownKind.data, unknownKind.decodeError, unknownKind.raw]).toEqual(['whale_alert', null, null, '{"size": 18446744073709551615, "ratio":1.50}']);
  const novel = await nextAs(messages, 'event');
  expect(novel.kind).toBe('trade');
  expect(novel.data).not.toBeNull();
  expect(novel.raw).toContain('"novel":{"x":1}');
  const news = await nextAs(messages, 'unknown');
  expect([news.frameType, news.raw]).toEqual(['news', '{"type":"news","text":"maintenance at noon"}']);
  const mistyped = await nextAs(messages, 'event');
  expect([mistyped.data, mistyped.raw]).toEqual([null, '{"slot":"soon"}']);
  expect(mistyped.decodeError).toBeInstanceOf(Error);
  const overflowing = await nextAs(messages, 'event');
  expect(overflowing.data).toBeNull();
  expect(String(overflowing.decodeError)).toContain('sol_usd');
  await nextAs(messages, 'gap');
});

it('an integer past 2^53 on a number field is a decode error naming its path, while a float field takes any double', async () => {
  const fs = await startServer();
  const { it: messages, c } = await dialTest(fs);
  const trade = goldenNamed('event.trade');
  const golden = parseFrame(trade);
  if (golden.type !== 'event') throw new Error('the golden trade is not an event');
  c.send(trade.replace('"slot":380000000', '"slot":9007199254740993'));
  c.send(trade.replace('"sol_usd":200.0', '"sol_usd":9007199254740993'));
  c.send(trade.replace('"sol_usd":200.0', '"sol_usd":1.5e300'));

  const refused = await nextAs(messages, 'event');
  expect(refused.data).toBeNull();
  expect(refused.decodeError).toBeInstanceOf(PayloadDecodeError);
  expect(refused.decodeError?.message).toBe('pulsight stream: trade.slot 9007199254740993 is past the integers a number holds whole');
  expect(refused.raw).toBe(golden.raw.replace('"slot":380000000', '"slot":9007199254740993'));
  const wide = await nextAs(messages, 'event');
  expect([wide.decodeError, (wide.data as Trade | null)?.sol_usd]).toEqual([null, 9007199254740992]);
  const huge = await nextAs(messages, 'event');
  expect([huge.decodeError, (huge.data as Trade | null)?.sol_usd]).toEqual([null, 1.5e300]);
});

it('a gap is delivered and never filled', async () => {
  const fs = await startServer();
  const { it: messages, c } = await dialTest(fs);
  c.sendGolden('gap');
  c.sendGolden('usage.enforce');
  const gap = await nextAs(messages, 'gap');
  expect([gap.source, gap.rooms.length, gap.last, gap.next]).toEqual([
    'trades',
    1,
    { slot: 380000502, tx_index: 42 },
    { slot: 380000504, tx_index: 42 },
  ]);
  const usage = await nextAs(messages, 'usage');
  expect([usage.mode, usage.month_bytes]).toEqual(['enforce', 1609]);
});

it('a dropped room is reported and no longer held', async () => {
  const fs = await startServer();
  const d = await dialTest(fs);
  const room = 'stats.mint.9BB6NFEcjBCtnNLFko2FqVQBq8HHM13kCyYcdQbgpump';
  await joinAll(d, room, 'arbs');
  d.c.sendGolden('error.ROOM_UNAVAILABLE');
  const dropped = await nextAs(d.it, 'room_dropped');
  expect([dropped.room, dropped.code]).toEqual([room, 'ROOM_UNAVAILABLE']);
  expect(d.s.rooms().map((r) => r.name)).toEqual(['arbs']);
});

it('a reconnect rejoins the rooms and reports its cause and outcome', async () => {
  const fs = await startServer();
  const d = await dialTest(fs);
  await joinAll(d, 'trades.mint.A', 'price.mint.A');
  d.c.closeAsGolden('error.fatal.SLOW_CONSUMER');

  const c2 = await fs.accept();
  expect(c2.auth?.token).toBe(testToken);
  c2.send(welcomeFrame());
  const m = await c2.expect('join');
  expect(m.rooms).toEqual(['trades.mint.A', 'price.mint.A']);
  c2.sendGolden('usage');
  c2.send(joinedReply(m.id, ['trades.mint.A'], { 'price.mint.A': 'CAPACITY' }));

  const r = await reconnected(d.it);
  expect([r.cause.status, r.cause.code, r.cause.reason]).toEqual([4008, 'SLOW_CONSUMER', 'SLOW_CONSUMER']);
  expect(r.attempts).toBe(1);
  expect(r.welcome.connection_id).not.toBe('');
  expect(r.rooms.map((x) => [x.room, x.joined, x.refusal?.code ?? null])).toEqual([
    ['trades.mint.A', true, null],
    ['price.mint.A', false, 'CAPACITY'],
  ]);
  await nextAs(d.it, 'usage');
  expect(d.s.rooms().map((x) => x.name)).toEqual(['trades.mint.A']);
  expect(d.rec.sleeps).toEqual([500]);
});

it('a rejoin keeps reading while it paces its joins', async () => {
  const fs = await startServer();
  const d = await dialTest(fs);
  const rooms = ['r1', 'r2', 'r3', 'r4', 'r5'];
  await joinAll(d, ...rooms);
  d.c.closeAsGolden('close.restarting');

  const c2 = await fs.accept();
  c2.send(
    welcomeFrame((w) => {
      w.limits.max_rooms_per_message = 1;
      w.limits.client_messages_per_second = 2;
    }),
  );
  const first = await c2.expect('join');
  await within(c2.ping(), 300, 'the client to answer a ping while it paces its rejoin');
  c2.send(joinedReply(first.id, [], { [first.rooms?.[0] ?? '']: 'CAPACITY' }));
  const seen = Date.now();
  while (d.s.rooms().some((r) => r.name === first.rooms?.[0])) {
    if (Date.now() - seen > 300) throw new Error('the client stopped reading while it paced its rejoin');
    await new Promise((resolve) => setTimeout(resolve, 5));
  }
  expect(c2.received.filter((t) => t.includes('"join"')).length).toBeLessThan(rooms.length);
  for (let i = 1; i < rooms.length; i++) {
    const m = await c2.expect('join');
    c2.send(joinedReply(m.id, m.rooms ?? []));
  }
  const r = await reconnected(d.it);
  expect(r.rooms.map((x) => [x.room, x.joined])).toEqual(rooms.map((room, i) => [room, i > 0]));
});

it('an abnormal drop reconnects', async () => {
  const fs = await startServer();
  const d = await dialTest(fs);
  d.c.drop();
  (await fs.accept()).send(welcomeFrame());
  const r = await reconnected(d.it);
  expect([r.cause.status, r.rooms.length]).toEqual([1006, 0]);
});

it('a drop is reported as it happens, before the reconnect', async () => {
  const fs = await startServer();
  const d = await dialTest(fs);
  await joinAll(d, 'trades.mint.A');
  d.c.sendGolden('event.trade');
  d.c.sendGolden('gap');
  d.c.closeAsGolden('close.restarting');
  const c2 = await fs.accept();
  await nextAs(d.it, 'event');
  await nextAs(d.it, 'gap');
  const drop = await nextAs(d.it, 'disconnected');
  expect([drop.cause.status, drop.cause.reason]).toEqual([1001, 'the server is restarting']);
  const pending = d.it.next();
  const silence = new Promise((resolve) => setTimeout(() => resolve('nothing'), 50));
  expect(await Promise.race([pending.then(() => 'a message'), silence])).toBe('nothing');
  c2.send(welcomeFrame());
  const m = await c2.expect('join');
  c2.sendGolden('event.trade');
  c2.send(joinedReply(m.id, m.rooms ?? []));
  const after = await within(pending, testTimeout, 'the reconnect');
  if (after.done === true || after.value.type !== 'reconnected') throw new Error('the drop was not followed by its reconnect');
  const r = after.value;
  expect(r.cause).toBe(drop.cause);
  expect([r.attempts, r.rooms.map((x) => [x.room, x.joined])]).toEqual([1, [['trades.mint.A', true]]]);
  await nextAs(d.it, 'event');
});

it('an outage is one disconnected however many attempts it takes', async () => {
  const fs = await startServer((attempt) => (attempt === 2 ? 503 : 0));
  const d = await dialTest(fs);
  await joinAll(d, 'trades.mint.A');
  d.c.closeAsGolden('close.restarting');
  const opened = await fs.accept();
  opened.send(welcomeFrame());
  await opened.expect('join');
  opened.drop();
  const last = await fs.accept();
  last.send(welcomeFrame());
  const m = await last.expect('join');
  last.send(joinedReply(m.id, m.rooms ?? []));
  last.sendGolden('event.trade');
  const drop = await nextAs(d.it, 'disconnected');
  const r = await nextAs(d.it, 'reconnected');
  expect([drop.cause.status, r.cause === drop.cause, r.attempts]).toEqual([1001, true, 3]);
  await nextAs(d.it, 'event');
});

it('a disconnected is delivered with the buffer full and never counts', async () => {
  const probe = (n: number) => `{"type":"event","room":"r","kind":"probe","data":{"n":${n}}}`;
  const fs = await startServer();
  const d = await dialTest(fs, { buffer: 2 });
  d.c.send(probe(0));
  d.c.send(probe(1));
  d.c.closeAsGolden('close.restarting');
  const c2 = await fs.accept();
  expect((await nextAs(d.it, 'event')).raw).toBe('{"n":0}');
  c2.send(welcomeFrame());
  await within(c2.ping(), testTimeout, 'the pong');
  expect((await nextAs(d.it, 'event')).raw).toBe('{"n":1}');
  await reconnected(d.it);
  c2.send(probe(2));
  expect((await nextAs(d.it, 'event')).raw).toBe('{"n":2}');
});

it('a leave lets go of its rooms at once, so a drop before the answer does not rejoin them', async () => {
  const fs = await startServer();
  const d = await dialTest(fs);
  await joinAll(d, 'trades.mint.A', 'trades.mint.B');
  const leaving = d.s.leave(['trades.mint.A']);
  expect((await d.c.expect('leave')).rooms).toEqual(['trades.mint.A']);
  expect(d.s.rooms().map((r) => r.name)).toEqual(['trades.mint.B']);
  d.c.drop();
  await within(leaving, testTimeout, 'the leave');
  const c2 = await fs.accept();
  c2.send(welcomeFrame());
  const m = await c2.expect('join');
  expect(m.rooms).toEqual(['trades.mint.B']);
  c2.send(joinedReply(m.id, m.rooms ?? []));
  expect((await reconnected(d.it)).rooms.map((r) => r.room)).toEqual(['trades.mint.B']);
  expect(d.s.rooms().map((r) => r.name)).toEqual(['trades.mint.B']);
});

it('every reconnect names the connection it follows', async () => {
  const firstID = '0190c3a2-7d1e-7c4b-9f2a-000000000001';
  const secondID = '0190c3a2-7d1e-7c4b-9f2a-000000000002';
  const fs = await startServer();
  const d = await dialWelcomed(fs, welcomeFrame((w) => (w.connection_id = firstID)), { timing: true });
  expect([d.c.query.has('replaces'), d.c.query.get('timing')]).toEqual([false, '1']);
  d.c.drop();
  const refused = await fs.accept();
  refused.closeAsGolden('error.fatal.STREAM_LIMIT');
  const accepted = await fs.accept();
  accepted.send(welcomeFrame((w) => (w.connection_id = secondID)));
  const r = await reconnected(d.it);
  expect([r.attempts, r.welcome.connection_id]).toEqual([2, secondID]);
  for (const attempt of [refused, accepted]) {
    expect([attempt.query.get('replaces'), attempt.query.get('timing')]).toEqual([firstID, '1']);
  }
  accepted.closeAsGolden('close.restarting');
  expect((await fs.accept()).query.get('replaces')).toBe(secondID);
});

it('an upgrade refused before the welcome is a drop, retried whatever its status', async () => {
  for (const status of [503, 400, 429]) {
    const fs = await startServer((attempt) => (attempt === 2 ? status : 0));
    const d = await dialTest(fs);
    d.c.drop();
    (await fs.accept()).send(welcomeFrame());
    const r = await reconnected(d.it);
    expect([status, r.cause.status, r.attempts]).toEqual([status, 1006, 2]);
    expect(d.rec.sleeps).toEqual([500, 1000]);
  }
});

describe('the SDK waits at least five seconds after a 1012 to 1014 close', () => {
  const closes: Record<number, (c: FakeConn) => void> = {
    1012: (c) => c.closeWith(1012, 'service restart'),
    1013: (c) => c.closeAsGolden('close.capacity'),
    1014: (c) => c.closeWith(1014, 'bad gateway'),
  };
  for (const [status, closeIt] of Object.entries(closes)) {
    it(status, async () => {
      const fs = await startServer();
      const d = await dialTest(fs);
      closeIt(d.c);
      (await fs.accept()).send(welcomeFrame());
      const r = await reconnected(d.it);
      expect([r.cause.status, r.attempts]).toEqual([Number(status), 1]);
      expect(d.rec.sleeps).toHaveLength(1);
      expect(d.rec.sleeps[0]).toBeGreaterThanOrEqual(5_000);
    });
  }
});

describe('a stream limit after a drop is retried while the dead connection may hold the slot', () => {
  const pingInterval = 25_000;
  const serverPingTimeout = 60_000;
  const dialDropped = async () => {
    const clock = new FakeClock(1_800_000_000_000);
    const fs = await startServer();
    const d = await dialWelcomed(fs, welcomeFrame((w) => (w.limits.ping_interval_ms = pingInterval)), {}, clock);
    d.c.drop();
    return { ...d, fs, clock };
  };

  it('until the slot is free', async () => {
    const { it: messages, rec, fs } = await dialDropped();
    (await fs.accept()).closeAsGolden('error.fatal.STREAM_LIMIT');
    (await fs.accept()).send(welcomeFrame());
    const r = await reconnected(messages);
    expect([r.cause.status, r.attempts]).toEqual([1006, 2]);
    expect(rec.sleeps).toHaveLength(2);
    expect(rec.sleeps[1]).toBeGreaterThanOrEqual(5_000);
  });

  it('until the dead connection must be gone', async () => {
    const { it: messages, rec, fs, clock } = await dialDropped();
    expect((await nextAs(messages, 'disconnected')).cause.status).toBe(1006);
    const deadline = clock.at + pingInterval + serverPingTimeout;
    const tried: number[] = [];
    const end = ended(messages);
    for (;;) {
      const c = await Promise.race([fs.accept(), end.then(() => null)]);
      if (c === null) break;
      tried.push(clock.at);
      c.closeAsGolden('error.fatal.STREAM_LIMIT');
    }
    const err = closeError(await end);
    expect([err.status, err.code]).toEqual([4004, 'STREAM_LIMIT']);
    expect(tried.length).toBeGreaterThanOrEqual(3);
    expect(tried.slice(0, -1).filter((at) => at >= deadline)).toEqual([]);
    expect(tried.at(-1)).toBeGreaterThanOrEqual(deadline);
    expect(rec.sleeps.slice(1).filter((ms) => ms < 5_000)).toEqual([]);
  });
});

it('a stream limit on dial or after a server close ends the stream', async () => {
  const refusing = await startServer();
  const pending = dialWith(testToken, { url: refusing.url }, new Recorder().internals()).catch((e: unknown) => e);
  (await refusing.accept()).closeAsGolden('error.fatal.STREAM_LIMIT');
  expect(closeError(await pending).status).toBe(4004);

  const fs = await startServer();
  const d = await dialTest(fs);
  d.c.closeAsGolden('close.restarting');
  (await fs.accept()).closeAsGolden('error.fatal.STREAM_LIMIT');
  expect((await nextAs(d.it, 'disconnected')).cause.status).toBe(1001);
  const err = closeError(await ended(d.it));
  expect([err.status, err.code]).toEqual([4004, 'STREAM_LIMIT']);
  expect([fs.attempts, d.rec.sleeps.length]).toEqual([2, 1]);
});

it('backoff doubles to its cap with jitter', () => {
  const low = () => 0;
  const high = (n: number) => n - 1;
  [1_000, 2_000, 4_000, 8_000, 16_000, 30_000, 30_000, 30_000].forEach((base, attempt) => {
    expect([backoff(attempt, false, low), backoff(attempt, false, high)]).toEqual([base / 2, base]);
    expect(backoff(attempt, true, low)).toBeGreaterThanOrEqual(5_000);
  });
});

describe('a fatal close ends the stream with its typed error', () => {
  const cases: Record<string, { status: number; code: string | null; rest?: (cause: unknown) => boolean }> = {
    'error.fatal.MISSING_SCOPE': { status: 4003, code: 'MISSING_SCOPE', rest: (c) => c instanceof MissingScopeError },
    'error.fatal.CREDIT_EXHAUSTED': { status: 4005, code: 'CREDIT_EXHAUSTED', rest: (c) => c instanceof CreditExhaustedError },
    'error.fatal.RATE_LIMITED': { status: 4010, code: 'RATE_LIMITED', rest: (c) => c instanceof RateLimitedError },
    'error.fatal.STREAM_LIMIT': { status: 4004, code: 'STREAM_LIMIT' },
    'error.fatal.PROTOCOL_ERROR': { status: 4009, code: 'PROTOCOL_ERROR' },
    'error.fatal.EGRESS_LIMIT': { status: 4012, code: 'EGRESS_LIMIT' },
    'error.fatal.REPLACED': { status: 4013, code: 'REPLACED' },
    'error.fatal.MONTHLY_CAP': { status: 4006, code: 'MONTHLY_CAP' },
    'close.message_too_big': { status: 1009, code: null },
  };
  for (const [name, want] of Object.entries(cases)) {
    it(name, async () => {
      const fs = await startServer();
      const d = await dialTest(fs);
      d.c.sendGolden('event.trade');
      d.c.closeAsGolden(name);
      expect((await next(d.it)).type).toBe('event');
      const err = closeError(await ended(d.it));
      expect([err.status, err.code]).toEqual([want.status, want.code]);
      if (want.rest !== undefined) expect(want.rest(err.cause)).toBe(true);
      await expect(d.s.join(['arbs'])).rejects.toBe(err);
      expect([fs.attempts, d.rec.sleeps.length]).toEqual([1, 0]);
    });
  }
  for (const [name, want] of Object.entries(cases)) {
    if (want.code === null) continue;
    it(`${name}, its close lost`, async () => {
      const fs = await startServer();
      const d = await dialTest(fs);
      d.c.sendGolden('event.trade');
      d.c.sendGolden(name);
      await within(d.c.ping(), testTimeout, 'the pong');
      d.c.drop();
      expect((await next(d.it)).type).toBe('event');
      const err = closeError(await ended(d.it));
      expect([err.status, err.code]).toEqual([want.status, want.code]);
      if (want.rest !== undefined) expect(want.rest(err.cause)).toBe(true);
      expect([fs.attempts, d.rec.sleeps.length]).toEqual([1, 0]);
    });
  }
});

const readLimit = 16 << 20;

function eventOfSize(n: number): string {
  const head = '{"type":"event","room":"r","kind":"probe","data":"';
  const tail = '"}';
  return head + 'a'.repeat(n - head.length - tail.length) + tail;
}

it('a message past the read bound ends the stream', async () => {
  const fs = await startServer();
  const d = await dialTest(fs);
  d.c.send(eventOfSize(readLimit));
  expect((await nextAs(d.it, 'event')).kind).toBe('probe');
  d.c.send(eventOfSize(readLimit + 1));
  const err = closeError(await ended(d.it));
  expect([err.status, err.reason]).toEqual([
    1009,
    `a message of ${readLimit + 1} UTF-16 code units exceeded the SDK's read bound of ${readLimit}`,
  ]);
  expect([fs.attempts, d.rec.sleeps]).toEqual([1, []]);

  const early = await startServer();
  const pending = dialWith(testToken, { url: early.url }, new Recorder().internals()).catch((e: unknown) => e);
  (await early.accept()).send(eventOfSize(readLimit + 1));
  const refused = closeError(await pending);
  expect([refused.status, early.attempts]).toEqual([1009, 1]);
});

it('falling behind ends the stream without dropping a message', async () => {
  const fs = await startServer();
  const d = await dialTest(fs, { buffer: 4 });
  for (let i = 0; i < 5; i++) d.c.send(`{"type":"event","room":"r","kind":"probe","data":{"n":${i}}}`);
  expect(await d.c.closeStatus()).toBe(1000);
  for (let i = 0; i < 4; i++) {
    const ev = await nextAs(d.it, 'event');
    expect(ev.raw).toBe(`{"n":${i}}`);
  }
  const err = await ended(d.it);
  expect(err).toBeInstanceOf(BufferOverflowError);
  expect((err as BufferOverflowError).capacity).toBe(4);
});

it('falling behind while a rejoin holds the messages keeps room for them and the reconnect', async () => {
  const fs = await startServer();
  const d = await dialTest(fs, { buffer: 4 });
  await joinAll(d, 'r1');
  d.c.send('{"type":"event","room":"r","kind":"probe","data":{"n":0}}');
  d.c.closeAsGolden('close.restarting');
  const c2 = await fs.accept();
  c2.send(welcomeFrame());
  const m = await c2.expect('join');
  for (let i = 1; i <= 3; i++) c2.send(`{"type":"event","room":"r","kind":"probe","data":{"n":${i}}}`);
  expect(await c2.closeStatus()).toBe(1000);
  expect(m.rooms).toEqual(['r1']);
  expect((await nextAs(d.it, 'event')).raw).toBe('{"n":0}');
  await nextAs(d.it, 'disconnected');
  const err = await ended(d.it);
  expect(err).toBeInstanceOf(BufferOverflowError);
});

it('clock offset comes from the SDK own pings', async () => {
  const skew = 2_000;
  const fs = await startServer();
  const { s, c } = await dialWelcomed(fs, welcomeFrame((w) => (w.timing = true)), { timing: true });
  expect(s.clockOffset()).toBeNull();
  const pong = (id: string | undefined, t0: number) => {
    const recv = (Date.now() + skew) * 1000;
    return `{"type":"pong","id":${JSON.stringify(id)},"t0_us":${t0},"recv_us":${recv},"send_us":${recv + 50},"slot":1}`;
  };
  const first = await c.expect('ping');
  expect(first.id).toBeTruthy();
  expect(first.t0_us).toBeGreaterThan(0);
  c.send(pong(first.id, (first.t0_us as number) + 1));
  const second = await c.expect('ping');
  expect(s.clockOffset()).toBeNull();
  c.send(pong(second.id, second.t0_us as number));
  const deadline = Date.now() + testTimeout;
  for (;;) {
    const off = s.clockOffset();
    if (off !== null) {
      expect(Math.abs(off.offsetMs - skew)).toBeLessThanOrEqual(off.uncertaintyMs + 1);
      return;
    }
    if (Date.now() > deadline) throw new Error('no offset was measured');
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
});

it('a silent connection is a drop once the heartbeat times out', async () => {
  const fs = await startServer();
  const pacer = new Pacer();
  const d = await dialWelcomed(fs, welcomeFrame(), {}, null, pacer);
  const first = d.s.welcome().connection_id;
  await heartbeatPing(pacer, d.c);
  pacer.fire();
  const drop = await nextAs(d.it, 'disconnected');
  expect(drop.cause.status).toBe(1006);
  expect(drop.cause.message).toBe('pulsight stream: connection lost: no message arrived in the 10 s after a ping');
  const refused = await fs.accept();
  refused.closeAsGolden('error.fatal.STREAM_LIMIT');
  const accepted = await fs.accept();
  for (const attempt of [refused, accepted]) expect(attempt.query.get('replaces')).toBe(first);
  accepted.send(welcomeFrame());
  const r = await nextAs(d.it, 'reconnected');
  expect([r.cause, r.attempts]).toEqual([drop.cause, 2]);
});

it('events keep a connection up while its pong is withheld', async () => {
  const fs = await startServer();
  const pacer = new Pacer();
  const d = await dialWelcomed(fs, welcomeFrame(), {}, null, pacer);
  await heartbeatPing(pacer, d.c);
  d.c.send('{"type":"event","room":"r","kind":"probe","data":{"n":1}}');
  expect((await nextAs(d.it, 'event')).raw).toBe('{"n":1}');
  pacer.fire();
  await stillUp(pacer, fs);
  pacer.fire();
  await d.c.expect('ping');
});

it('a pong in time keeps the connection up', async () => {
  const fs = await startServer();
  const pacer = new Pacer();
  const d = await dialWelcomed(fs, welcomeFrame(), {}, null, pacer);
  const ping = await heartbeatPing(pacer, d.c);
  d.c.send(pongTo(ping, 0));
  await within(d.c.ping(), testTimeout, 'the pong');
  pacer.fire();
  await stillUp(pacer, fs);
});

it('a late verdict gives the messages still arriving their turn', async () => {
  const fs = await startServer();
  const pacer = new Pacer();
  const d = await dialWelcomed(fs, welcomeFrame(), {}, null, pacer);
  await heartbeatPing(pacer, d.c);
  d.c.send('{"type":"event","room":"r","kind":"probe","data":{"n":1}}');
  pacer.fire();
  await stillUp(pacer, fs);
  expect((await nextAs(d.it, 'event')).raw).toBe('{"n":1}');
});

describe("the heartbeat's pongs feed the clock offset only with timing", () => {
  const skew = 2_000;

  it('without timing', async () => {
    const fs = await startServer();
    const pacer = new Pacer();
    const d = await dialWelcomed(fs, welcomeFrame(), {}, null, pacer);
    const ping = await heartbeatPing(pacer, d.c);
    d.c.send(pongTo(ping, skew));
    await within(d.c.ping(), testTimeout, 'the pong');
    pacer.fire();
    await stillUp(pacer, fs);
    expect(d.s.clockOffset()).toBeNull();
  });

  it('with timing', async () => {
    const fs = await startServer();
    const pacer = new Pacer();
    const d = await dialWelcomed(fs, welcomeFrame((w) => (w.timing = true)), { timing: true }, null, pacer);
    for (let i = 0; i < 4; i++) {
      const burst = await d.c.expect('ping');
      d.c.send(pongTo(burst, skew, (burst.t0_us as number) + 1));
    }
    const ping = await heartbeatPing(pacer, d.c);
    expect(d.s.clockOffset()).toBeNull();
    d.c.send(pongTo(ping, skew));
    const deadline = Date.now() + testTimeout;
    for (;;) {
      const off = d.s.clockOffset();
      if (off !== null) {
        expect(Math.abs(off.offsetMs - skew)).toBeLessThanOrEqual(off.uncertaintyMs + 1);
        return;
      }
      if (Date.now() > deadline) throw new Error("the heartbeat's pong was not measured");
      await new Promise((resolve) => setTimeout(resolve, 10));
    }
  });
});

it('server pings are answered', async () => {
  const fs = await startServer();
  const { c } = await dialTest(fs);
  await within(c.ping(), testTimeout, 'the pong');
});

it('leave stops rejoining the room', async () => {
  const fs = await startServer();
  const d = await dialTest(fs);
  await joinAll(d, 'trades.mint.A', 'price.mint.A');
  const done = d.s.leave(['price.mint.A']);
  const m = await d.c.expect('leave');
  d.c.send(`{"type":"left","id":${JSON.stringify(m.id)},"rooms":["price.mint.A"]}`);
  await within(done, testTimeout, 'the leave');
  d.c.closeAsGolden('close.restarting');
  const c2 = await fs.accept();
  c2.send(welcomeFrame());
  expect((await c2.expect('join')).rooms).toEqual(['trades.mint.A']);
});

it('a join while reconnecting waits for the rejoin', async () => {
  const fs = await startServer();
  const d = await dialTest(fs);
  await joinAll(d, 'trades.mint.A');
  d.c.closeAsGolden('close.restarting');
  await d.rec.slept();
  const done = d.s.join(['price.mint.A']);
  const c2 = await fs.accept();
  c2.send(welcomeFrame());
  const rejoin = await c2.expect('join');
  expect(rejoin.rooms).toEqual(['trades.mint.A']);
  c2.send(joinedReply(rejoin.id, rejoin.rooms ?? []));
  const join = await c2.expect('join');
  c2.send(joinedReply(join.id, join.rooms ?? []));
  const rooms = await within(done, testTimeout, 'the join');
  expect(rooms.map((r) => [r.room, r.joined])).toEqual([['price.mint.A', true]]);
  await reconnected(d.it);
});

it('a join the connection drops before answering is not held', async () => {
  const fs = await startServer();
  const d = await dialTest(fs);
  const done = d.s.join(['trades.mint.A']).catch((e: unknown) => e);
  await d.c.expect('join');
  d.c.closeAsGolden('close.restarting');
  expect(await done).toBeInstanceOf(DisconnectedError);
  (await fs.accept()).send(welcomeFrame());
  expect((await reconnected(d.it)).rooms).toEqual([]);
  expect(d.s.rooms()).toEqual([]);
});

it('close ends the stream', async () => {
  const fs = await startServer();
  const d = await dialTest(fs);
  await d.s.close();
  expect(await d.it.next()).toEqual({ done: true, value: undefined });
  await expect(d.s.join(['arbs'])).rejects.toBeInstanceOf(StreamClosedError);
  expect(await d.c.closeStatus()).toBe(1000);
  expect(fs.attempts).toBe(1);
});

it('leaving the iteration closes the stream', async () => {
  const fs = await startServer();
  const { s, c } = await dialTest(fs);
  c.sendGolden('gap');
  const seen: Message[] = [];
  for await (const m of s) {
    seen.push(m);
    break;
  }
  expect(seen.map((m) => m.type)).toEqual(['gap']);
  expect(await c.closeStatus()).toBe(1000);
});

it('close while the stream reconnects ends it', async () => {
  const fs = await startServer();
  const d = await dialTest(fs);
  const pending = d.it.next();
  d.c.closeAsGolden('close.restarting');
  expect((await within(pending, testTimeout, 'the drop')).value?.type).toBe('disconnected');
  await d.rec.slept();
  const waiting = d.it.next();
  await within(d.s.close(), testTimeout, 'the close');
  expect(await waiting).toEqual({ done: true, value: undefined });
});

it('rooms keep their join order across join, refusal, leave and rejoin', async () => {
  const fs = await startServer();
  const d = await dialTest(fs);
  const held = () => d.s.rooms().map((r) => r.name);
  await joinAll(d, 'a', 'b', 'c');
  expect(held()).toEqual(['a', 'b', 'c']);

  const joining = d.s.join(['d', 'b', 'd', 'e']);
  const m = await d.c.expect('join');
  expect(m.rooms).toEqual(['d', 'b', 'e']);
  d.c.send(joinedReply(m.id, ['d', 'b'], { e: 'ROOM_LIMIT' }));
  await within(joining, testTimeout, 'the join');
  expect(held()).toEqual(['a', 'b', 'c', 'd']);

  const leaving = d.s.leave(['b']);
  const l = await d.c.expect('leave');
  d.c.send(`{"type":"left","id":${JSON.stringify(l.id)},"rooms":["b"]}`);
  await within(leaving, testTimeout, 'the leave');
  await joinAll(d, 'b');
  expect(held()).toEqual(['a', 'c', 'd', 'b']);

  d.c.closeAsGolden('close.restarting');
  const c2 = await fs.accept();
  c2.send(welcomeFrame());
  const rejoin = await c2.expect('join');
  expect(rejoin.rooms).toEqual(['a', 'c', 'd', 'b']);
  c2.send(joinedReply(rejoin.id, ['a', 'd', 'b'], { c: 'ROOM_LIMIT' }));
  const r = await reconnected(d.it);
  expect(r.rooms.map((room) => [room.room, room.joined])).toEqual([
    ['a', true],
    ['c', false],
    ['d', true],
    ['b', true],
  ]);
  expect(held()).toEqual(['a', 'd', 'b']);
});

it('rooms past several messages are each named once, in order, by the join, the rejoin and the leave', async () => {
  const fs = await startServer();
  const seven = () =>
    welcomeFrame((w) => {
      w.limits.max_rooms_per_message = 7;
      w.limits.client_messages_per_second = 100_000;
    });
  const d = await dialWelcomed(fs, seven());
  const rooms = Array.from({ length: 60 }, (_, i) => `trades.mint.m${String(i).padStart(3, '0')}`);

  const joining = d.s.join(rooms);
  const joined: string[] = [];
  while (joined.length < rooms.length) {
    const m = await d.c.expect('join');
    expect((m.rooms ?? []).length).toBeLessThanOrEqual(7);
    d.c.send(joinedReply(m.id, m.rooms ?? []));
    joined.push(...(m.rooms ?? []));
  }
  expect(joined).toEqual(rooms);
  expect((await within(joining, testTimeout, 'the join')).map((r) => r.room)).toEqual(rooms);

  d.c.closeAsGolden('close.restarting');
  const c2 = await fs.accept();
  c2.send(seven());
  const rejoined: string[] = [];
  while (rejoined.length < rooms.length) {
    const m = await c2.expect('join');
    c2.send(joinedReply(m.id, m.rooms ?? []));
    rejoined.push(...(m.rooms ?? []));
  }
  expect(rejoined).toEqual(rooms);
  const r = await reconnected(d.it);
  expect(r.rooms.map((x) => x.joined)).toEqual(rooms.map(() => true));

  const leaving = d.s.leave(rooms);
  const left: string[] = [];
  while (left.length < rooms.length) {
    const m = await c2.expect('leave');
    c2.send(JSON.stringify({ type: 'left', id: m.id, rooms: m.rooms }));
    left.push(...(m.rooms ?? []));
  }
  await within(leaving, testTimeout, 'the leave');
  expect(left).toEqual(rooms);
  expect(d.s.rooms()).toEqual([]);
});
