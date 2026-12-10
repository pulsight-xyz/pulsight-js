import { describe, expect, it } from 'vitest';
import { CreditExhaustedError, MissingScopeError, RateLimitedError } from '../src/errors.ts';
import { CloseError, causeOf, closeStatus, codes, reconnectsOn, type FatalFrame } from '../src/stream/errors.ts';
import { encodeFrame, parseFrame, type Frame } from '../src/stream/frames.ts';
import { parseJson } from '../src/stream/json.ts';
import { payloadSpecs, type Curve, type Leg, type MintStats, type Money, type Pnl, type PoolCreated } from '../src/stream/payloads.ts';
import { retryable } from '../src/stream/stream.ts';
import { goldenNamed, loadGolden, loadGoldenCloses } from './golden.ts';
import { jsonDiff } from './jsondiff.ts';

function eventData<T>(name: string): T {
  const f = parseFrame(goldenNamed(name));
  if (f.type !== 'event' || f.data === null) throw new Error(`${name} did not decode: ${String(f.type === 'event' ? f.decodeError : f.type)}`);
  return f.data as T;
}

function fatalOf(frame: Frame): FatalFrame {
  if (frame.type !== 'error' || !frame.fatal) throw new Error(`a close's frame is a fatal error, got ${frame.type}`);
  return frame;
}

describe('every golden frame decodes to its type and re-encodes to the same JSON', () => {
  for (const g of loadGolden().filter((f) => f.frame !== '')) {
    it(g.name, () => {
      const parsed = parseFrame(g.frame);
      if (parsed.type === 'unknown') throw new Error(`decoded as an unknown ${JSON.stringify(parsed.frameType)} message`);
      if (parsed.type === 'event') {
        if (parsed.decodeError !== null) throw parsed.decodeError;
        expect(Object.hasOwn(payloadSpecs, parsed.kind), `kind ${parsed.kind} has no payload type`).toBe(true);
        expect(parsed.data).not.toBeNull();
      }
      const encoded = encodeFrame(parsed);
      const d = jsonDiff(parseJson(g.frame), parseJson(encoded), '$');
      expect(d, `the re-encoded frame differs at ${d}\n got ${encoded}\nwant ${g.frame}`).toBe('');
    });
  }
});

it('the golden frames hold every kind, message and code', () => {
  const kinds = new Set<string>();
  const types = new Set<string>();
  const seen = new Set<string>();
  for (const g of loadGolden()) {
    if (g.frame === '') continue;
    const f = JSON.parse(g.frame) as { type: string; kind?: string; code?: string; refused?: Array<{ code: string }> };
    types.add(f.type);
    if (f.kind !== undefined) kinds.add(f.kind);
    if (f.code !== undefined) seen.add(f.code);
    for (const r of f.refused ?? []) seen.add(r.code);
  }
  expect(Object.keys(payloadSpecs).filter((k) => !kinds.has(k))).toEqual([]);
  expect(['welcome', 'joined', 'left', 'pong', 'error', 'event', 'gap', 'usage'].filter((t) => !types.has(t))).toEqual([]);
  expect(codes.filter((c) => !seen.has(c))).toEqual([]);
});

function verdict([retry, busy]: [boolean, boolean]): string {
  if (!retry) return 'final';
  return busy ? 'wait' : 'reconnect';
}

describe('every golden close is classified by the reconnect rule', () => {
  const actions = new Map(loadGoldenCloses().flatMap((rule) => (rule.close === undefined ? [] : [[rule.close, rule.action] as const])));
  for (const g of loadGolden().filter((f) => f.close !== null)) {
    it(g.name, () => {
      const close = g.close as { code: number; reason: string };
      const fatal = g.frame === '' ? null : fatalOf(parseFrame(g.frame));
      const cause = causeOf(close, fatal);
      expect([cause.status, cause.reason]).toEqual([close.code, close.reason]);
      if (fatal !== null) {
        expect([cause.code, cause.detail]).toEqual([fatal.code, fatal.message]);
        expect(closeStatus(fatal.code)).toBe(close.code);
      }
      const action = actions.get(close.code);
      expect(action, `the close list has no ${close.code}`).toBeDefined();
      expect(reconnectsOn(cause.status)).toBe(action !== 'final');
    });
  }
});

describe('every close of the close list is the SDK verdict; the platform never shows JS an HTTP answer, so its HTTP lines have no verdict here', () => {
  for (const rule of loadGoldenCloses()) {
    const status = rule.close;
    if (status === undefined) continue;
    it(String(status), () => {
      const err = new CloseError({ status });
      expect(verdict(retryable(err, false))).toBe(rule.action);
      expect(verdict(retryable(err, true))).toBe(rule.except?.action ?? rule.action);
    });
  }
});

it('a fatal close unwraps to the REST client typed error', () => {
  const cases: Record<string, (cause: unknown) => boolean> = {
    'error.fatal.MISSING_SCOPE': (c) => c instanceof MissingScopeError && c.reason.includes('stream:read'),
    'error.fatal.CREDIT_EXHAUSTED': (c) => c instanceof CreditExhaustedError,
    'error.fatal.RATE_LIMITED': (c) => c instanceof RateLimitedError,
  };
  for (const [name, matches] of Object.entries(cases)) {
    const fatal = fatalOf(parseFrame(goldenNamed(name)));
    const cause = causeOf({ code: closeStatus(fatal.code) as number, reason: fatal.code }, fatal);
    expect(matches(cause.cause), `${name}: ${cause.message} does not unwrap to the REST client's error`).toBe(true);
  }
});

it('the awkward golden values keep their meaning', () => {
  const two64 = 1n << 64n;
  const complete = eventData<Curve>('event.curve.complete');
  expect(complete.done).toBe(23058430092136939520n);
  expect((complete.done as bigint) > two64).toBe(true);
  expect(complete.target).toBe(two64);

  const unmeasured = eventData<Curve>('event.curve.unmeasured');
  expect([unmeasured.done, unmeasured.target, unmeasured.quote_mint, unmeasured.target_value]).toEqual([null, null, null, null]);

  const oneNull = (m: Money) => (m.sol === null) !== (m.usd === null);
  const leg = eventData<Leg>('event.leg');
  const unpriced = eventData<Leg>('event.leg.unpriced');
  expect(oneNull(leg.value) || oneNull(unpriced.value)).toBe(true);

  const created = eventData<PoolCreated>('event.pool_created');
  expect(created.quote_mint_id).toBe(14834973663119319336n);

  const stats = eventData<MintStats>('event.mint_stats');
  expect([stats.lifetime.volume_sol, stats.lifetime.volume_usd]).toEqual([63333335333333333n, 9500000400000001n]);
  expect(eventData<Pnl>('event.pnl').version).toBe(9007199254740993n);
});
