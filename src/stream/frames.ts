import { codes, type CloseError, type Code } from './errors.ts';
import { parseMembers, quote, type JsonObject, type JsonValue } from './json.ts';
import { isKind, payloadSpecs, type Kind, type PayloadOf } from './payloads.ts';
import { arrayOf, decode, encode, nullable, obj, oneOf, optional, type Decoded, type ObjectSpec, type Open } from './spec.ts';

const code = oneOf(...codes);
const roomClass = oneOf('bulk', 'conflated', 'discovery');

export const positionSpec = obj({ slot: 'int', tx_index: 'int' });

export const timingSpec = obj({ ingest_us: nullable('int'), ingest_err_us: nullable('int'), fanout_us: 'int' });

export const welcomeSpec = obj({
  connection_id: 'string',
  limits: obj({
    max_rooms: 'int',
    max_rooms_per_message: 'int',
    queue_messages: 'int',
    queue_bytes: 'int',
    max_client_message_bytes: 'int',
    client_messages_per_second: 'int',
    conflation_ms: 'int',
    ping_interval_ms: 'int',
    firehose: optional('boolean'),
  }),
  metering: obj({
    mode: oneOf('off', 'shadow', 'enforce'),
    credits_per_mb: 'int',
    multipliers: obj({ bulk: 'float', conflated: 'float', discovery: 'float' }),
    monthly_mb_cap: optional(nullable('int')),
  }),
  compression: oneOf('none', 'permessage-deflate'),
  timing: 'boolean',
  server_time_ms: 'int',
});

export const gapSpec = obj({
  source: oneOf('trades', 'legs', 'pnl', 'transfers', 'liquidity', 'safety', 'pools_created', 'graduations', 'curves'),
  rooms: arrayOf('string'),
  last: positionSpec,
  next: positionSpec,
});

export const usageSpec = obj({
  mode: oneOf('shadow', 'enforce'),
  from_ms: 'int',
  to_ms: 'int',
  bytes: obj({ bulk: 'int', conflated: 'int', discovery: 'int' }),
  credits: 'int',
  credits_remaining: optional(nullable('int')),
  month_bytes: optional(nullable('int')),
});

export const joinedSpec = obj({
  id: optional('string'),
  rooms: arrayOf(
    obj({ room: 'string', class: roomClass, kind: optional('string'), from: optional(nullable(positionSpec)) }),
  ),
  refused: arrayOf(obj({ room: 'string', code, message: 'string' })),
});

export const leftSpec = obj({ id: optional('string'), rooms: arrayOf('string') });

export const pongSpec = obj({
  id: optional('string'),
  t0_us: nullable('int'),
  recv_us: 'int',
  send_us: 'int',
  slot: 'int',
});

export const errorSpec = obj({
  id: optional(nullable('string')),
  code,
  message: 'string',
  room: optional(nullable('string')),
  fatal: 'boolean',
});

/** A position in the ledger: a slot and a transaction's index in it. */
export type Position = Decoded<typeof positionSpec>;
/** The latency stamps of a timed connection's event. */
export type Timing = Decoded<typeof timingSpec>;
/** The server's `welcome`: the connection's id, limits and metering. */
export type Welcome = Decoded<typeof welcomeSpec>;
export type Limits = Welcome['limits'];
export type Metering = Welcome['metering'];
/** A room's delivery class. */
export type RoomClass = Open<'bulk' | 'conflated' | 'discovery'>;

type Tagged<T extends string, S extends ObjectSpec> = { type: T } & Decoded<S>;

/** Events the server could not deliver to the rooms named; the SDK never fills one. */
export type Gap = Tagged<'gap', typeof gapSpec>;
/** The server's metering report for a period. */
export type Usage = Tagged<'usage', typeof usageSpec>;

/** An event of a kind this SDK decodes; `data` is `null` when its payload did not decode, `raw` holds it either way. */
export interface KnownEvent<K extends Kind> {
  type: 'event';
  room: string;
  kind: K;
  data: PayloadOf<K> | null;
  raw: string;
  timing: Timing | null;
  decodeError: Error | null;
}

/** An event of a kind this SDK does not know: its payload stays in `raw`. */
export interface UnknownKindEvent {
  type: 'event';
  room: string;
  kind: string;
  data: null;
  raw: string;
  timing: Timing | null;
  decodeError: null;
}

export type StreamEvent = { [K in Kind]: KnownEvent<K> }[Kind] | UnknownKindEvent;

/** A room the server stopped serving; it is no longer held. */
export interface RoomDropped {
  type: 'room_dropped';
  room: string;
  code: Code;
  message: string;
}

/** A room's refusal. */
export interface Refusal {
  code: Code;
  message: string;
}

/** A room's outcome: joined with its class and kind, or refused with its code. */
export interface RoomResult {
  room: string;
  joined: boolean;
  class: RoomClass | null;
  kind: string | null;
  from: Position | null;
  refusal: Refusal | null;
}

/**
 * The connection dropped and the stream is reconnecting; `cause` is why. It follows every message
 * the dropped connection delivered, and what follows it is the `reconnected` with the same
 * `cause`, or the error that ends the stream: nothing flows in between, and whatever the caller
 * derived from its rooms is stale until then.
 */
export interface Disconnected {
  type: 'disconnected';
  cause: CloseError;
}

/** The stream reconnected after `cause`, in `attempts` attempts, and rejoined its rooms with these outcomes. */
export interface Reconnected {
  type: 'reconnected';
  cause: CloseError;
  attempts: number;
  welcome: Welcome;
  rooms: RoomResult[];
}

/** A message whose type this SDK does not know, or that did not decode: its frame stays in `raw`. */
export interface UnknownMessage {
  type: 'unknown';
  frameType: string;
  raw: string;
}

export type Message = StreamEvent | Gap | Usage | RoomDropped | Disconnected | Reconnected | UnknownMessage;

export type JoinedFrame = Tagged<'joined', typeof joinedSpec>;
export type JoinedRoom = JoinedFrame['rooms'][number];
export type LeftFrame = Tagged<'left', typeof leftSpec>;
export type PongFrame = Tagged<'pong', typeof pongSpec>;
export type ErrorFrame = Tagged<'error', typeof errorSpec>;
export interface WelcomeFrame {
  type: 'welcome';
  welcome: Welcome;
}

export type Frame = StreamEvent | Gap | Usage | UnknownMessage | WelcomeFrame | JoinedFrame | LeftFrame | PongFrame | ErrorFrame;

const controlSpecs = {
  gap: gapSpec,
  usage: usageSpec,
  joined: joinedSpec,
  left: leftSpec,
  pong: pongSpec,
  error: errorSpec,
} as const;

function unknownFrame(frameType: string, raw: string): UnknownMessage {
  return { type: 'unknown', frameType, raw };
}

export function parseFrame(text: string): Frame {
  let members;
  try {
    members = parseMembers(text);
  } catch {
    return unknownFrame('', text);
  }
  if (members === null) return unknownFrame('', text);
  const type = members.get('type')?.value;
  if (typeof type !== 'string') return unknownFrame('', text);
  const body: JsonObject = {};
  for (const [key, member] of members) {
    Object.defineProperty(body, key, { value: member.value, enumerable: true, writable: true, configurable: true });
  }
  try {
    switch (type) {
      case 'event':
        return parseEvent(text, body, members.get('data'));
      case 'welcome':
        return { type, welcome: decode(welcomeSpec, body, 'welcome') as Welcome };
      case 'gap':
      case 'usage':
      case 'joined':
      case 'left':
      case 'pong':
      case 'error':
        return { type, ...(decode(controlSpecs[type], body, type) as object) } as Frame;
    }
  } catch {
    return unknownFrame(type, text);
  }
  return unknownFrame(type, text);
}

function parseEvent(text: string, body: JsonObject, data: { start: number; end: number } | undefined): Frame {
  const room = body.room;
  const kind = body.kind;
  if (typeof room !== 'string' || typeof kind !== 'string' || data === undefined) return unknownFrame('event', text);
  const t = body.t;
  const timing = t === undefined || t === null ? null : (decode(timingSpec, t, 't') as Timing);
  const raw = text.slice(data.start, data.end);
  if (!isKind(kind)) return { type: 'event', room, kind, data: null, raw, timing, decodeError: null };
  try {
    const payload = decode(payloadSpecs[kind], body.data as JsonValue, kind) as PayloadOf<typeof kind>;
    return { type: 'event', room, kind, data: payload, raw, timing, decodeError: null } as StreamEvent;
  } catch (err) {
    return { type: 'event', room, kind, data: null, raw, timing, decodeError: err as Error } as StreamEvent;
  }
}

function tagged(type: string, inner: string): string {
  return inner === '{}' ? `{"type":${quote(type)}}` : `{"type":${quote(type)},${inner.slice(1)}`;
}

export function encodeFrame(frame: Frame): string {
  switch (frame.type) {
    case 'unknown':
      return frame.raw;
    case 'welcome':
      return tagged('welcome', encode(welcomeSpec, frame.welcome));
    case 'event': {
      const data = frame.data === null ? frame.raw : encode(payloadSpecs[frame.kind as Kind], frame.data);
      const t = frame.timing === null ? '' : `,"t":${encode(timingSpec, frame.timing)}`;
      return `{"type":"event","room":${quote(frame.room)},"kind":${quote(frame.kind)},"data":${data}${t}}`;
    }
    default:
      return tagged(frame.type, encode(controlSpecs[frame.type], frame));
  }
}

export function frameText(data: unknown): string {
  if (typeof data === 'string') return data;
  if (data instanceof ArrayBuffer) return new TextDecoder().decode(data);
  if (ArrayBuffer.isView(data)) return new TextDecoder().decode(data);
  return String(data);
}
