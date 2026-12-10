import { CreditExhaustedError, MissingScopeError, PulsightError, RateLimitedError } from '../errors.ts';
import type { Open } from './spec.ts';

export const codes = [
  'AUTH_REQUIRED',
  'UNAUTHENTICATED',
  'MISSING_SCOPE',
  'CREDENTIAL_NOT_ALLOWED',
  'ACCOUNT_INACTIVE',
  'STREAMS_NOT_IN_PLAN',
  'STREAM_LIMIT',
  'CREDIT_EXHAUSTED',
  'MONTHLY_CAP',
  'LIMITS_REDUCED',
  'SLOW_CONSUMER',
  'PROTOCOL_ERROR',
  'RATE_LIMITED',
  'PING_TIMEOUT',
  'EGRESS_LIMIT',
  'REPLACED',
  'BAD_REQUEST',
  'INVALID_ROOM',
  'ROOM_LIMIT',
  'FIREHOSE_NOT_IN_PLAN',
  'FIREHOSE_SEATS_FULL',
  'CAPACITY',
  'ROOM_UNAVAILABLE',
] as const;

/** An error code the server sends; one this SDK does not list arrives as its string. */
export type Code = Open<(typeof codes)[number]>;

export const statusNormal = 1000;
export const statusAbnormal = 1006;
export const statusMessageTooBig = 1009;
export const statusStreamLimit = 4004;

const closeStatusOf: Readonly<Record<string, number>> = {
  AUTH_REQUIRED: 4001,
  UNAUTHENTICATED: 4002,
  MISSING_SCOPE: 4003,
  CREDENTIAL_NOT_ALLOWED: 4003,
  ACCOUNT_INACTIVE: 4003,
  STREAMS_NOT_IN_PLAN: 4003,
  STREAM_LIMIT: 4004,
  CREDIT_EXHAUSTED: 4005,
  MONTHLY_CAP: 4006,
  LIMITS_REDUCED: 4007,
  SLOW_CONSUMER: 4008,
  PROTOCOL_ERROR: 4009,
  RATE_LIMITED: 4010,
  PING_TIMEOUT: 4011,
  EGRESS_LIMIT: 4012,
  REPLACED: 4013,
};

const reconnecting = new Set([1001, 1005, 1006, 1011, 1012, 1013, 1014, 4008, 4011]);

export function closeStatus(code: string): number | undefined {
  return Object.hasOwn(closeStatusOf, code) ? closeStatusOf[code] : undefined;
}

export function reconnectsOn(status: number): boolean {
  return reconnecting.has(status);
}

export function waitsLonger(status: number): boolean {
  return status === 1012 || status === 1013 || status === 1014;
}

/** `close()` was called: the stream delivers nothing more and refuses `join` and `leave`. */
export class StreamClosedError extends PulsightError {
  constructor() {
    super('pulsight stream: closed');
    this.name = 'StreamClosedError';
  }
}

/** The connection ended before the server answered a `join`; the rooms it named are not held. */
export class DisconnectedError extends PulsightError {
  constructor() {
    super('pulsight stream: the connection dropped before the server answered');
    this.name = 'DisconnectedError';
  }
}

export interface CloseErrorInit {
  status: number;
  reason?: string;
  code?: Code | null;
  detail?: string;
  cause?: unknown;
}

/**
 * The close that ended the stream, or that a reconnect followed: its WebSocket status and reason,
 * and the code and message of the fatal `error` the server sent before it. `cause` is the REST
 * client's error for the codes the two share: {@link MissingScopeError}, {@link CreditExhaustedError}
 * and {@link RateLimitedError}.
 */
export class CloseError extends PulsightError {
  readonly status: number;
  readonly reason: string;
  readonly code: Code | null;
  readonly detail: string;

  constructor(init: CloseErrorInit) {
    const code = init.code ?? null;
    const detail = init.detail ?? '';
    const reason = init.reason ?? '';
    super(closeText(init.status, reason, code, detail, init.cause), { cause: restError(code, detail) ?? init.cause });
    this.name = 'CloseError';
    this.status = init.status;
    this.reason = reason;
    this.code = code;
    this.detail = detail;
  }
}

function closeText(status: number, reason: string, code: Code | null, detail: string, cause: unknown): string {
  if (code !== null) return `pulsight stream: closed with ${status} ${code}: ${detail}`;
  if (cause instanceof Error) return `pulsight stream: connection lost: ${cause.message}`;
  if (reason !== '') return `pulsight stream: closed with ${status}: ${reason}`;
  return `pulsight stream: closed with ${status}`;
}

function restError(code: Code | null, detail: string): PulsightError | undefined {
  switch (code) {
    case 'MISSING_SCOPE':
      return new MissingScopeError(detail);
    case 'CREDIT_EXHAUSTED':
      return new CreditExhaustedError('api');
    case 'RATE_LIMITED':
      return new RateLimitedError(0);
  }
  return undefined;
}

/** The caller fell `capacity` messages behind; the stream ended once the buffered messages were read. */
export class BufferOverflowError extends PulsightError {
  readonly capacity: number;

  constructor(capacity: number) {
    super(`pulsight stream: the caller fell ${capacity} messages behind, the inbound buffer's capacity`);
    this.name = 'BufferOverflowError';
    this.capacity = capacity;
  }
}

/** The server refused a `join` or `leave` as a whole. */
export class RequestError extends PulsightError {
  readonly code: Code;
  readonly detail: string;

  constructor(code: Code, detail: string) {
    super(`pulsight stream: ${code}: ${detail}`);
    this.name = 'RequestError';
    this.code = code;
    this.detail = detail;
  }
}

/** An event's payload did not decode into its kind's type; the event keeps it in `raw`. */
export class PayloadDecodeError extends PulsightError {
  constructor(path: string, what: string) {
    super(`pulsight stream: ${path} ${what}`);
    this.name = 'PayloadDecodeError';
  }
}

export interface FatalFrame {
  readonly code: Code;
  readonly message: string;
}

export interface CloseEventLike {
  readonly code: number;
  readonly reason: string;
}

export function causeOf(close: CloseEventLike, fatal: FatalFrame | null, lost?: unknown): CloseError {
  if (close.code !== statusAbnormal) {
    return new CloseError({ status: close.code, reason: close.reason, code: fatal?.code, detail: fatal?.message });
  }
  if (fatal !== null) {
    const status = closeStatus(fatal.code);
    if (status !== undefined) return new CloseError({ status, code: fatal.code, detail: fatal.message, cause: lost });
  }
  return new CloseError({ status: statusAbnormal, cause: lost });
}
