import { PayloadDecodeError } from './errors.ts';
import { isObject, JsonNumber, quote, type JsonValue } from './json.ts';

export type Leaf = 'string' | 'boolean' | 'int' | 'float' | 'bigint' | 'curve';

export interface EnumSpec<V extends string = string> {
  readonly t: 'enum';
  readonly values: readonly V[];
}

export interface NullableSpec<S extends Spec = Spec> {
  readonly t: 'nullable';
  readonly of: S;
}

export interface OptionalSpec<S extends Spec = Spec> {
  readonly t: 'optional';
  readonly of: S;
}

export interface ArraySpec<S extends Spec = Spec> {
  readonly t: 'array';
  readonly of: S;
}

export interface MapSpec<S extends Spec = Spec> {
  readonly t: 'map';
  readonly of: S;
}

export interface ObjectSpec<F extends Fields = Fields> {
  readonly t: 'object';
  readonly fields: F;
}

export type Spec = Leaf | EnumSpec | NullableSpec | ArraySpec | MapSpec | ObjectSpec;

export type Fields = { readonly [name: string]: Spec | OptionalSpec };

export type Open<V extends string> = V | (string & {});

export function obj<const F extends Fields>(fields: F): ObjectSpec<F> {
  return { t: 'object', fields };
}

export function oneOf<const V extends string>(...values: V[]): EnumSpec<V> {
  return { t: 'enum', values };
}

export function nullable<const S extends Spec>(of: S): NullableSpec<S> {
  return { t: 'nullable', of };
}

export function optional<const S extends Spec>(of: S): OptionalSpec<S> {
  return { t: 'optional', of };
}

export function arrayOf<const S extends Spec>(of: S): ArraySpec<S> {
  return { t: 'array', of };
}

export function mapOf<const S extends Spec>(of: S): MapSpec<S> {
  return { t: 'map', of };
}

type Simplify<T> = { [K in keyof T]: T[K] } & {};

export type Decoded<S> = S extends 'string'
  ? string
  : S extends 'boolean'
    ? boolean
    : S extends 'int' | 'float'
      ? number
      : S extends 'bigint' | 'curve'
        ? bigint
        : S extends EnumSpec<infer V>
          ? Open<V>
          : S extends NullableSpec<infer I>
            ? Decoded<I> | null
            : S extends ArraySpec<infer I>
              ? Decoded<I>[]
              : S extends MapSpec<infer I>
                ? Record<string, Decoded<I>>
                : S extends ObjectSpec<infer F>
                  ? DecodedFields<F>
                  : never;

type RequiredKeys<F> = { [K in keyof F]: F[K] extends OptionalSpec ? never : K }[keyof F];
type OptionalKeys<F> = { [K in keyof F]: F[K] extends OptionalSpec ? K : never }[keyof F];

type DecodedFields<F> = Simplify<
  { [K in RequiredKeys<F>]: Decoded<F[K]> } & {
    [K in OptionalKeys<F>]?: F[K] extends OptionalSpec<infer I> ? Decoded<I> : never;
  }
>;

const integerLiteral = /^-?(?:0|[1-9]\d*)$/;
const digits = /^[0-9]+$/;

function define(target: Record<string, unknown>, key: string, value: unknown): void {
  Object.defineProperty(target, key, { value, enumerable: true, writable: true, configurable: true });
}

export function decode(spec: Spec, v: JsonValue, path: string): unknown {
  if (typeof spec === 'string') return decodeLeaf(spec, v, path);
  switch (spec.t) {
    case 'enum':
      if (typeof v !== 'string') throw new PayloadDecodeError(path, 'is not a string');
      return v;
    case 'nullable':
      return v === null ? null : decode(spec.of, v, path);
    case 'array': {
      if (!Array.isArray(v)) throw new PayloadDecodeError(path, 'is not an array');
      return v.map((item, i) => decode(spec.of, item, `${path}[${i}]`));
    }
    case 'map': {
      if (!isObject(v)) throw new PayloadDecodeError(path, 'is not an object');
      const out: Record<string, unknown> = {};
      for (const key of Object.keys(v)) define(out, key, decode(spec.of, v[key] as JsonValue, `${path}.${key}`));
      return out;
    }
    case 'object': {
      if (!isObject(v)) throw new PayloadDecodeError(path, 'is not an object');
      const out: Record<string, unknown> = {};
      for (const name of Object.keys(spec.fields)) {
        const field = spec.fields[name] as Spec | OptionalSpec;
        const present = Object.hasOwn(v, name);
        if (typeof field !== 'string' && field.t === 'optional') {
          if (present) define(out, name, decode(field.of, v[name] as JsonValue, `${path}.${name}`));
          continue;
        }
        if (!present) throw new PayloadDecodeError(`${path}.${name}`, 'is missing');
        define(out, name, decode(field, v[name] as JsonValue, `${path}.${name}`));
      }
      return out;
    }
  }
}

function decodeLeaf(leaf: Leaf, v: JsonValue, path: string): unknown {
  switch (leaf) {
    case 'string':
      if (typeof v !== 'string') throw new PayloadDecodeError(path, 'is not a string');
      return v;
    case 'boolean':
      if (typeof v !== 'boolean') throw new PayloadDecodeError(path, 'is not a boolean');
      return v;
    case 'float':
      if (!(v instanceof JsonNumber)) throw new PayloadDecodeError(path, 'is not a number');
      if (!Number.isFinite(Number(v.text))) throw new PayloadDecodeError(path, `${v.text} is past the numbers a double holds`);
      return Number(v.text);
    case 'int': {
      if (!(v instanceof JsonNumber) || !integerLiteral.test(v.text)) throw new PayloadDecodeError(path, 'is not an integer');
      const n = Number(v.text);
      if (!Number.isSafeInteger(n)) throw new PayloadDecodeError(path, `${v.text} is past the integers a number holds whole`);
      return n;
    }
    case 'bigint':
      if (!(v instanceof JsonNumber) || !integerLiteral.test(v.text)) throw new PayloadDecodeError(path, 'is not an integer');
      return BigInt(v.text);
    case 'curve':
      if (typeof v !== 'string' || !digits.test(v)) throw new PayloadDecodeError(path, 'is not a decimal string of digits');
      return BigInt(v);
  }
}

export function encode(spec: Spec, v: unknown): string {
  if (typeof spec === 'string') return encodeLeaf(spec, v);
  switch (spec.t) {
    case 'enum':
      return quote(v as string);
    case 'nullable':
      return v === null || v === undefined ? 'null' : encode(spec.of, v);
    case 'array':
      return `[${(v as unknown[]).map((item) => encode(spec.of, item)).join(',')}]`;
    case 'map': {
      const o = v as Record<string, unknown>;
      return `{${Object.keys(o)
        .map((key) => `${quote(key)}:${encode(spec.of, o[key])}`)
        .join(',')}}`;
    }
    case 'object': {
      const o = v as Record<string, unknown>;
      const parts: string[] = [];
      for (const name of Object.keys(spec.fields)) {
        const field = spec.fields[name] as Spec | OptionalSpec;
        if (typeof field !== 'string' && field.t === 'optional') {
          if (Object.hasOwn(o, name) && o[name] !== undefined) parts.push(`${quote(name)}:${encode(field.of, o[name])}`);
          continue;
        }
        parts.push(`${quote(name)}:${encode(field, o[name])}`);
      }
      return `{${parts.join(',')}}`;
    }
  }
}

function encodeLeaf(leaf: Leaf, v: unknown): string {
  switch (leaf) {
    case 'string':
      return quote(v as string);
    case 'boolean':
      return v ? 'true' : 'false';
    case 'int':
    case 'float':
      return Number.isFinite(v) ? String(v) : 'null';
    case 'bigint':
      return (v as bigint).toString();
    case 'curve':
      return `"${(v as bigint).toString()}"`;
  }
}
