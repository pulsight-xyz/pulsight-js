import { existsSync, readFileSync } from 'node:fs';
import { parse } from 'yaml';
import { errorSpec, gapSpec, joinedSpec, leftSpec, pongSpec, timingSpec, usageSpec, welcomeSpec } from '../src/stream/frames.ts';
import { payloadSpecs } from '../src/stream/payloads.ts';
import type { Spec } from '../src/stream/spec.ts';

type Node = Record<string, unknown>;

type Shape =
  | { k: 'integer'; format: string | null; ref: string | null }
  | { k: 'number' | 'string' | 'boolean' | 'curve' }
  | { k: 'enum'; values: string[] }
  | { k: 'nullable'; of: Shape }
  | { k: 'array'; of: Shape }
  | { k: 'map'; of: Shape }
  | { k: 'object'; fields: Map<string, { optional: boolean; shape: Shape }> };

const contractFile = new URL('../../asyncapi/datastream.yaml', import.meta.url);
export const hasContract = existsSync(contractFile);

const sdkTolerates = new Set(['joined.rooms[].kind']);
const wideSchemas = new Set(['LedgerId', 'RawAmount', 'Money']);
const sdkLeavesOut = new Set(['type']);

export function schemas(): Record<string, Node> {
  const doc = parse(readFileSync(contractFile, 'utf8')) as { components: { schemas: Record<string, Node> } };
  return doc.components.schemas;
}

function types(node: Node): string[] {
  const t = node.type;
  if (t === undefined) return [];
  return Array.isArray(t) ? (t as string[]) : [t as string];
}

function contractShape(all: Record<string, Node>, node: Node, via: string | null = null): Shape {
  if (typeof node.$ref === 'string') {
    const name = node.$ref.split('/').pop() as string;
    return contractShape(all, all[name] as Node, wideSchemas.has(name) ? name : via);
  }
  if (Array.isArray(node.oneOf)) {
    const branches = node.oneOf as Node[];
    const rest = branches.filter((b) => !(types(b).length === 1 && types(b)[0] === 'null'));
    if (rest.length !== 1) throw new Error(`a oneOf of ${rest.length} non-null branches`);
    const shape = contractShape(all, rest[0] as Node, via);
    return rest.length < branches.length ? { k: 'nullable', of: shape } : shape;
  }
  if (typeof node.additionalProperties === 'object' && node.additionalProperties !== null) {
    return { k: 'map', of: contractShape(all, node.additionalProperties as Node, via) };
  }
  if (Array.isArray(node.allOf)) {
    const fields = new Map<string, { optional: boolean; shape: Shape }>();
    for (const part of node.allOf as Node[]) {
      const shape = contractShape(all, part, via);
      if (shape.k !== 'object') throw new Error('an allOf of a non-object');
      for (const [name, field] of shape.fields) fields.set(name, field);
    }
    return { k: 'object', fields };
  }
  const t = types(node);
  const nullable = t.includes('null');
  const base = t.filter((x) => x !== 'null');
  let shape: Shape;
  if (Array.isArray(node.enum)) {
    shape = { k: 'enum', values: (node.enum as unknown[]).filter((v) => v !== null).map(String) };
  } else if (base.length === 0 && node.const !== undefined) {
    shape = { k: 'string' };
  } else {
    if (base.length !== 1) throw new Error(`a type of ${JSON.stringify(t)}`);
    switch (base[0]) {
      case 'integer':
        shape = { k: 'integer', format: typeof node.format === 'string' ? node.format : null, ref: via };
        break;
      case 'number':
        shape = { k: 'number' };
        break;
      case 'boolean':
        shape = { k: 'boolean' };
        break;
      case 'string':
        shape = node.pattern === '^[0-9]+$' ? { k: 'curve' } : { k: 'string' };
        break;
      case 'array':
        shape = { k: 'array', of: contractShape(all, node.items as Node, via) };
        break;
      case 'object': {
        const required = new Set((node.required as string[] | undefined) ?? []);
        const fields = new Map<string, { optional: boolean; shape: Shape }>();
        for (const [name, prop] of Object.entries((node.properties as Record<string, Node> | undefined) ?? {})) {
          fields.set(name, { optional: !required.has(name), shape: contractShape(all, prop, via) });
        }
        shape = { k: 'object', fields };
        break;
      }
      default:
        throw new Error(`a type of ${base[0]}`);
    }
  }
  return nullable ? { k: 'nullable', of: shape } : shape;
}

function sdkShape(spec: Spec): Shape {
  if (typeof spec === 'string') {
    switch (spec) {
      case 'int':
        return { k: 'integer', format: null, ref: null };
      case 'bigint':
        return { k: 'integer', format: 'bigint', ref: null };
      case 'float':
        return { k: 'number' };
      default:
        return { k: spec };
    }
  }
  switch (spec.t) {
    case 'enum':
      return { k: 'enum', values: [...spec.values] };
    case 'nullable':
      return { k: 'nullable', of: sdkShape(spec.of) };
    case 'array':
      return { k: 'array', of: sdkShape(spec.of) };
    case 'map':
      return { k: 'map', of: sdkShape(spec.of) };
    case 'object': {
      const fields = new Map<string, { optional: boolean; shape: Shape }>();
      for (const [name, field] of Object.entries(spec.fields)) {
        if (typeof field !== 'string' && field.t === 'optional') fields.set(name, { optional: true, shape: sdkShape(field.of) });
        else fields.set(name, { optional: false, shape: sdkShape(field as Spec) });
      }
      return { k: 'object', fields };
    }
  }
}

export interface IntegerLeaf {
  path: string;
  format: string | null;
  ref: string | null;
  bigint: boolean;
}

function compare(sdk: Shape, contract: Shape, path: string, problems: string[], ints: IntegerLeaf[]): void {
  if (contract.k === 'nullable' || sdk.k === 'nullable') {
    if (contract.k !== sdk.k) {
      problems.push(`${path}: the contract is ${contract.k === 'nullable' ? '' : 'not '}nullable, the SDK is ${sdk.k === 'nullable' ? '' : 'not '}nullable`);
      return;
    }
    compare((sdk as { of: Shape }).of, (contract as { of: Shape }).of, path, problems, ints);
    return;
  }
  if (sdk.k === 'map' && contract.k === 'object') {
    for (const [name, field] of contract.fields) compare(sdk.of, field.shape, `${path}.${name}`, problems, ints);
    return;
  }
  if (sdk.k !== contract.k) {
    problems.push(`${path}: the contract has ${contract.k}, the SDK ${sdk.k}`);
    return;
  }
  switch (contract.k) {
    case 'integer':
      ints.push({ path, format: contract.format, ref: contract.ref, bigint: (sdk as { format: string | null }).format === 'bigint' });
      return;
    case 'enum': {
      const want = [...contract.values].sort();
      const got = [...(sdk as { values: string[] }).values].sort();
      if (JSON.stringify(want) !== JSON.stringify(got)) problems.push(`${path}: the contract's values ${want}, the SDK's ${got}`);
      return;
    }
    case 'array':
    case 'map':
      compare((sdk as { of: Shape }).of, contract.of, `${path}[]`, problems, ints);
      return;
    case 'object': {
      const fields = (sdk as { fields: Map<string, { optional: boolean; shape: Shape }> }).fields;
      for (const [name, field] of contract.fields) {
        const at = `${path}.${name}`;
        if (sdkLeavesOut.has(name) && !path.includes('.')) continue;
        const mine = fields.get(name);
        if (mine === undefined) {
          problems.push(`${at}: in the contract, not in the SDK's table`);
          continue;
        }
        if (mine.optional !== field.optional && !(mine.optional && sdkTolerates.has(at))) {
          problems.push(`${at}: the contract has it ${field.optional ? 'optional' : 'required'}, the SDK ${mine.optional ? 'optional' : 'required'}`);
        }
        compare(mine.shape, field.shape, at, problems, ints);
      }
      for (const name of fields.keys()) {
        if (!contract.fields.has(name)) problems.push(`${path}.${name}: in the SDK's table, not in the contract`);
      }
      return;
    }
  }
}

function controlOf(all: Record<string, Node>, name: string): Shape {
  return contractShape(all, all[name] as Node);
}

export function table(): { problems: string[]; ints: IntegerLeaf[] } {
  const all = schemas();
  const problems: string[] = [];
  const ints: IntegerLeaf[] = [];
  const envelopes = Object.entries(all).filter(([name]) => name.endsWith('Envelope') && name !== 'EventEnvelope');
  const kinds = new Set<string>();
  for (const [name, envelope] of envelopes) {
    const ext = (envelope.allOf as Node[])[1] as { properties: { kind: { const: string }; data: Node } };
    const kind = ext.properties.kind.const;
    kinds.add(kind);
    const spec = (payloadSpecs as Record<string, Spec>)[kind];
    if (spec === undefined) {
      problems.push(`${name}: the contract's kind ${kind} has no payload in the SDK`);
      continue;
    }
    compare(sdkShape(spec), contractShape(all, ext.properties.data), kind, problems, ints);
  }
  for (const kind of Object.keys(payloadSpecs)) {
    if (!kinds.has(kind)) problems.push(`${kind}: a payload the contract does not name`);
  }
  const envelope = contractShape(all, all.EventEnvelope as Node) as { fields: Map<string, { shape: Shape }> };
  compare(sdkShape(timingSpec), (envelope.fields.get('t') as { shape: Shape }).shape, 'event.t', problems, ints);
  const controls: Array<[string, string, Spec]> = [
    ['Welcome', 'welcome', welcomeSpec],
    ['Joined', 'joined', joinedSpec],
    ['Left', 'left', leftSpec],
    ['Pong', 'pong', pongSpec],
    ['Error', 'error', errorSpec],
    ['Gap', 'gap', gapSpec],
    ['Usage', 'usage', usageSpec],
  ];
  for (const [schema, type, spec] of controls) compare(sdkShape(spec), controlOf(all, schema), type, problems, ints);
  return { problems, ints };
}
