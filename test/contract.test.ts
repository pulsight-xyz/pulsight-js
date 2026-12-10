import { describe, expect, it } from 'vitest';
import { codes } from '../src/stream/errors.ts';
import { hasContract, schemas, table, type IntegerLeaf } from './contract.ts';

describe.skipIf(!hasContract)('the SDK table against the contract', () => {
  it('names every field, kind, message and code the contract does, with its type, presence and nullability', () => {
    const { problems } = table();
    expect(problems).toEqual([]);
    const contractCodes = (schemas().ErrorCode as { enum: string[] }).enum;
    expect([...codes].sort()).toEqual([...contractCodes].sort());
  });

  it('reads an integer as a bigint exactly where the contract says it can pass 2^53', () => {
    const { ints } = table();
    expect(ints.length).toBeGreaterThan(100);
    const wide = (leaf: IntegerLeaf) =>
      leaf.format === 'int64' || leaf.format === 'uint64' || leaf.ref !== null || leaf.path.endsWith('.qty');
    const misread = ints.filter((leaf) => leaf.bigint !== wide(leaf));
    expect(misread.map((leaf) => `${leaf.path} as a ${leaf.bigint ? 'bigint' : 'number'}`)).toEqual([]);
    expect(ints.filter((leaf) => leaf.format === 'int64').length).toBeGreaterThan(0);
  });
});
