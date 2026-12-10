import { describe, expect, it } from 'vitest';
import { parseFrame } from '../src/stream/frames.ts';
import { isObject, JsonNumber, parseJson, parseMembers, type JsonValue } from '../src/stream/json.ts';

function plain(v: JsonValue): unknown {
  if (v instanceof JsonNumber) return Number(v.text);
  if (Array.isArray(v)) return v.map(plain);
  if (isObject(v)) return Object.fromEntries(Object.entries(v).map(([k, x]) => [k, plain(x)]));
  return v;
}

describe('the lossless parser', () => {
  it('keeps every digit of a number as the server wrote it', () => {
    const v = parseJson('{"id":14834973663119319336,"big":-170141183460469231731687303715884105728,"x":1.50,"e":1E+3,"z":-0}');
    if (!isObject(v)) throw new Error('not an object');
    expect(Object.fromEntries(Object.entries(v).map(([k, n]) => [k, (n as JsonNumber).text]))).toEqual({
      id: '14834973663119319336',
      big: '-170141183460469231731687303715884105728',
      x: '1.50',
      e: '1E+3',
      z: '-0',
    });
  });

  it('reads what JSON.parse reads', () => {
    const corpus = [
      '{}',
      '[]',
      ' \t\r\n{ "a" : [ 1 , 2.5e-3 , true , false , null , "" ] } \n',
      '"\\" \\\\ \\/ \\b \\f \\n \\r \\t \\u00e9 \\uD83D\\uDE00 \\u0000"',
      '{"é":"日本語","emoji":"😀","nested":{"a":{"b":{"c":[[[]]]}}}}',
      '{"a":1,"a":2}',
      '-12.5E10',
      '"plain"',
    ];
    for (const text of corpus) expect(plain(parseJson(text)), text).toEqual(JSON.parse(text));
  });

  it('refuses what is not JSON', () => {
    const bad = [
      '',
      '{',
      '{"a":1,}',
      '[1,]',
      "{'a':1}",
      '{"a":01}',
      '{"a":1.}',
      '{"a":.5}',
      '{"a":+1}',
      '{"a":NaN}',
      '{"a":"\u0001"}',
      '{"a":"\\x41"}',
      '{"a":"\\u12G4"}',
      '"unterminated',
      '{"a":1} {}',
      '{"a" 1}',
      'tru',
      `${'['.repeat(257)}${']'.repeat(257)}`,
    ];
    for (const text of bad) expect(() => parseJson(text), JSON.stringify(text)).toThrow(SyntaxError);
    expect(() => parseJson(`${'['.repeat(256)}${']'.repeat(256)}`)).not.toThrow();
  });

  it('keeps a __proto__ member as data', () => {
    const v = parseJson('{"__proto__":{"polluted":true},"a":1}');
    if (!isObject(v)) throw new Error('not an object');
    expect(Object.getPrototypeOf(v)).toBe(Object.prototype);
    expect(Object.keys(v)).toEqual(['__proto__', 'a']);
    expect(({} as { polluted?: boolean }).polluted).toBeUndefined();
  });

  it('locates each member of the top-level object in the text', () => {
    const text = '{ "type" : "event", "data" :{"n": 18446744073709551617 , "s":"}"} , "t":null}';
    const members = parseMembers(text);
    if (members === null) throw new Error('not an object');
    const data = members.get('data');
    expect(text.slice(data?.start, data?.end)).toBe('{"n": 18446744073709551617 , "s":"}"}');
    expect(parseMembers('[1,2]')).toBeNull();
  });

  it('a frame that is not a JSON object arrives raw', () => {
    for (const text of ['not json', '[1,2]', '{"type":1}', '{"no":"type"}']) {
      expect(parseFrame(text)).toEqual({ type: 'unknown', frameType: '', raw: text });
    }
  });
});
