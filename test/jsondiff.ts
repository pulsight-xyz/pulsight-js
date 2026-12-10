import { isObject, JsonNumber, type JsonValue } from '../src/stream/json.ts';

function exact(text: string): string {
  const m = /^(-?)(\d+)(?:\.(\d+))?(?:[eE]([+-]?\d+))?$/.exec(text);
  if (m === null) return `nan:${text}`;
  const [, sign, int, frac = '', exp = '0'] = m;
  let digits = `${int}${frac}`.replace(/^0+/, '');
  let scale = Number(exp) - frac.length;
  if (digits === '') return '0';
  while (digits.endsWith('0')) {
    digits = digits.slice(0, -1);
    scale++;
  }
  return `${sign}${digits}e${scale}`;
}

export function jsonDiff(want: JsonValue, got: JsonValue, path: string): string {
  if (want instanceof JsonNumber) {
    return got instanceof JsonNumber && exact(want.text) === exact(got.text) ? '' : path;
  }
  if (Array.isArray(want)) {
    if (!Array.isArray(got) || got.length !== want.length) return path;
    for (let i = 0; i < want.length; i++) {
      const d = jsonDiff(want[i] as JsonValue, got[i] as JsonValue, `${path}[${i}]`);
      if (d !== '') return d;
    }
    return '';
  }
  if (isObject(want)) {
    if (!isObject(got)) return path;
    const keys = [...new Set([...Object.keys(want), ...Object.keys(got)])].sort();
    for (const key of keys) {
      if (!Object.hasOwn(got, key)) return `${path}.${key} is missing`;
      if (!Object.hasOwn(want, key)) return `${path}.${key} is extra`;
      const d = jsonDiff(want[key] as JsonValue, got[key] as JsonValue, `${path}.${key}`);
      if (d !== '') return d;
    }
    return '';
  }
  return want === got ? '' : path;
}
