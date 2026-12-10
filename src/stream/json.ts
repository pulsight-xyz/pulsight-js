export class JsonNumber {
  readonly text: string;

  constructor(text: string) {
    this.text = text;
  }
}

export type JsonValue = null | boolean | string | JsonNumber | JsonValue[] | JsonObject;

export interface JsonObject {
  [key: string]: JsonValue;
}

export interface JsonMember {
  readonly value: JsonValue;
  readonly start: number;
  readonly end: number;
}

const maxDepth = 256;
const numberPattern = /-?(?:0|[1-9]\d*)(?:\.\d+)?(?:[eE][+-]?\d+)?/y;
const plainChars = /[^"\\\u0000-\u001f]*/y;

class Reader {
  readonly text: string;
  pos = 0;
  depth = 0;

  constructor(text: string) {
    this.text = text;
  }

  fail(what: string): never {
    throw new SyntaxError(`pulsight stream: ${what} at offset ${this.pos} of a JSON message`);
  }

  skip(): void {
    const t = this.text;
    let p = this.pos;
    for (;;) {
      const c = t.charCodeAt(p);
      if (c !== 0x20 && c !== 0x0a && c !== 0x0d && c !== 0x09) break;
      p++;
    }
    this.pos = p;
  }

  expect(c: number, what: string): void {
    this.skip();
    if (this.text.charCodeAt(this.pos) !== c) this.fail(`expected ${what}`);
    this.pos++;
  }

  value(): JsonValue {
    this.skip();
    const c = this.text.charCodeAt(this.pos);
    switch (c) {
      case 0x7b:
        return this.object();
      case 0x5b:
        return this.array();
      case 0x22:
        return this.string();
      case 0x74:
        return this.literal('true', true);
      case 0x66:
        return this.literal('false', false);
      case 0x6e:
        return this.literal('null', null);
      default:
        if (c === 0x2d || (c >= 0x30 && c <= 0x39)) return this.number();
        return this.fail(Number.isNaN(c) ? 'unexpected end' : 'unexpected character');
    }
  }

  literal<T extends boolean | null>(word: string, value: T): T {
    if (!this.text.startsWith(word, this.pos)) this.fail(`expected ${word}`);
    this.pos += word.length;
    return value;
  }

  number(): JsonNumber {
    numberPattern.lastIndex = this.pos;
    const m = numberPattern.exec(this.text);
    if (m === null) this.fail('malformed number');
    this.pos += m[0].length;
    return new JsonNumber(m[0]);
  }

  string(): string {
    const t = this.text;
    this.pos++;
    let out = '';
    for (;;) {
      plainChars.lastIndex = this.pos;
      const run = plainChars.exec(t);
      if (run !== null && run[0].length > 0) {
        out += run[0];
        this.pos += run[0].length;
      }
      const c = t.charCodeAt(this.pos);
      if (c === 0x22) {
        this.pos++;
        return out;
      }
      if (c !== 0x5c) this.fail(Number.isNaN(c) ? 'unterminated string' : 'control character in a string');
      out += this.escape();
    }
  }

  escape(): string {
    const t = this.text;
    const c = t.charCodeAt(this.pos + 1);
    this.pos += 2;
    switch (c) {
      case 0x22:
        return '"';
      case 0x5c:
        return '\\';
      case 0x2f:
        return '/';
      case 0x62:
        return '\b';
      case 0x66:
        return '\f';
      case 0x6e:
        return '\n';
      case 0x72:
        return '\r';
      case 0x74:
        return '\t';
      case 0x75: {
        const hex = t.slice(this.pos, this.pos + 4);
        if (!/^[0-9a-fA-F]{4}$/.test(hex)) this.fail('malformed unicode escape');
        this.pos += 4;
        return String.fromCharCode(Number.parseInt(hex, 16));
      }
      default:
        this.pos -= 2;
        return this.fail('malformed escape');
    }
  }

  enter(): void {
    if (++this.depth > maxDepth) this.fail('nesting too deep');
  }

  array(): JsonValue[] {
    this.enter();
    this.pos++;
    const out: JsonValue[] = [];
    this.skip();
    if (this.text.charCodeAt(this.pos) === 0x5d) {
      this.pos++;
      this.depth--;
      return out;
    }
    for (;;) {
      out.push(this.value());
      this.skip();
      const c = this.text.charCodeAt(this.pos++);
      if (c === 0x5d) break;
      if (c !== 0x2c) {
        this.pos--;
        this.fail('expected , or ]');
      }
    }
    this.depth--;
    return out;
  }

  members(visit: (key: string, start: number) => void): void {
    this.enter();
    this.pos++;
    this.skip();
    if (this.text.charCodeAt(this.pos) === 0x7d) {
      this.pos++;
      this.depth--;
      return;
    }
    for (;;) {
      this.skip();
      if (this.text.charCodeAt(this.pos) !== 0x22) this.fail('expected a member name');
      const key = this.string();
      this.expect(0x3a, ':');
      this.skip();
      visit(key, this.pos);
      this.skip();
      const c = this.text.charCodeAt(this.pos++);
      if (c === 0x7d) break;
      if (c !== 0x2c) {
        this.pos--;
        this.fail('expected , or }');
      }
    }
    this.depth--;
  }

  object(): JsonObject {
    const out: JsonObject = {};
    this.members((key) => {
      Object.defineProperty(out, key, { value: this.value(), enumerable: true, writable: true, configurable: true });
    });
    return out;
  }

  end(): void {
    this.skip();
    if (this.pos !== this.text.length) this.fail('unexpected data after the value');
  }
}

export function parseJson(text: string): JsonValue {
  const r = new Reader(text);
  const v = r.value();
  r.end();
  return v;
}

export function parseMembers(text: string): Map<string, JsonMember> | null {
  const r = new Reader(text);
  r.skip();
  if (text.charCodeAt(r.pos) !== 0x7b) {
    r.value();
    r.end();
    return null;
  }
  const out = new Map<string, JsonMember>();
  r.members((key, start) => {
    const value = r.value();
    out.set(key, { value, start, end: r.pos });
  });
  r.end();
  return out;
}

export function isObject(v: JsonValue | undefined): v is JsonObject {
  return typeof v === 'object' && v !== null && !Array.isArray(v) && !(v instanceof JsonNumber);
}

export function quote(s: string): string {
  return JSON.stringify(s);
}
