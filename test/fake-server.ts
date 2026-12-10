import { createHash, randomBytes } from 'node:crypto';
import { createServer, STATUS_CODES, type IncomingHttpHeaders, type Server } from 'node:http';
import type { AddressInfo, Socket } from 'node:net';
import { goldenNamed, loadGolden } from './golden.ts';

export const testTimeout = 5_000;

const guid = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';

export interface ClientMsg {
  type: string;
  id?: string;
  rooms?: string[];
  t0_us?: number;
  token?: string;
}

export class TimeoutError extends Error {}

export function within<T>(promise: Promise<T>, ms: number, what: string): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  const timeout = new Promise<never>((_, reject) => {
    timer = setTimeout(() => reject(new TimeoutError(`timed out after ${ms} ms waiting for ${what}`)), ms);
  });
  return Promise.race([promise, timeout]).finally(() => clearTimeout(timer));
}

class Queue<T> {
  #items: T[] = [];
  #waiters: Array<(item: T) => void> = [];

  push(item: T): void {
    const waiter = this.#waiters.shift();
    if (waiter !== undefined) waiter(item);
    else this.#items.push(item);
  }

  take(): Promise<T> {
    const item = this.#items.shift();
    if (item !== undefined) return Promise.resolve(item);
    return new Promise((resolve) => this.#waiters.push(resolve));
  }

  get size(): number {
    return this.#items.length;
  }
}

export class FakeConn {
  readonly headers: IncomingHttpHeaders;
  readonly path: string;
  readonly query: URLSearchParams;
  readonly received: string[] = [];
  auth: ClientMsg | null = null;
  readonly #socket: Socket;
  readonly #in = new Queue<string | null>();
  #buffer = Buffer.alloc(0);
  #fragments: Buffer[] = [];
  #closeSent = false;
  #clientClose: number | null = null;
  readonly #gone: Promise<number>;
  #markGone!: (code: number) => void;
  readonly #pongs = new Map<string, () => void>();
  readonly #authed: Promise<void>;
  #markAuthed!: () => void;

  constructor(socket: Socket, headers: IncomingHttpHeaders, url: string) {
    this.#socket = socket;
    this.headers = headers;
    const parsed = new URL(url, 'http://fake');
    this.path = parsed.pathname;
    this.query = parsed.searchParams;
    this.#gone = new Promise((resolve) => {
      this.#markGone = resolve;
    });
    this.#authed = new Promise((resolve) => {
      this.#markAuthed = resolve;
    });
    socket.on('data', (chunk: Buffer) => this.#read(chunk));
    socket.on('close', () => {
      this.#markGone(this.#clientClose ?? 1006);
      this.#in.push(null);
    });
    socket.on('error', () => undefined);
  }

  authed(): Promise<void> {
    return this.#authed;
  }

  feed(head: Buffer): void {
    if (head.length > 0) this.#read(head);
  }

  #read(chunk: Buffer): void {
    this.#buffer = Buffer.concat([this.#buffer, chunk]);
    for (;;) {
      const frame = this.#nextFrame();
      if (frame === null) return;
      this.#onFrame(frame.fin, frame.opcode, frame.payload);
    }
  }

  #nextFrame(): { fin: boolean; opcode: number; payload: Buffer } | null {
    const b = this.#buffer;
    if (b.length < 2) return null;
    const fin = ((b[0] as number) & 0x80) !== 0;
    const opcode = (b[0] as number) & 0x0f;
    const masked = ((b[1] as number) & 0x80) !== 0;
    let len = (b[1] as number) & 0x7f;
    let offset = 2;
    if (len === 126) {
      if (b.length < 4) return null;
      len = b.readUInt16BE(2);
      offset = 4;
    } else if (len === 127) {
      if (b.length < 10) return null;
      len = Number(b.readBigUInt64BE(2));
      offset = 10;
    }
    const maskBytes = masked ? 4 : 0;
    if (b.length < offset + maskBytes + len) return null;
    const mask = masked ? b.subarray(offset, offset + 4) : null;
    const payload = Buffer.from(b.subarray(offset + maskBytes, offset + maskBytes + len));
    if (mask !== null) for (let i = 0; i < payload.length; i++) payload[i] = (payload[i] as number) ^ (mask[i % 4] as number);
    this.#buffer = b.subarray(offset + maskBytes + len);
    return { fin, opcode, payload };
  }

  #onFrame(fin: boolean, opcode: number, payload: Buffer): void {
    switch (opcode) {
      case 0x0:
      case 0x1:
      case 0x2:
        this.#fragments.push(payload);
        if (fin) {
          const text = Buffer.concat(this.#fragments).toString('utf8');
          this.#fragments = [];
          this.#onText(text);
        }
        return;
      case 0x8: {
        this.#clientClose = payload.length >= 2 ? payload.readUInt16BE(0) : 1005;
        if (!this.#closeSent) {
          this.#closeSent = true;
          this.#write(0x8, payload.subarray(0, 2));
        }
        this.#socket.end();
        return;
      }
      case 0x9:
        this.#write(0xa, payload);
        return;
      case 0xa: {
        const key = payload.toString('hex');
        this.#pongs.get(key)?.();
        this.#pongs.delete(key);
        return;
      }
    }
  }

  #onText(text: string): void {
    this.received.push(text);
    if (this.auth === null) {
      this.auth = JSON.parse(text) as ClientMsg;
      this.#markAuthed();
      return;
    }
    this.#in.push(text);
  }

  #write(opcode: number, payload: Buffer): void {
    if (this.#socket.destroyed) return;
    let head: Buffer;
    if (payload.length < 126) {
      head = Buffer.from([0x80 | opcode, payload.length]);
    } else if (payload.length < 65536) {
      head = Buffer.alloc(4);
      head[0] = 0x80 | opcode;
      head[1] = 126;
      head.writeUInt16BE(payload.length, 2);
    } else {
      head = Buffer.alloc(10);
      head[0] = 0x80 | opcode;
      head[1] = 127;
      head.writeBigUInt64BE(BigInt(payload.length), 2);
    }
    this.#socket.write(Buffer.concat([head, payload]));
  }

  send(frame: string): void {
    this.#write(0x1, Buffer.from(frame, 'utf8'));
  }

  async expect(type: string): Promise<ClientMsg> {
    const text = await within(this.#in.take(), testTimeout, `a ${type}`);
    if (text === null) throw new Error(`the client closed while a ${type} was expected`);
    const m = JSON.parse(text) as ClientMsg;
    if (m.type !== type) throw new Error(`got ${text}, want a ${type}`);
    return m;
  }

  pending(): number {
    return this.#in.size;
  }

  closeWith(code: number, reason: string): void {
    if (this.#closeSent) return;
    this.#closeSent = true;
    const payload = Buffer.alloc(2 + Buffer.byteLength(reason));
    payload.writeUInt16BE(code, 0);
    payload.write(reason, 2, 'utf8');
    this.#write(0x8, payload);
    setTimeout(() => this.#socket.destroy(), testTimeout).unref();
  }

  closeAsGolden(name: string): void {
    const g = loadGolden().find((f) => f.name === name);
    if (g === undefined || g.close === null) throw new Error(`no golden close is named ${name}`);
    if (g.frame !== '') this.send(g.frame);
    this.closeWith(g.close.code, g.close.reason);
  }

  sendGolden(name: string): void {
    this.send(goldenNamed(name));
  }

  drop(): void {
    this.#socket.destroy();
  }

  ping(): Promise<void> {
    const payload = randomBytes(8);
    const answered = new Promise<void>((resolve) => this.#pongs.set(payload.toString('hex'), resolve));
    this.#write(0x9, payload);
    return answered;
  }

  closeStatus(): Promise<number> {
    return within(this.#gone, testTimeout, 'the client to close the connection');
  }

  isGone(): Promise<number> {
    return this.#gone;
  }
}

export class FakeServer {
  readonly url: string;
  attempts = 0;
  readonly #server: Server;
  readonly #conns = new Queue<FakeConn>();
  readonly #all: FakeConn[] = [];
  readonly #sockets = new Set<Socket>();

  private constructor(server: Server, url: string) {
    this.#server = server;
    this.url = url;
  }

  static async start(refuse?: (attempt: number) => number): Promise<FakeServer> {
    const server = createServer((_, res) => {
      res.writeHead(426);
      res.end();
    });
    await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
    const { port } = server.address() as AddressInfo;
    const fs = new FakeServer(server, `ws://127.0.0.1:${port}/`);
    server.on('upgrade', (req, socket: Socket, head: Buffer) => fs.#upgrade(req.headers, req.url ?? '/', socket, head, refuse));
    return fs;
  }

  #upgrade(headers: IncomingHttpHeaders, url: string, socket: Socket, head: Buffer, refuse?: (attempt: number) => number): void {
    this.#sockets.add(socket);
    socket.on('close', () => this.#sockets.delete(socket));
    const attempt = ++this.attempts;
    const status = refuse?.(attempt) ?? 0;
    if (status !== 0) {
      socket.end(`HTTP/1.1 ${status} ${STATUS_CODES[status] ?? ''}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n`);
      return;
    }
    const key = String(headers['sec-websocket-key'] ?? '');
    const accept = createHash('sha1').update(key + guid).digest('base64');
    socket.write(
      `HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ${accept}\r\n\r\n`,
    );
    const conn = new FakeConn(socket, headers, url);
    this.#all.push(conn);
    conn.feed(head);
    void conn.authed().then(() => this.#conns.push(conn));
  }

  accept(): Promise<FakeConn> {
    return within(this.#conns.take(), testTimeout, 'the client to connect');
  }

  async close(): Promise<void> {
    for (const socket of this.#sockets) socket.destroy();
    await new Promise<void>((resolve) => this.#server.close(() => resolve()));
  }
}
