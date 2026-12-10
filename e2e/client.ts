import { createInterface } from 'node:readline';
import { CloseError, dial, type Message, type RoomResult, type Stream } from '../src/stream/index.ts';

interface Command {
  op: string;
  rooms?: string[];
}

function report(r: object): Promise<void> {
  return new Promise((resolve) => process.stdout.write(`${JSON.stringify(r)}\n`, () => resolve()));
}

function outcomes(rooms: RoomResult[]): object[] {
  return rooms.map((r) => ({ room: r.room, joined: r.joined, class: r.class, kind: r.kind, code: r.refusal?.code ?? null }));
}

function described(m: Message): object {
  switch (m.type) {
    case 'event': {
      const at = m.data as { slot?: number; tx_index?: number } | null;
      return {
        type: m.type,
        room: m.room,
        kind: m.kind,
        decoded: m.data !== null,
        timed: m.timing !== null,
        slot: at?.slot ?? null,
        tx_index: at?.tx_index ?? null,
      };
    }
    case 'gap':
      return { type: m.type, source: m.source, last: m.last, next: m.next };
    case 'disconnected':
      return { type: m.type, status: m.cause.status, code: m.cause.code };
    case 'reconnected':
      return {
        type: m.type,
        status: m.cause.status,
        code: m.cause.code,
        attempts: m.attempts,
        connection_id: m.welcome.connection_id,
        rooms: outcomes(m.rooms),
      };
    case 'room_dropped':
      return { type: m.type, room: m.room, code: m.code };
    case 'usage':
      return { type: m.type };
    case 'unknown':
      return { type: m.type, kind: m.frameType };
  }
}

function failure(err: unknown): object {
  if (err instanceof CloseError) return { status: err.status, code: err.code, error: err.message };
  return { error: err instanceof Error ? err.message : String(err) };
}

async function pump(stream: Stream): Promise<void> {
  try {
    for await (const m of stream) await report({ op: 'message', ...described(m) });
  } catch (err) {
    await report({ op: 'ended', ...failure(err) });
  }
}

async function run(url: string, token: string): Promise<number> {
  let stream: Stream;
  try {
    stream = await dial(token, { url, timing: true });
  } catch (err) {
    await report({ op: 'ended', ...failure(err) });
    return 1;
  }
  const w = stream.welcome();
  await report({ op: 'welcome', connection_id: w.connection_id, max_rooms: w.limits.max_rooms, timing: w.timing, compression: w.compression });
  const reading = pump(stream);
  for await (const line of createInterface({ input: process.stdin })) {
    const cmd = JSON.parse(line) as Command;
    try {
      switch (cmd.op) {
        case 'join':
          await report({ op: 'joined', rooms: outcomes(await stream.join(cmd.rooms ?? [])) });
          break;
        case 'leave':
          await stream.leave(cmd.rooms ?? []);
          await report({ op: 'left' });
          break;
        case 'clock': {
          const off = stream.clockOffset();
          await report({ op: 'clock', offset_ms: off?.offsetMs ?? null, uncertainty_ms: off?.uncertaintyMs ?? null });
          break;
        }
        case 'close':
          await stream.close();
          await reading;
          await report({ op: 'closed' });
          return 0;
        default:
          await report({ op: 'error', error: `unknown command ${JSON.stringify(cmd.op)}` });
      }
    } catch (err) {
      await report({ op: 'error', ...failure(err) });
    }
  }
  await stream.close();
  return 0;
}

const url = process.env.PULSIGHT_STREAM_URL;
const token = process.env.PULSIGHT_API_TOKEN;
if (url === undefined || token === undefined) {
  process.stderr.write('PULSIGHT_STREAM_URL and PULSIGHT_API_TOKEN must be set\n');
  process.exit(2);
}
process.exit(await run(url, token));
