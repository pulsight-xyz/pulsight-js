import { BufferOverflowError, CloseError, dial } from '@pulsight-xyz/sdk/stream';

const token = process.env.PULSIGHT_API_TOKEN ?? '';
const mint = '9BB6NFEcjBCtnNLFko2FqVQBq8HHM13kCyYcdQbgpump';

const stream = await dial(token);
for (const r of await stream.join([`trades.mint.${mint}`, `price.mint.${mint}`])) {
  if (!r.joined) console.warn(`${r.room} refused: ${r.refusal?.code} ${r.refusal?.message}`);
}

try {
  for await (const m of stream) {
    switch (m.type) {
      case 'event':
        if (m.kind === 'trade' && m.data !== null) console.log(m.room, m.data.signature, m.data.kind, m.data.qty);
        break;
      case 'gap':
        console.log(`${m.source} lost events between`, m.last, 'and', m.next, `: backfill ${m.rooms.join(', ')} from REST`);
        break;
      case 'disconnected':
        console.log(`disconnected by ${m.cause.message}: the rooms are stale until the stream reconnects`);
        break;
      case 'reconnected':
        console.log(`reconnected after ${m.cause.message}:`, m.rooms.map((r) => `${r.room} ${r.joined ? 'joined' : 'refused'}`));
        break;
    }
  }
} catch (err) {
  if (err instanceof CloseError) console.error(err.status, err.code, err.message);
  else if (err instanceof BufferOverflowError) console.error(`fell more than ${err.capacity} messages behind`);
  else throw err;
}
