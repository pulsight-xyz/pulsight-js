const token = process.env.PULSIGHT_API_TOKEN ?? '';
const mint = '9BB6NFEcjBCtnNLFko2FqVQBq8HHM13kCyYcdQbgpump';

const ws = new WebSocket('wss://stream.pulsight.xyz/');

ws.addEventListener('open', () => {
  ws.send(JSON.stringify({ type: 'auth', token }));
});

ws.addEventListener('message', (event) => {
  const message = JSON.parse(String(event.data));
  switch (message.type) {
    case 'welcome':
      ws.send(JSON.stringify({ type: 'join', id: '1', rooms: [`trades.mint.${mint}`, `price.mint.${mint}`] }));
      break;
    case 'joined':
      for (const refused of message.refused) console.warn(`${refused.room} refused: ${refused.code} ${refused.message}`);
      break;
    case 'event':
      console.log(message.room, message.kind, message.data);
      break;
    case 'gap':
      console.log(`${message.source} lost events between`, message.last, 'and', message.next);
      break;
    case 'error':
      console.error(message.code, message.message);
      break;
  }
});

ws.addEventListener('close', (event) => {
  console.log('closed', event.code, event.reason);
});
