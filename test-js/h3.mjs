import { WebTransport } from '@fails-components/webtransport';
globalThis.WebTransport = WebTransport;
const { Client } = await import('@colyseus/sdk');

const client = new Client('https://127.0.0.1:2568', { protocol: 'h3' });
const room = await client.joinOrCreate('chat');
console.log('joined', room.roomId, room.sessionId);
room.onStateChange((state) => {
  console.log('change keys', Object.keys(state), 'messages', state.messages);
});
room.onMessage('*', (type, message) => console.log('message', type, message));
room.onError((code, message) => console.log('error', code, message));
room.onLeave((code) => console.log('leave', code));
await new Promise((resolve) => setTimeout(resolve, 1200));
console.log('state keys', Object.keys(room.state), 'messages', room.state.messages);
room.send('chat', { text: 'hello-h3' });
await new Promise((resolve) => setTimeout(resolve, 1200));
const messages = Array.from(room.state.messages ?? []);
console.log('after', messages);
room.leave();
await new Promise((resolve) => setTimeout(resolve, 200));
if (!messages.includes('hello-h3')) {
  console.error('H3 message was not broadcast back');
  process.exit(1);
}
process.exit(0);
