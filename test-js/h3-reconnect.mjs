import { WebTransport } from '@fails-components/webtransport';
globalThis.WebTransport = WebTransport;
const { Client } = await import('@colyseus/sdk');

const client = new Client('https://127.0.0.1:2568', { protocol: 'h3' });
const room = await client.joinOrCreate('chat');
await new Promise((resolve) => setTimeout(resolve, 1000));
const token = room.reconnectionToken;
console.log('token', token);
// Simulate an abnormal drop, not a consented leave: the server must keep the
// reserved seat and accept the reconnection token.
room.connection.close(4000, "drop");
await new Promise((resolve) => setTimeout(resolve, 1500));

const reconnected = await client.reconnect(token);
console.log('reconnected', reconnected.roomId, reconnected.sessionId);
await new Promise((resolve) => setTimeout(resolve, 500));
console.log('state', Array.from(reconnected.state.messages ?? []));
reconnected.leave();
await new Promise((resolve) => setTimeout(resolve, 200));
process.exit(0);
