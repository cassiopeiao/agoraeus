import { Client } from '@colyseus/sdk';

const client = new Client('ws://127.0.0.1:2567');
try {
  const room = await client.joinOrCreate('chat');
  console.log('JOINED', room.sessionId, room.roomId);
  console.log('STATE', JSON.stringify(room.state.toJSON()));
  room.onStateChange((state) => {
    console.log('CHANGE', JSON.stringify(state.toJSON()));
  });
  await room.send('chat', { text: 'hello from js – 你好 🚀' });
  await new Promise((resolve) => setTimeout(resolve, 700));
  if (room.state.meta.title !== "agoraeus") throw new Error("meta.title mismatch");
  if (room.state.meta.ratio !== 1.5) throw new Error("meta.ratio mismatch");
  if (room.state.meta.small !== 2.5) throw new Error("meta.small mismatch");
  const response = await room.request("echo", { text: "request" });
  console.log("RESPONSE", JSON.stringify(response));
  console.log('FINAL', JSON.stringify(room.state.toJSON()));
  room.leave();
  process.exit(0);
} catch (error) {
  console.error('FAIL', error);
  process.exit(1);
}
