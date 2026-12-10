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
  if (room.state.meta.note !== "") throw new Error("meta.note mismatch");
  if (room.state.person.name !== "spectator") throw new Error("person.name mismatch");
  if (room.state.player.name !== "inherited") throw new Error("inherited player.name mismatch");
  if (room.state.player.ping !== 8) throw new Error("inherited player.ping mismatch");
  if (room.state.player.score !== 42) throw new Error("player.score mismatch");
  const castAlice = room.state.cast.get("alice");
  const castBob = room.state.cast.get("bob");
  if (castAlice.name !== "alice" || castAlice.ping !== 4)
    throw new Error("heterogeneous map base value mismatch");
  if (castBob.name !== "bob" || castBob.score !== 99)
    throw new Error("heterogeneous map subclass value mismatch");
  const response = await room.request("echo", { text: "request" });
  console.log("RESPONSE", JSON.stringify(response));
  console.log('FINAL', JSON.stringify(room.state.toJSON()));
  room.leave();
  process.exit(0);
} catch (error) {
  console.error('FAIL', error);
  process.exit(1);
}
