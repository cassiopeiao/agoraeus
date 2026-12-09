import { Client } from "@colyseus/sdk";

const client = new Client("ws://127.0.0.1:2567");
const room = await client.joinOrCreate("chat");
await new Promise((r) => setTimeout(r, 100));

const input = room.input({ mode: "unreliable", historySize: 3 });
for (let i = 1; i <= 4; i++) {
  input.data.x = i;
  input.data.y = -i;
  input.data.seq = i;
  input.data.label = `u${i}`;
  input.data.power = i + 0.5;
  input.send();
  await new Promise((r) => setTimeout(r, 30));
}
await new Promise((r) => setTimeout(r, 300));
const typed = room.state.messages.map((m) => m.text).filter((t) => t.startsWith("typed:"));
if (typed.length === 0) throw new Error("no unreliable typed inputs received");
if (!typed.every((t) => t.endsWith(":true"))) throw new Error(`not timed: ${JSON.stringify(typed)}`);
if (!typed.some((t) => t === "typed:4.00:-4.00:4:u4:4.50:true")) {
  throw new Error(`missing latest input: ${JSON.stringify(typed)}`);
}
console.log(JSON.stringify({ count: typed.length, last: typed.slice(-4) }));
room.leave();
