import { Client } from "@colyseus/sdk";

const client = new Client("ws://127.0.0.1:2567");
const room = await client.joinOrCreate("chat");
await new Promise((r) => setTimeout(r, 100));

const input = room.input({ mode: "reliable" });
input.data.x = 3.5;
input.data.y = -2;
input.data.seq = 7;
input.data.label = "alpha";
input.data.power = 9.5;
const seq = input.send();

await new Promise((r) => setTimeout(r, 300));
const typed = room.state.messages.map((m) => m.text).filter((t) => t.startsWith("typed:"));
if (typed.length !== 1 || typed[0] !== "typed:3.50:-2.00:7:alpha:9.50:true") {
  throw new Error(`typed input mismatch: ${JSON.stringify(typed)}`);
}
console.log(JSON.stringify({ seq, typed, hasReflection: !!room.input }));
room.leave();
