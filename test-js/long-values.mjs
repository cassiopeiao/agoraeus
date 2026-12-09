import { Client } from "@colyseus/sdk";

const client = new Client("ws://127.0.0.1:2567");
const room = await client.joinOrCreate("chat");
await new Promise((r) => setTimeout(r, 100));
const text = "长字符串-" + "x".repeat(300) + "-end";
await room.send("chat", { text });
await new Promise((r) => setTimeout(r, 200));
const last = room.state.messages[room.state.messages.length - 1];
console.log(JSON.stringify({ ok: last.text === text, length: last.text.length }));
room.leave();
