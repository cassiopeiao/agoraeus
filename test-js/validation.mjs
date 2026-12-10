import { Client } from "@colyseus/sdk";
const client = new Client("ws://127.0.0.1:2567");
const room = await client.joinOrCreate("chat");
const sleep = (ms) => new Promise(r => setTimeout(r, ms));
let left = null;
room.onLeave((code) => { left = code; });
await sleep(100);
room.send("bad", { value: 1 });
await sleep(400);
if (left !== 4002) {
  throw new Error(`expected close code 4002, got ${left}`);
}
console.log("LEFT", left);
