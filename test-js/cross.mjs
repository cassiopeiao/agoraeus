import { Client } from "@colyseus/sdk";

const a = new Client("http://127.0.0.1:2567");
const b = new Client("http://127.0.0.1:2568");
const roomA = await a.joinOrCreate("chat", { tag: "owner" });
console.log("A room", roomA.roomId, roomA.sessionId);
roomA.onMessage("*", (type, message) => console.log("A message", type, message));
roomA.onStateChange((state) => console.log("A state", JSON.stringify(state).slice(0, 160)));
const roomB = await b.joinById(roomA.roomId, { tag: "guest" });
console.log("B room", roomB.roomId, roomB.sessionId, "sameRoom", roomB.roomId === roomA.roomId);
roomB.onMessage("*", (type, message) => console.log("B message", type, message));
roomB.onStateChange((state) => console.log("B state", JSON.stringify(state).slice(0, 160)));
await roomB.send("chat", { text: "cross-process hello" });
await new Promise((r) => setTimeout(r, 800));
console.log("B final", JSON.stringify(roomB.state).slice(0, 300));
roomB.leave();
roomA.leave();
await new Promise((r) => setTimeout(r, 100));
