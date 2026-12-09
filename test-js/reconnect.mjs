import { Client } from "@colyseus/sdk";

const client = new Client("http://127.0.0.1:2567");
const room = await client.joinOrCreate("chat");
await new Promise((r) => setTimeout(r, 300));

const token = room.reconnectionToken;
const sessionId = room.sessionId;
console.log("JOINED", room.roomId, sessionId);

room.connection.transport.ws.close();
await new Promise((r) => setTimeout(r, 600));

const room2 = await client.reconnect(token);
console.log("RECONNECTED", room2.roomId === room.roomId, room2.sessionId === sessionId);
await new Promise((r) => setTimeout(r, 300));
console.log("STATE", JSON.stringify(room2.state));
room2.leave();
process.exit(0);
