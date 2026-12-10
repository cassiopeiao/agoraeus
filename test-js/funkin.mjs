import { Client } from "@colyseus/sdk";

const client = new Client("ws://127.0.0.1:2570");
const room = await client.joinOrCreate("game", {
  name: "Tester",
  protocol: 11,
  hue: 123,
  skin: ["a", "b", "c", "d"],
  skinURL: "https://example.test/skin.png",
});
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const logs = [];
const events = [];
room.onMessage("log", (message) => logs.push(message));
room.onMessage("gameStarted", () => events.push("gameStarted"));
room.onMessage("startSong", () => events.push("startSong"));
room.onMessage("endSong", () => events.push("endSong"));
room.onMessage("checkChart", () => events.push("checkChart"));

await sleep(250);
const me = room.state.players.get(room.sessionId);
if (!me) throw new Error("player missing");
if (me.name !== "Tester") throw new Error(`bad name ${me.name}`);
if (me.hasSong) throw new Error("hasSong should be false before song");
if (room.state.host !== room.sessionId) throw new Error("host not assigned");
if (room.state.isPrivate) throw new Error("lobby should be public");

room.send("chat", "hello funkin");
room.send("setSong", ["week1", "bopeebo", 1, "hash", "", "", ["Easy", "Normal"]]);
await sleep(200);
if (room.state.song !== "bopeebo") throw new Error("song not set");
if (!me.hasSong) throw new Error("hasSong not set");
if (room.state.diffList.length !== 2) throw new Error("difficulty list not set");

room.send("playerReady");
await sleep(200);
if (!me.hasLoaded) throw new Error("hasLoaded not set");
if (!events.includes("startSong")) throw new Error("startSong not received");

room.send("startGame");
await sleep(200);
if (!room.state.isStarted) throw new Error("game not started");
if (!events.includes("gameStarted")) throw new Error("gameStarted not received");

room.send("addScore", 100);
room.send("addMiss");
room.send("addHitJudge", "sick");
await sleep(200);
if (me.score !== 100 || me.misses !== 1 || me.sicks !== 1) {
  throw new Error(`bad stats ${me.score}/${me.misses}/${me.sicks}`);
}

room.send("swapSides");
await sleep(100);
if (me.bfSide !== true) throw new Error("swapSides failed");

room.send("requestEndSong");
await sleep(200);
if (room.state.isStarted) throw new Error("song did not end");
if (!events.includes("endSong")) throw new Error("endSong not received");

if (!logs.some((message) => String(message?.content ?? message).includes("hello funkin"))) {
  throw new Error("chat log missing");
}

console.log(JSON.stringify({
  roomId: room.roomId,
  host: room.state.host,
  name: me.name,
  song: room.state.song,
  score: me.score,
  misses: me.misses,
  sicks: me.sicks,
  bfSide: me.bfSide,
  events,
  logs: logs.length,
}));
await room.leave();
await client.close?.();
