# Funkin lobby example

This example ports the room layer of
[Funkin-Online-Server](https://github.com/Just-Funkin/Funkin-Online-Server)
to agoraeus. It deliberately does **not** include Express, Prisma/MongoDB,
JWT/Discord, email, static frontend, or the HTTP API.

## What is ported

- `RoomState`, `Person`, `Player extends Person`, `ColorArray` with the same
  wire field names as the Colyseus schema.
- Lobby join/leave, host selection, reconnection window, spectators after a
  game starts.
- Chat, song/stage voting, ready/loaded flow, start/end song.
- Score, misses, hit judgements, side swapping, health updates.
- Gameplay settings, skins, arrow colours, note-skin metadata.
- Game modes and host toggles: private, network-only, anarchy, team, royal,
  hide-GF, skins, win condition, lobby resize.
- `strumPlay` / `charPlay` / `noteHit` / `noteMiss` broadcast relay,
  `custom` / `customTo`, ping/pong.
- Colyseus 0.18 async lifecycle hooks and `RoomContext`
  (`broadcast`, `send_to`, timers, max clients, metadata).

## Run

```bash
cargo run -p agoraeus-funkin-example
```

The server listens on `0.0.0.0:2570` by default; override with `PORT`.

## Official SDK check

With the example server running:

```bash
cd test-js
npm install
node funkin.mjs
```

The script joins with protocol `11`, checks the schema fields, sets a song,
starts the game, posts score/miss/judgement updates, swaps sides and ends the
song.

## Not ported

- HTTP/Express routes and the website.
- Database/JWT/Discord/email/auth providers.
- IP-based room limits and the external `ip-api.com` lookup.
- The NetworkRoom registration flow and network-token verification.
