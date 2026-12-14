# agoraeus

A Rust rewrite of the [Colyseus](https://colyseus.io/) authoritative room server, built on
[axum](https://github.com/tokio-rs/axum) and Tokio.

The goal is wire compatibility with existing Colyseus clients: the official JavaScript SDK
(`@colyseus/sdk` 0.18.x) can join, receive state, send messages, make requests, and reconnect
against an `agoraeus` server without a custom client patch.

> Status: usable prototype. The core join / state / patch / message / request / reconnect /
> typed input / Redis matchmaking paths are implemented and verified against the official JS
> client. Input frames include TIMED stamp parsing and a bounded replay buffer; legacy
> `ROOM_DATA_SCHEMA` messages can be auto-decoded, including nested schemas and primitive
> collections, when a room registers their schema. The remaining gaps are some higher-level
> Colyseus room APIs.

## Why

The Node.js Colyseus server runs room logic on a single event-loop thread. `agoraeus` runs every
room in its own Tokio task, so independent rooms can use multiple CPU cores. Room state is
owned by its task and mutated only through an mpsc command queue; the matchmaker and transport
layer share only concurrent maps and atomic counters.

## Workspace

| Crate | Purpose |
| --- | --- |
| `agoraeus-schema` | Colyseus Schema v5-compatible reflection, collections, full-state and patch encoder |
| `agoraeus-derive` | `#[derive(Schema)]` |
| `agoraeus-protocol` | Protocol bytes, msgpack (including msgpackr record extensions), frame parsing |
| `agoraeus-core` | `Room` trait, per-room actor, seat reservations, matchmaking |
| `agoraeus-axum` | axum HTTP + WebSocket transport and `Server` |
| `agoraeus-client` | Native Rust client |
| `agoraeus-h3-axum` | HTTPS + WebTransport transport (H3) |
| `agoraeus` | Re-exports the runtime, schema, protocol and client crates |
| `examples/chat` | Small chat room used by the JS compatibility tests |
| `examples/embedded` | Mounts the game router inside an existing axum application |
| `examples/funkin` | Funkin-Online-Server lobby/game room port (no HTTP or database layer) |

## Using `agoraeus`

```toml
[dependencies]
agoraeus = "0.1.1" # axum transport enabled by default
```

```rust
use agoraeus::axum::Server;
use agoraeus::core::{Client, Room, Value};
use agoraeus::schema::{ArraySchema, Schema};
```

The crate exposes `agoraeus::core`, `agoraeus::schema`, `agoraeus::protocol`,
`agoraeus::client`, and, with the default `axum` feature, `agoraeus::axum`.
`agoraeus::prelude::*` re-exports the common traits and types.

To use the runtime without an HTTP server:

```toml
agoraeus = { version = "0.1.1", default-features = false }
```

Enable Redis matchmaking with:

```toml
agoraeus = { version = "0.1.1", features = ["axum", "redis"] }
```

Enable HTTP/3 and WebTransport with:

```toml
agoraeus = { version = "0.1.1", features = ["h3"] }
```

## HTTP/3 and WebTransport

`agoraeus-h3-axum` serves the matchmaking API over HTTPS and room traffic over
WebTransport on one QUIC socket, using the official `h3-axum` crate. The
`H3Server` API mirrors `Server`:

```rust,no_run
use agoraeus::h3::H3Server;

# async fn run(chat: impl agoraeus::core::RoomFactory + 'static) -> Result<(), Box<dyn std::error::Error>> {
let server = H3Server::new()?;
server.define("chat", chat);
server.listen("0.0.0.0:2568".parse()?).await?;
# Ok(())
# }
```

The generated certificate is a short-lived local leaf certificate. Its
fingerprint is returned in the seat reservation so browsers and the official
`@colyseus/sdk` H3 transport can pin it with `serverCertificateHashes`.
For the HTTPS matchmake request itself, a client that does not trust the local
certificate must use its own TLS agent; browser same-origin requests work when
the page is served over the same certificate.

Use a real certificate chain when the HTTPS endpoint has a trusted hostname:

```rust,no_run
use agoraeus::h3::H3Server;

# async fn run() -> Result<(), Box<dyn std::error::Error>> {
let server = H3Server::from_pem_file("fullchain.pem", "privkey.pem")?;
server.listen("0.0.0.0:2568".parse()?).await?;
# Ok(())
# }
```

`listen_with_shutdown(addr, future)` stops both the HTTPS and HTTP/3 listeners
when the future completes.

## Quick start

Lifecycle hooks are plain `async fn` methods.

```rust
use agoraeus::axum::Server;
use agoraeus::core::{Client, JoinError, MessageType, Room};
use agoraeus::schema::{ArraySchema, Schema};
use agoraeus::protocol::msgpack::Value;

#[derive(Schema, Clone)]
struct Message {
    author: String,
    text: String,
}

#[derive(Schema)]
struct ChatState {
    messages: ArraySchema<Message>,
}

struct ChatRoom {
    state: ChatState,
}

impl ChatRoom {
    fn new() -> Self {
        Self { state: ChatState { messages: ArraySchema::new() } }
    }
}

impl Room for ChatRoom {
    fn state(&mut self) -> &mut dyn Schema {
        &mut self.state
    }

    async fn on_join(&mut self, client: &Client, _options: &Value, _auth: &Value) -> Result<(), JoinError> {
        self.state.messages.push(Message {
            author: "server".into(),
            text: format!("{} joined", client.session_id),
        });
        Ok(())
    }

    async fn on_message(&mut self, client: &Client, kind: &MessageType, data: &Value) {
        if kind == &MessageType::String("chat".into()) {
            if let Some(text) = data.get("text").and_then(Value::as_str) {
                self.state.messages.push(Message {
                    author: client.session_id.clone(),
                    text: text.to_string(),
                });
            }
        }
    }
}

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let server = Server::new();
    server.define("chat", || Box::new(ChatRoom::new()));
    server.listen("0.0.0.0:2567").await
}
```

### Mounting into an existing axum application

`Server` does not have to own the HTTP listener. Build the router with `router()` and merge or
nest it into the application's existing `Router`:

```rust
use axum::{routing::get, Router};
use agoraeus::axum::Server;

let game = Server::new();
game.define("chat", || Box::new(ChatRoom::new()));

let app = Router::new()
    .route("/api/health", get(|| async { "ok" }))
    .nest("/game", game.router());

let listener = tokio::net::TcpListener::bind("0.0.0.0:3000").await?;
axum::serve(listener, app).await?;

game.shutdown().await;
```

The returned router is generic over the outer application state, so it can be merged into either
`Router<()>` or a stateful `Router<AppState>` (call `merge`/`nest` before or after `with_state`).
It does not install a CORS layer. Use `server.router_with_cors()` for the standalone behavior, or
apply the application's own `CorsLayer` around the merged app.
`ConnectInfo<SocketAddr>` is optional for merged routers; the peer address is used when the outer
application is served with `into_make_service_with_connect_info`, otherwise the auth context falls
back to headers such as `x-forwarded-for` and `x-real-ip`. The auth context also exposes the
request headers as `auth["headers"]`, so `onAuth` can read cookies or custom headers.

Prefer nesting under a prefix: the WebSocket route is `/{processId}/{roomId}`, which is broad
enough to collide with unrelated two-segment routes at the application root.

The HTTP surface is compatible with the Colyseus SDK:

- `POST /matchmake/{method}/{roomName}` for `joinOrCreate`, `create`, `join`, `joinById`, `reconnect`
- `GET /{processId}/{roomId}?sessionId=...&reconnectionToken=...` for the WebSocket upgrade
- `GET /rooms` for a JSON room listing (local + Redis-advertised rooms); supports
  `?name=...&locked=true|false&private=true|false&unlisted=true` filters;
  `unlisted=true` returns only unlisted rooms (omitted by default)
- `GET /rooms/{roomName}` for the same listing filtered to one room name

## Room lifecycle and concurrency

Each room runs in its own Tokio task. The task owns the only `&mut Room`, so state mutations never
need a lock, and commands are serialized by the room's mpsc queue.

`on_create`, `on_auth`, `on_join`, `on_drop`, `on_reconnect`, `on_leave`,
`on_before_patch`, and `on_dispose` are `async fn` methods, matching Colyseus'
lifecycle model. The actor awaits each hook before processing the next command for that room, so a
slow hook delays that room's queue; other rooms keep running. `on_message`, `on_message_bytes`,
and `on_request` are also async; the actor still processes one command at a time, so handler code
can await database/HTTP work without interleaving with other commands for the same room.
`Room::on_message_sync` runs before the async `on_message`; if it returns `true` the async message hook is skipped, which is useful for cheap hot-path commands. `Room::validate_message` also runs before `on_message`; returning `Err` closes that client with
`WITH_ERROR` (4002), mirroring Colyseus message validators. `on_update` remains synchronous and runs
on the patch tick. `on_dispose` runs once when the room
task stops. Inside hooks, `Client` exposes `session_id`, `auth`, and `reconnection_token`, matching
the commonly used Colyseus client fields.

A dropped client is retained for 30 seconds by default. Override
`Room::allow_reconnection(&self, client, consented)` to return a different window, or `None` to
release the seat immediately. `on_drop(&client, code)` runs right away and receives the
WebSocket close code when one was sent; `on_leave` runs only after the
reconnection window expires, or immediately when `allow_reconnection` returns `None`. A consented
`LEAVE_ROOM` is never reconnectable. Panics in
`on_message`, `on_message_bytes`, `on_update`, and the async lifecycle hooks are caught and
dispatched to `Room::on_uncaught_exception`; the room task keeps running. An `on_create` panic
aborts room creation with `APPLICATION_ERROR` (526), and an `on_dispose` panic is logged.

`Room::set_control` receives a shared `RoomControl` before `on_create`. Rooms can call
`control.lock()`, `control.set_private(true)`, `control.set_unlisted(true)`, and
`control.set_metadata(serde_json::json!({ ... }))`. The same helpers are available directly on
`RoomContext` (`context.lock()`, `context.set_metadata(...)`) for code that already stores the
context. The flags are reflected in `GET /rooms` and in
cross-process `roomcaches` listings; locked/private rooms are skipped by `joinOrCreate` and `join`.
`joinById` rejects a locked or full room with `522` (`MATCHMAKE_INVALID_ROOM_ID`), matching
Colyseus' room-level checks.

### Broadcasting and connected clients

Store the `RoomContext` passed to `Room::set_context` before `on_create`. It exposes `room_id()`,
`room_name()`, `clients()`, `broadcast*`, `send_to*`, timers, and the room-control helpers:

```rust
struct ChatRoom {
    state: ChatState,
    context: Option<RoomContext>,
}

impl Room for ChatRoom {
    fn set_context(&mut self, context: RoomContext) {
        self.context = Some(context);
    }

    async fn on_message(&mut self, client: &Client, _kind: &MessageType, _data: &Value) {
        if let Some(context) = &self.context {
            context.broadcast_except(
                &client.session_id,
                "system",
                Value::Str(format!("{} sent a message", client.session_id)),
            );
        }
    }
}
```

`RoomContext` provides `broadcast`, `broadcast_empty` (no payload bytes), `broadcast_except`,
`broadcast_after_patch` (the Colyseus `afterNextPatch` option), and a `clients()` snapshot with
`session_id` and `auth` for every connected client. Broadcasts issued during `on_join` are queued
until the client acknowledgement and the first full state, so a joining client receives them in
the same order as the official SDK. It also exposes `set_max_clients` for runtime capacity
changes and `set_auto_dispose(false)` for persistent rooms that should not be swept when empty.
Rooms are unlimited by default, like Colyseus' `maxClients = Infinity`; override `max_clients()`
or call `set_max_clients` to cap them.
`set_timeout(delay, id)` and `set_interval(period, id)` schedule `Room::on_timer(id)`, which is
useful for heartbeat/ping timers; `clear_timeout(id)` / `clear_interval(id)` cancel them.
`Client::error(code, message)` sends a Colyseus `ERROR` frame
without closing the connection, and `Client::leave()` performs a consented close.

`context.send_to(&client, "type", None, true)` sends to a single client and can defer the frame
until after the next state patch, matching `client.send(..., { afterNextPatch: true })`.
`context.send_to_session(...)` is the same API for a session id from `context.clients()`, and
`context.disconnect()` disposes the room and closes its connections (`this.disconnect()`).

With the `redis` feature, `RoomContext::presence()` exposes the shared Redis backend
(`hget`/`hset`/`hgetall`/`hdel`, `sadd`/`srem`/`smembers`/`sismember`/`scard`,
`del`/`exists`/`incr`/`decr`/`expire`/`set_ex`) for presence and per-IP limits.

`Server::create_room(name, options).await` creates a persistent room without reserving a seat;
use it from start-up code for rooms that must exist before the first client joins. A room may
override its generated id during `onCreate` with `context.set_room_id("CUSTOM")`; the custom id
is used for `/rooms`, listings, and the WebSocket endpoint.

## Schema support

`#[derive(Schema)]` supports primitives, nested schema references, `ArraySchema<T>`, `Vec<T>`,
`MapSchema<T>`, `SetSchema<T>`, and `CollectionSchema<T>`. For polymorphic collections use
`SchemaMap<Base>` / `SchemaArray<Base>`; they store any subclass and write the actual `TYPE_ID` on
the wire, matching `MapSchema<Base>` with subclass values. `Option<String>` is supported for
nullable string fields and encodes as an empty string on the wire, matching schema 5. Field names
and types are exposed to the client through the reflection handshake, so the official SDK constructs
the same classes it would for a TypeScript room.

Schema inheritance follows Colyseus' class inheritance. Use `#[agoraeus(extends = Base)]` and a
parent field marked with `#[agoraeus(parent)]`:

```rust
#[derive(Schema)]
struct Person {
    name: String,
    ping: u16,
}

#[derive(Schema)]
#[agoraeus(extends = Person)]
struct Player {
    #[agoraeus(parent)]
    person: Person,
    score: u32,
}
```

The derive exposes the combined field list, delegates base fields to `person`, and implements
`Deref`/`DerefMut` to `Person`. Reflection writes `extendsId` and only the child's own fields, so
the official SDK reconstructs `Player extends Person` and applies inherited fields correctly.

State changes are sent as `ROOM_STATE_PATCH`; newly joined clients still receive a full
`ROOM_STATE`. Reference ids are stable for the lifetime of a room and never reused, so the
client's persistent decoder keeps object identity across patches. Primitive changes and nested
schema changes are emitted as field operations; array/Set appends are emitted as `ADD`; array
edits/removals and Map deletions/reordering fall back to `CLEAR` + full collection contents,
which is correct but conservative. A full-state resync remains the fallback whenever a patch
cannot be represented safely.

## Input interpolation

`InputFrame` carries `seq`, `render_time`, and `reckon_time`. `InputBuffer` exposes
`replay_at(render_time)`, `replay_from(seq)`, and `interpolate(render_time)`. Interpolation lerps
numeric fields between the two frames bracketing the render time and snaps booleans/strings to the
nearest frame, which is enough for client-side prediction reconciliation without a fixed physics
dependency.

## Rust client

```rust
use agoraeus::client::{Client, RoomEvent};
use agoraeus::protocol::msgpack::Value;

let client = Client::new("http://127.0.0.1:2567");
let mut room = client.join_or_create("chat", Value::Map(Vec::new())).await?;
room.send("chat", &Value::Map(vec![
    (Value::Str("text".into()), Value::Str("hello".into())),
])).await?;

while let Some(event) = room.next_event().await? {
    match event {
        RoomEvent::State(bytes) => { /* full state body */ }
        RoomEvent::Patch(bytes) => { /* incremental ROOM_STATE_PATCH body */ }
        RoomEvent::Message { .. } => {}
        _ => {}
    }
}
```

`Client::reconnect("roomId:reconnectionToken")` reconnects an existing seat.

The Rust client exposes raw state bodies. `Room::state` keeps the most recent **full** state;
incremental `RoomEvent::Patch` frames are delivered to the application and are not applied by the
client itself yet.

## Redis multi-process matchmaking

Multi-process matchmaking is optional and enabled by the `redis` feature on `agoraeus`
(together with `axum`). All processes must share the same Redis instance and register the
same room handlers.

```rust
let server = Server::with_redis(
    "redis://127.0.0.1/",
    Some("game-a.example.com:2567".into()), // public address of this process
).await?;
server.define("chat", || Box::new(ChatRoom::new()));
server.listen("0.0.0.0:2567").await
```

The example server reads `REDIS_URL`, `PORT`, and `PUBLIC_ADDRESS`:

```bash
REDIS_URL=redis://127.0.0.1/ PORT=2567 PUBLIC_ADDRESS=127.0.0.1:2567 target/debug/chat &
REDIS_URL=redis://127.0.0.1/ PORT=2568 PUBLIC_ADDRESS=127.0.0.1:2568 target/debug/chat &
```

`PUBLIC_ADDRESS` must be reachable by the clients that will be routed to this process; when it is
not set, the address from the matchmake request is used. Room listings are stored in the
`roomcaches` hash, IPC uses `$<roomId>` / `p:<processId>` / `ipc:<requestId>` pub/sub channels, and
per-process room/CCU counters live in `roomcount`.

Cross-process `joinById` and `reconnect` use an IPC reservation call so the owning process creates
the seat and the caller only receives its `processId` / `publicAddress`. Remote failures preserve
the Colyseus error code (for example `522` for an expired listing).

Call `server.shutdown().await` before process exit to close local rooms and remove this process's
`roomcaches` / `roomcount` entries.

## Funkin lobby example

`examples/funkin` ports the room and schema layer of Funkin-Online-Server to
agoraeus. It keeps the original message names and wire field names, while
leaving Express, Prisma/MongoDB, JWT, Discord and the HTTP API behind. See
[`examples/funkin`](https://github.com/cassiopeiao/agoraeus/tree/main/examples/funkin).

```bash
cargo run -p agoraeus-funkin-example
# in another terminal, with the example on :2570
cd test-js && node funkin.mjs
```

## Compatibility tests

The JS tests use the official `@colyseus/sdk@0.18.10`:

```bash
cd test-js
npm install
npm test            # local official-SDK compatibility suite

# With two chat processes (2567/2568) and Redis running:
CROSS=1 npm test    # adds cross-process join/reconnect

# With the H3 example on 2568 (self-signed HTTPS):
NODE_TLS_REJECT_UNAUTHORIZED=0 npm run test:h3
```

The upstream Colyseus TypeScript suite boots the TypeScript server itself; these compatibility
scripts are the adapter layer for this implementation and exercise the same official client paths
(join, state/patch, messages, requests, reconnect, input, Redis matchmaking) against agoraeus.

The Rust integration tests run the same transport in-process:

```bash
CARGO_NET_OFFLINE=true cargo test --workspace
AGORAEUS_REDIS_URL=redis://127.0.0.1/ CARGO_NET_OFFLINE=true cargo test --workspace --all-features
```

They cover:

- join + reflection handshake + full state
- room message dispatch
- request / response (`OK`)
- reconnect with the original session id
- `maxClients` enforcement
- `on_dispose` and default `no_handler` request errors
- Redis cross-process `joinById` and reconnect (when `AGORAEUS_REDIS_URL` is set)
- process heartbeat + stale listing removal after a killed process
- incremental patch paths (append, nested schema, array edit, Map/Set mutation)

## Protocol notes

- Serializer id: `"schema"`.
- Reflection handshake is emitted in the `JOIN_ROOM` trailing handshake section.
- Client `[10]` acknowledgement triggers the first full state.
- Later changes use `ROOM_STATE_PATCH` (15); ref ids are stable for the room lifetime.
- Protocol lengths, error codes, request ids and numeric message types use Colyseus/schema
  `number` encoding (little-endian for 16/32/64-bit values); message payloads use msgpack.
- `ROOM_INPUT_RELIABLE` / `ROOM_INPUT_UNRELIABLE` and `ROOM_DATA_SCHEMA` are parsed. Raw bytes
  go to `Room::on_input` / `Room::on_message_schema`; when `Room::input_type` is set, the
  `INPUT_REFLECTION` handshake section and `Room::on_input_typed` provide decoded flat input
  frames. `INPUT_OPTIONS` advertises the clock stamp mode; `InputFrame` carries `seq`,
  `render_time` and `reckon_time`, and `InputBuffer` provides bounded replay. Legacy
  `ROOM_DATA_SCHEMA` payloads can be decoded by implementing `Room::message_schema`; nested
  schemas and primitive collections are delivered through `Room::on_message_schema_value`,
  while flat primitive fields also reach `Room::on_message_schema_typed`. Unregistered
  payloads remain available as raw bytes.
- `PING` is echoed; `LEAVE_ROOM` closes with `CONSENTED` (4000).
- Matchmake errors use Colyseus error codes (`520`–`526`, `4217`):
  `520` missing handler, `521` no room matches `join`, `522` invalid/locked/full room,
  `523` backend or unhandled matchmaking failure, `524` expired reconnection token,
  `525` auth failure, `526` application error.
- Disconnected seats are retained for 30 seconds and can be restored by the WebSocket close path.
- Empty rooms are swept after a short grace period; slot reservation and room shutdown are
  guarded against concurrent create/reserve/cleanup races.
- Redis processes publish a 10s heartbeat; listings for processes that fail a pub/sub
  healthcheck are removed, so a killed process no longer leaves a stale room behind.

## Limitations / TODO

- Typed input covers flat primitive schemas (`Room::input_type`) and TIMED reliable/unreliable
  packets. `InputBuffer` retains recent frames for replay, but there is no automatic
  lag-compensation/interpolation policy. Registered `ROOM_DATA_SCHEMA` messages are decoded
  into JSON-like values (nested schemas and primitive collections included); unregistered
  type ids stay raw.
- `Server::with_redis` fails startup when Redis is unavailable, matching Colyseus: Redis is a hard
  dependency for distributed matchmaking. Runtime driver failures surface as `523`
  (`MATCHMAKE_UNHANDLED`) rather than silently creating local rooms. Rooms that are already running
  and clients that already hold a seat keep working; new matchmaking and remote lookups fail until
  Redis recovers. For single-process use, construct `Server::new()` instead of `with_redis`.
- `onAuth` can reject and return auth data (also exposed as `client.auth`); per-message validation is
  available through `Room::validate_message`. The full Colyseus room API is not implemented.
- The JS test suite is a smoke test, not the upstream Colyseus test suite.
