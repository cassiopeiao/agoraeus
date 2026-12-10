# agoraeus-axum

axum HTTP and WebSocket transport for [agoraeus](https://github.com/cassiopeiao/agoraeus).

It provides `Server`, the Colyseus matchmaking routes, the room WebSocket endpoint,
and `Server::router` for mounting the transport inside an existing axum application.
