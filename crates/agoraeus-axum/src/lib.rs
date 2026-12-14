//! Axum HTTP and WebSocket transport for `agoraeus`.
//!
//! [`Server`] defines rooms and exposes either a standalone listener or an
//! axum [`Router`] that can be merged or nested into an existing
//! application. The HTTP surface is compatible with the official Colyseus
//! matchmaking and WebSocket upgrade endpoints.

#![forbid(unsafe_code)]

use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::Arc;

use agoraeus_core::{MatchMaker, Outbound, RoomFilter, Value};
use agoraeus_protocol::close_code;
use axum::extract::ws::{CloseFrame, Message, WebSocket, WebSocketUpgrade};
use axum::extract::{ConnectInfo, Extension, FromRequestParts, Path, Query};
use axum::http::request::Parts;
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use futures_util::{SinkExt, StreamExt};
use serde::Deserialize;
use serde_json::json;
use tokio::sync::mpsc;
use tower_http::cors::CorsLayer;

#[derive(Clone)]
struct AppState {
    matchmaker: Arc<MatchMaker>,
    fingerprint: Option<Vec<u8>>,
}

/// A Colyseus-compatible server built on axum.
#[derive(Clone)]
pub struct Server {
    matchmaker: Arc<MatchMaker>,
    fingerprint: Option<Vec<u8>>,
}

impl Default for Server {
    fn default() -> Self {
        Self::new()
    }
}

impl Server {
    pub fn new() -> Self {
        Self {
            matchmaker: Arc::new(MatchMaker::new(uuid_like())),
            fingerprint: None,
        }
    }

    /// Attach the certificate fingerprint advertised to h3/WebTransport
    /// clients by the matchmaking response.
    pub fn with_fingerprint(mut self, fingerprint: Vec<u8>) -> Self {
        self.fingerprint = Some(fingerprint);
        self
    }

    pub fn matchmaker(&self) -> &Arc<MatchMaker> {
        &self.matchmaker
    }

    #[cfg(feature = "redis")]
    pub async fn with_redis(
        redis_url: &str,
        public_address: Option<String>,
    ) -> Result<Self, agoraeus_core::RedisError> {
        let process_id = uuid_like();
        let backend = agoraeus_core::RedisBackend::connect(redis_url, process_id.clone()).await?;
        let matchmaker = Arc::new(MatchMaker::with_redis(
            process_id,
            Arc::new(backend),
            public_address,
        ));
        matchmaker.start_redis();
        Ok(Self {
            matchmaker,
            fingerprint: None,
        })
    }

    pub fn define<F>(&self, name: impl Into<String>, factory: F) -> &Self
    where
        F: Fn() -> Box<dyn agoraeus_core::Room> + Send + Sync + 'static,
    {
        self.matchmaker.define(name, factory);
        self
    }

    /// Returns a stateless router that can be merged or nested into an
    /// existing axum application.
    ///
    /// The returned router does not install a CORS layer; apply the
    /// application's own policy around it. `listen_on` uses
    /// [`Server::router_with_cors`] for the standalone server.
    pub fn router<S>(&self) -> Router<S>
    where
        S: Clone + Send + Sync + 'static,
    {
        let state = AppState {
            matchmaker: self.matchmaker.clone(),
            fingerprint: self.fingerprint.clone(),
        };

        Router::<S>::new()
            .route("/matchmake/{method}/{room_name}", post(matchmake))
            .route("/{process_id}/{room_id}", get(websocket))
            .route("/rooms", get(list_rooms))
            .route("/rooms/{room_name}", get(room_by_name))
            .route("/health", get(|| async { "ok" }))
            .layer(Extension(state))
    }

    /// Like [`Server::router`], with permissive CORS enabled.
    pub fn router_with_cors<S>(&self) -> Router<S>
    where
        S: Clone + Send + Sync + 'static,
    {
        self.router::<S>().layer(CorsLayer::permissive())
    }

    /// Creates a room without reserving a seat, for persistent rooms created
    /// from application start-up code.
    pub async fn create_room(
        &self,
        name: &str,
        options: Value,
    ) -> Result<String, agoraeus_core::MatchMakeError> {
        self.matchmaker.create_room_only(name, options).await
    }

    /// Stops local room actors and removes this process's Redis listings.
    pub async fn shutdown(&self) {
        self.matchmaker.shutdown().await;
    }

    pub async fn listen(self, addr: impl tokio::net::ToSocketAddrs) -> std::io::Result<()> {
        let listener = tokio::net::TcpListener::bind(addr).await?;
        self.listen_on(listener).await
    }

    /// Serves on an already-bound listener. Useful for tests and for callers
    /// that need the actual port before starting to serve.
    pub async fn listen_on(self, listener: tokio::net::TcpListener) -> std::io::Result<()> {
        tracing::info!("agoraeus listening on {}", listener.local_addr()?);
        axum::serve(
            listener,
            self.router_with_cors::<()>()
                .into_make_service_with_connect_info::<SocketAddr>(),
        )
        .await
    }
}

#[derive(Default, Deserialize)]
struct RoomQuery {
    name: Option<String>,
    locked: Option<bool>,
    private: Option<bool>,
    unlisted: Option<bool>,
}

async fn list_rooms(
    Extension(state): Extension<AppState>,
    Query(query): Query<RoomQuery>,
) -> Json<serde_json::Value> {
    let filter = RoomFilter {
        name: query.name,
        locked: query.locked,
        private: query.private,
        unlisted: query.unlisted,
    };
    let rooms = state.matchmaker.query_rooms(&filter).await;
    Json(json!(rooms))
}

async fn room_by_name(
    Extension(state): Extension<AppState>,
    Path(room_name): Path<String>,
) -> Json<serde_json::Value> {
    let filter = RoomFilter {
        name: Some(room_name),
        ..RoomFilter::default()
    };
    let rooms = state.matchmaker.query_rooms(&filter).await;
    Json(json!(rooms))
}

fn uuid_like() -> String {
    use std::time::{SystemTime, UNIX_EPOCH};
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|value| value.as_nanos())
        .unwrap_or_default();
    format!("{nanos:x}")
}

/// Extracts the peer address when the outer application was served with
/// connect info. A merged router must not require it, because applications
/// using plain `axum::serve(listener, router)` do not install `ConnectInfo`.
struct ClientAddr(Option<SocketAddr>);

impl<S> FromRequestParts<S> for ClientAddr
where
    S: Send + Sync,
{
    type Rejection = Infallible;

    async fn from_request_parts(parts: &mut Parts, _state: &S) -> Result<Self, Self::Rejection> {
        Ok(Self(
            parts
                .extensions
                .get::<ConnectInfo<SocketAddr>>()
                .map(|connect| connect.0),
        ))
    }
}

#[derive(Debug, Deserialize, Default)]
struct WsQuery {
    #[serde(rename = "sessionId")]
    session_id: Option<String>,
    #[serde(rename = "reconnectionToken")]
    token: Option<String>,
}

#[axum::debug_handler]
async fn matchmake(
    Extension(state): Extension<AppState>,
    Path((method, room_name)): Path<(String, String)>,
    headers: HeaderMap,
    ClientAddr(remote_addr): ClientAddr,
    body: Result<Json<serde_json::Value>, axum::extract::rejection::JsonRejection>,
) -> Response {
    let options = match body {
        Ok(Json(value)) => from_json(value),
        Err(_) => Value::Map(Vec::new()),
    };
    let auth = auth_context(&headers, remote_addr);

    let result = match method.as_str() {
        "joinOrCreate" => {
            state
                .matchmaker
                .join_or_create(&room_name, options, auth)
                .await
        }
        "create" => state.matchmaker.create(&room_name, options, auth).await,
        "join" => state.matchmaker.join(&room_name, options, auth).await,
        "joinById" => state.matchmaker.join_by_id(&room_name, options, auth).await,
        "reconnect" => state.matchmaker.reconnect(&room_name, &options).await,
        _ => Err(agoraeus_core::MatchMakeError::no_handler(&method)),
    };

    match result {
        Ok(mut reservation) => {
            reservation.fingerprint = state.fingerprint.clone();
            (StatusCode::OK, Json(json!(reservation))).into_response()
        }
        Err(error) => {
            let status = StatusCode::from_u16(error.code as u16)
                .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
            (
                status,
                Json(json!({
                    "code": error.code,
                    "message": error.message,
                })),
            )
                .into_response()
        }
    }
}

fn from_json(value: serde_json::Value) -> Value {
    match value {
        serde_json::Value::Null => Value::Nil,
        serde_json::Value::Bool(value) => Value::Bool(value),
        serde_json::Value::Number(value) => {
            if let Some(value) = value.as_i64() {
                Value::Int(value)
            } else if let Some(value) = value.as_u64() {
                Value::UInt(value)
            } else {
                Value::Float(value.as_f64().unwrap_or_default())
            }
        }
        serde_json::Value::String(value) => Value::Str(value),
        serde_json::Value::Array(values) => {
            Value::Array(values.into_iter().map(from_json).collect())
        }
        serde_json::Value::Object(entries) => Value::Map(
            entries
                .into_iter()
                .map(|(key, value)| (Value::Str(key), from_json(value)))
                .collect(),
        ),
    }
}

fn auth_context(headers: &HeaderMap, connect: Option<SocketAddr>) -> Value {
    let mut entries = Vec::new();

    if let Some(token) = headers
        .get("authorization")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "))
    {
        entries.push((Value::Str("token".into()), Value::Str(token.to_string())));
    }

    let ip = headers
        .get("x-real-ip")
        .and_then(|value| value.to_str().ok())
        .map(str::to_string)
        .or_else(|| {
            headers
                .get("x-forwarded-for")
                .and_then(|value| value.to_str().ok())
                .and_then(|value| value.split(',').next())
                .map(|value| value.trim().to_string())
        })
        .or_else(|| {
            headers
                .get("x-client-ip")
                .and_then(|value| value.to_str().ok())
                .map(str::to_string)
        })
        .or_else(|| connect.map(|addr| addr.ip().to_string()));

    if let Some(ip) = ip {
        entries.push((Value::Str("ip".into()), Value::Str(ip)));
    }

    let header_entries: Vec<(Value, Value)> = headers
        .iter()
        .filter_map(|(name, value)| {
            value.to_str().ok().map(|value| {
                (
                    Value::Str(name.as_str().to_owned()),
                    Value::Str(value.to_owned()),
                )
            })
        })
        .collect();
    if !header_entries.is_empty() {
        entries.push((Value::Str("headers".into()), Value::Map(header_entries)));
    }

    Value::Map(entries)
}

async fn websocket(
    Extension(state): Extension<AppState>,
    Path((process_id, room_id)): Path<(String, String)>,
    Query(query): Query<WsQuery>,
    ws: WebSocketUpgrade,
) -> Response {
    let Some(room) = state.matchmaker.room(&room_id) else {
        return (StatusCode::NOT_FOUND, "room not found").into_response();
    };
    if room.process_id != process_id {
        return (StatusCode::NOT_FOUND, "process not found").into_response();
    }

    ws.on_upgrade(move |socket| async move {
        handle_socket(socket, state, room, room_id, query).await;
    })
}

async fn handle_socket(
    socket: WebSocket,
    state: AppState,
    room: agoraeus_core::RoomHandle,
    room_id: String,
    query: WsQuery,
) {
    let Some(session_id) = query.session_id else {
        close_socket(socket, close_code::WITH_ERROR, "missing sessionId").await;
        return;
    };

    let Some(seat) = state
        .matchmaker
        .consume_seat(&session_id, query.token.as_deref())
    else {
        close_socket(
            socket,
            close_code::FAILED_TO_RECONNECT,
            "invalid seat reservation",
        )
        .await;
        return;
    };

    if seat.room_id != room_id {
        state.matchmaker.restore_seat(seat);
        close_socket(
            socket,
            close_code::FAILED_TO_RECONNECT,
            "seat is for another room",
        )
        .await;
        return;
    }

    let (mut sender, mut receiver) = socket.split();
    let (out_tx, mut out_rx) = mpsc::unbounded_channel::<Outbound>();

    let writer = tokio::spawn(async move {
        while let Some(outbound) = out_rx.recv().await {
            match outbound {
                Outbound::Bytes(bytes) => {
                    if sender
                        .send(Message::Binary((*bytes).clone().into()))
                        .await
                        .is_err()
                    {
                        break;
                    }
                }
                Outbound::Close { code, reason } => {
                    let _ = sender
                        .send(Message::Close(Some(CloseFrame {
                            code,
                            reason: reason.into(),
                        })))
                        .await;
                    break;
                }
            }
        }
    });

    if let Err(error) = room
        .join(
            session_id.clone(),
            seat.token.clone(),
            seat.options.clone(),
            seat.auth.clone(),
            out_tx,
        )
        .await
    {
        tracing::debug!("join rejected: {error}");
        if seat.reconnectable {
            state.matchmaker.restore_seat(seat);
        } else {
            room.release_reservation();
        }
        let _ = tokio::time::timeout(std::time::Duration::from_millis(100), writer).await;
        return;
    }

    let mut left = false;
    let mut close_code = None;
    while let Some(message) = receiver.next().await {
        match message {
            Ok(Message::Binary(bytes)) => {
                tracing::debug!(len = bytes.len(), "ws binary");
                if bytes.first() == Some(&agoraeus_protocol::LEAVE_ROOM) {
                    left = true;
                }
                room.send_message(session_id.clone(), bytes.to_vec());
            }
            Ok(Message::Close(frame)) => {
                close_code = frame.map(|frame| frame.code);
                break;
            }
            Err(_) => break,
            Ok(Message::Ping(_)) | Ok(Message::Pong(_)) | Ok(Message::Text(_)) => {}
        }
    }

    room.disconnect(session_id.clone(), left, close_code);
    if !left && room.is_reconnectable(session_id).await {
        state.matchmaker.restore_seat(seat);
    }
    writer.abort();
}

async fn close_socket(mut socket: WebSocket, code: u16, reason: &str) {
    let _ = socket
        .send(Message::Close(Some(CloseFrame {
            code,
            reason: reason.to_string().into(),
        })))
        .await;
}

#[cfg(test)]
mod tests {
    use super::*;
    use agoraeus_client::RoomEvent;
    use agoraeus_core::{
        Client as RoomClient, InputFrame, MessageType, RequestOutcome, Room, RoomContext,
        async_trait,
    };
    use agoraeus_schema::{ArraySchema, MapSchema, Schema, SchemaType};
    use std::time::Duration;

    #[derive(Schema, Clone)]
    struct Item {
        text: String,
    }

    #[derive(Schema)]
    struct TestState {
        items: ArraySchema<Item>,
    }

    struct PanicCreateRoom {
        state: TestState,
    }

    impl PanicCreateRoom {
        fn new() -> Self {
            Self {
                state: TestState {
                    items: ArraySchema::new(),
                },
            }
        }
    }

    #[async_trait]
    impl Room for PanicCreateRoom {
        fn state(&mut self) -> &mut dyn Schema {
            &mut self.state
        }

        async fn on_create(&mut self, _options: &Value) {
            panic!("intentional onCreate panic")
        }
    }

    struct PanicJoinRoom {
        state: TestState,
    }

    impl PanicJoinRoom {
        fn new() -> Self {
            Self {
                state: TestState {
                    items: ArraySchema::new(),
                },
            }
        }
    }

    #[async_trait]
    impl Room for PanicJoinRoom {
        fn state(&mut self) -> &mut dyn Schema {
            &mut self.state
        }

        async fn on_join(
            &mut self,
            _client: &RoomClient,
            _options: &Value,
            _auth: &Value,
        ) -> Result<(), agoraeus_core::JoinError> {
            panic!("intentional onJoin panic")
        }
    }

    struct CustomIdRoom {
        context: Option<RoomContext>,
    }

    impl CustomIdRoom {
        fn new() -> Self {
            Self { context: None }
        }
    }

    #[async_trait]
    impl Room for CustomIdRoom {
        fn state(&mut self) -> &mut dyn Schema {
            panic!("custom id room has no state")
        }

        fn set_context(&mut self, context: RoomContext) {
            self.context = Some(context);
        }

        async fn on_create(&mut self, _options: &Value) {
            if let Some(context) = &self.context {
                context.set_room_id("CUSTOM_ROOM");
            }
        }
    }

    #[derive(Schema)]
    struct SchemaMessage {
        value: u32,
    }

    #[derive(Schema)]
    struct SchemaChild {
        value: u32,
    }

    #[derive(Schema)]
    struct NestedSchemaMessage {
        title: String,
        child: SchemaChild,
        items: ArraySchema<u32>,
        scores: MapSchema<u32>,
    }

    struct TestRoom {
        state: TestState,
    }

    impl TestRoom {
        fn new() -> Self {
            Self {
                state: TestState {
                    items: ArraySchema::new(),
                },
            }
        }
    }

    struct ContextRoom {
        state: TestState,
        context: Option<RoomContext>,
    }

    impl ContextRoom {
        fn new() -> Self {
            Self {
                state: TestState {
                    items: ArraySchema::new(),
                },
                context: None,
            }
        }
    }

    #[async_trait]
    impl Room for ContextRoom {
        fn state(&mut self) -> &mut dyn Schema {
            &mut self.state
        }

        fn set_context(&mut self, context: RoomContext) {
            self.context = Some(context);
        }

        async fn on_join(
            &mut self,
            _client: &RoomClient,
            _options: &Value,
            _auth: &Value,
        ) -> Result<(), agoraeus_core::JoinError> {
            if let Some(context) = &self.context {
                context.broadcast(
                    "welcome",
                    Value::Map(vec![(
                        Value::Str("kind".into()),
                        Value::Str("joined".into()),
                    )]),
                );
                context.set_timeout(Duration::from_millis(10), 9);
                context.clear_timeout(9);
                context.set_interval(Duration::from_millis(10), 10);
                context.clear_interval(10);
                context.set_timeout(Duration::from_millis(25), 7);
            }
            Ok(())
        }

        async fn on_timer(&mut self, id: u64) {
            if let Some(context) = &self.context {
                context.broadcast("timer", Value::Int(id as i64));
            }
        }

        async fn on_message(
            &mut self,
            client: &RoomClient,
            message_type: &MessageType,
            _data: &Value,
        ) {
            let Some(context) = &self.context else {
                return;
            };
            match message_type {
                MessageType::String(kind) if kind == "direct" => {
                    context.send_to_session(
                        &client.session_id,
                        "direct",
                        Some(Value::Str("ok".into())),
                        false,
                    );
                }
                MessageType::String(kind) if kind == "destroy" => {
                    context.disconnect();
                }
                _ => {}
            }
        }
    }

    struct GraceRoom {
        state: TestState,
        context: Option<RoomContext>,
    }

    impl GraceRoom {
        fn new() -> Self {
            Self {
                state: TestState {
                    items: ArraySchema::new(),
                },
                context: None,
            }
        }
    }

    #[async_trait]
    impl Room for GraceRoom {
        fn state(&mut self) -> &mut dyn Schema {
            &mut self.state
        }

        fn set_context(&mut self, context: RoomContext) {
            self.context = Some(context);
        }

        async fn on_join(
            &mut self,
            _client: &RoomClient,
            _options: &Value,
            _auth: &Value,
        ) -> Result<(), agoraeus_core::JoinError> {
            self.state.items.push(Item {
                text: "joined".into(),
            });
            Ok(())
        }

        fn allow_reconnection(&self, _client: &RoomClient, consented: bool) -> Option<Duration> {
            if consented {
                None
            } else {
                Some(Duration::from_millis(150))
            }
        }

        async fn on_leave(&mut self, _client: &RoomClient, code: Option<u16>) {
            self.state.items.push(Item {
                text: if code == Some(agoraeus_protocol::close_code::CONSENTED) {
                    "left-consented"
                } else {
                    "left-expired"
                }
                .into(),
            });
            if let Some(context) = &self.context {
                context.broadcast_empty("gone");
            }
        }
    }

    #[async_trait]
    impl Room for TestRoom {
        fn state(&mut self) -> &mut dyn Schema {
            &mut self.state
        }

        async fn on_join(
            &mut self,
            _client: &RoomClient,
            _options: &Value,
            _auth: &Value,
        ) -> Result<(), agoraeus_core::JoinError> {
            self.state.items.push(Item {
                text: "joined".into(),
            });
            Ok(())
        }

        async fn on_drop(&mut self, _client: &RoomClient, _code: Option<u16>) {
            self.state.items.push(Item {
                text: "dropped".into(),
            });
        }

        async fn on_reconnect(&mut self, _client: &RoomClient) {
            self.state.items.push(Item {
                text: "reconnected".into(),
            });
        }

        fn on_message_sync(
            &mut self,
            client: &RoomClient,
            message_type: &MessageType,
            _data: &Value,
        ) -> bool {
            if message_type == &MessageType::String("sync_only".into()) {
                client.send("sync_ack", &Value::Nil);
                true
            } else {
                false
            }
        }

        async fn on_message(
            &mut self,
            client: &RoomClient,
            message_type: &MessageType,
            data: &Value,
        ) {
            if message_type == &MessageType::String("sync_only".into()) {
                client.send("async_ack", &Value::Nil);
            } else if message_type == &MessageType::String("add".into()) {
                if let Some(text) = data.get("text").and_then(Value::as_str) {
                    self.state.items.push(Item {
                        text: text.to_string(),
                    });
                }
            }
        }

        fn message_schema(&self, message_type: &MessageType) -> Option<SchemaType> {
            if message_type == &MessageType::String("schema_msg".into()) {
                Some(SchemaType::of::<SchemaMessage>())
            } else if message_type == &MessageType::String("nested_schema".into()) {
                Some(SchemaType::of::<NestedSchemaMessage>())
            } else {
                None
            }
        }

        fn on_message_schema_value(
            &mut self,
            client: &RoomClient,
            _message_type: &MessageType,
            value: &serde_json::Value,
        ) {
            let encoded = serde_json::to_string(value).unwrap_or_default();
            client.send("schema_nested_ack", &Value::Str(encoded));
        }

        fn on_message_schema_typed(
            &mut self,
            client: &RoomClient,
            _message_type: &MessageType,
            frame: &InputFrame,
        ) {
            let value = frame
                .get_by_name("value")
                .and_then(|value| value.as_u64())
                .unwrap_or_default();
            client.send(
                "schema_ack",
                &Value::Map(vec![(Value::Str("value".into()), Value::UInt(value))]),
            );
        }

        async fn on_request(
            &mut self,
            _client: &RoomClient,
            message_type: &MessageType,
            data: &Value,
        ) -> RequestOutcome {
            if message_type == &MessageType::String("echo".into()) {
                RequestOutcome::Ok(Some(data.clone()))
            } else {
                RequestOutcome::Error(agoraeus_core::RequestError::new(
                    "no_handler",
                    "no handler for request",
                ))
            }
        }

        fn patch_rate_ms(&self) -> u64 {
            20
        }

        fn max_clients(&self) -> usize {
            1
        }
    }

    struct ControlRoom {
        state: TestState,
        context: Option<RoomContext>,
    }

    impl ControlRoom {
        fn new() -> Self {
            Self {
                state: TestState {
                    items: ArraySchema::new(),
                },
                context: None,
            }
        }
    }

    #[async_trait]
    impl Room for ControlRoom {
        fn state(&mut self) -> &mut dyn Schema {
            &mut self.state
        }

        fn set_context(&mut self, context: RoomContext) {
            self.context = Some(context);
        }

        async fn on_create(&mut self, _options: &Value) {
            if let Some(context) = &self.context {
                context.set_metadata(serde_json::json!({"kind": "controlled"}));
            }
        }
    }

    struct NoReconnectRoom {
        state: TestState,
    }

    #[async_trait]
    impl Room for NoReconnectRoom {
        fn state(&mut self) -> &mut dyn Schema {
            &mut self.state
        }

        fn allow_reconnection(
            &self,
            _client: &RoomClient,
            _consented: bool,
        ) -> Option<std::time::Duration> {
            None
        }
    }

    #[test]
    fn auth_context_exposes_headers_and_peer_ip() {
        let mut headers = HeaderMap::new();
        headers.insert("x-test", "one".parse().unwrap());
        let context = auth_context(&headers, Some("203.0.113.9:4000".parse().unwrap()));
        assert_eq!(
            context.get("ip").and_then(Value::as_str),
            Some("203.0.113.9")
        );
        assert_eq!(
            context
                .get("headers")
                .and_then(|headers| headers.get("x-test"))
                .and_then(Value::as_str),
            Some("one")
        );
    }

    #[tokio::test]
    async fn merges_into_an_existing_axum_router_at_root() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = Server::new();
        server.define("test", || Box::new(TestRoom::new()));
        let app = Router::new()
            .route("/api/health", get(|| async { "up" }))
            .merge(server.router());
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let client = agoraeus_client::Client::new(format!("http://{addr}"));
        let mut room = client
            .join_or_create("test", Value::Map(Vec::new()))
            .await
            .unwrap();
        assert!(!room.state.as_ref().unwrap().is_empty());
        room.leave().await.unwrap();
        let _ = server.shutdown().await;
    }

    #[derive(Clone)]
    struct OuterState;

    #[tokio::test]
    async fn merges_into_a_stateful_outer_router() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = Server::new();
        server.define("test", || Box::new(TestRoom::new()));
        let app = Router::new()
            .route("/api/health", get(|| async { "up" }))
            .merge(server.router())
            .with_state(OuterState);
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let client = agoraeus_client::Client::new(format!("http://{addr}"));
        let mut room = client
            .join_or_create("test", Value::Map(Vec::new()))
            .await
            .unwrap();
        assert!(!room.state.as_ref().unwrap().is_empty());
        room.leave().await.unwrap();
        let _ = server.shutdown().await;
    }

    #[tokio::test]
    async fn mounts_into_an_existing_axum_router() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = Server::new();
        server.define("test", || Box::new(TestRoom::new()));
        let app = Router::new()
            .route("/api/health", get(|| async { "up" }))
            .nest("/game", server.router());
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let health = reqwest::get(format!("http://{addr}/api/health"))
            .await
            .unwrap();
        assert_eq!(health.text().await.unwrap(), "up");

        let client = agoraeus_client::Client::new(format!("http://{addr}/game"));
        let mut room = client
            .join_or_create("test", Value::Map(Vec::new()))
            .await
            .unwrap();
        room.send(
            "add",
            &Value::Map(vec![(
                Value::Str("text".into()),
                Value::Str("mounted".into()),
            )]),
        )
        .await
        .unwrap();

        let mut update_received = false;
        for _ in 0..20 {
            match tokio::time::timeout(Duration::from_millis(250), room.next_event()).await {
                Ok(Ok(Some(RoomEvent::Patch(patch)))) if !patch.is_empty() => {
                    update_received = true;
                    break;
                }
                Ok(Ok(Some(_))) => continue,
                Ok(Ok(None)) | Err(_) => break,
                Ok(Err(error)) => panic!("client error: {error}"),
            }
        }
        assert!(update_received, "mounted router did not deliver a patch");
        let _ = server.shutdown().await;
    }

    #[tokio::test]
    async fn rust_client_roundtrip() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = Server::new();
        server.define("test", || Box::new(TestRoom::new()));
        tokio::spawn(async move {
            let _ = server.listen_on(listener).await;
        });

        let client = agoraeus_client::Client::new(format!("http://{addr}"));
        let mut room = client
            .join_or_create("test", Value::Map(Vec::new()))
            .await
            .unwrap();
        assert!(!room.state.as_ref().unwrap().is_empty());

        room.send(
            "add",
            &Value::Map(vec![(
                Value::Str("text".into()),
                Value::Str("hello rust".into()),
            )]),
        )
        .await
        .unwrap();

        let mut update_received = false;
        for _ in 0..20 {
            match tokio::time::timeout(Duration::from_millis(250), room.next_event()).await {
                Ok(Ok(Some(RoomEvent::Patch(patch)))) if !patch.is_empty() => {
                    update_received = true;
                    break;
                }
                Ok(Ok(Some(_))) => continue,
                Ok(Ok(None)) | Err(_) => break,
                Ok(Err(error)) => panic!("client error: {error}"),
            }
        }
        assert!(update_received, "did not receive a state patch");

        let (status, response) = room
            .request(
                "echo",
                &Value::Map(vec![(Value::Str("text".into()), Value::Str("ping".into()))]),
            )
            .await
            .unwrap();
        assert_eq!(status, agoraeus_protocol::response_status::OK);
        assert_eq!(
            response
                .as_ref()
                .and_then(|value| value.get("text"))
                .and_then(Value::as_str),
            Some("ping")
        );

        let (status, response) = room
            .request("missing", &Value::Map(Vec::new()))
            .await
            .unwrap();
        assert_eq!(status, agoraeus_protocol::response_status::ERROR);
        assert_eq!(
            response
                .as_ref()
                .and_then(|value| value.get("name"))
                .and_then(Value::as_str),
            Some("no_handler")
        );

        room.leave().await.unwrap();
    }

    #[tokio::test]
    async fn registered_schema_message_is_decoded() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = Server::new();
        server.define("test", || Box::new(TestRoom::new()));
        tokio::spawn(async move {
            let _ = server.listen_on(listener).await;
        });

        let client = agoraeus_client::Client::new(format!("http://{addr}"));
        let mut room = client
            .join_or_create("test", Value::Map(Vec::new()))
            .await
            .unwrap();
        room.send_schema(
            &MessageType::String("schema_msg".into()),
            &[0x80, 42, 0, 0, 0],
        )
        .await
        .unwrap();

        let mut ack = None;
        for _ in 0..20 {
            match tokio::time::timeout(Duration::from_millis(250), room.next_event()).await {
                Ok(Ok(Some(RoomEvent::Message { message_type, data })))
                    if message_type == MessageType::String("schema_ack".into()) =>
                {
                    ack = data
                        .get("value")
                        .and_then(Value::as_i64)
                        .map(|value| value as u64);
                    break;
                }
                Ok(Ok(Some(_))) => continue,
                Ok(Ok(None)) | Err(_) => break,
                Ok(Err(error)) => panic!("client error: {error}"),
            }
        }
        assert_eq!(ack, Some(42));
        room.leave().await.unwrap();
    }

    #[tokio::test]
    async fn on_message_sync_short_circuits_async_hook() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = Server::new();
        server.define("test", || Box::new(TestRoom::new()));
        tokio::spawn(async move {
            let _ = server.listen_on(listener).await;
        });

        let client = agoraeus_client::Client::new(format!("http://{addr}"));
        let mut room = client
            .join_or_create("test", Value::Map(Vec::new()))
            .await
            .unwrap();
        room.send("sync_only", &Value::Nil).await.unwrap();

        let mut saw_sync = false;
        let mut saw_async = false;
        for _ in 0..10 {
            match tokio::time::timeout(Duration::from_millis(100), room.next_event()).await {
                Ok(Ok(Some(RoomEvent::Message { message_type, .. }))) => {
                    if message_type == MessageType::String("sync_ack".into()) {
                        saw_sync = true;
                    }
                    if message_type == MessageType::String("async_ack".into()) {
                        saw_async = true;
                    }
                }
                Ok(Ok(Some(_))) => continue,
                Ok(Ok(None)) | Err(_) => break,
                Ok(Err(error)) => panic!("client error: {error}"),
            }
        }
        assert!(saw_sync);
        assert!(
            !saw_async,
            "async on_message must be skipped when sync returns true"
        );
        room.leave().await.unwrap();
    }

    #[tokio::test]
    async fn nested_schema_message_is_decoded() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = Server::new();
        server.define("test", || Box::new(TestRoom::new()));
        tokio::spawn(async move {
            let _ = server.listen_on(listener).await;
        });

        let client = agoraeus_client::Client::new(format!("http://{addr}"));
        let mut room = client
            .join_or_create("test", Value::Map(Vec::new()))
            .await
            .unwrap();
        let mut items = ArraySchema::new();
        items.push(7);
        items.push(9);
        let mut scores = MapSchema::new();
        scores.set("a", 1);
        scores.set("b", 2);
        let message = NestedSchemaMessage {
            title: "nested".into(),
            child: SchemaChild { value: 5 },
            items,
            scores,
        };
        let payload = agoraeus_schema::encode_full(&message);
        room.send_schema(&MessageType::String("nested_schema".into()), &payload)
            .await
            .unwrap();

        let mut ack = None;
        for _ in 0..20 {
            match tokio::time::timeout(Duration::from_millis(250), room.next_event()).await {
                Ok(Ok(Some(RoomEvent::Message { message_type, data })))
                    if message_type == MessageType::String("schema_nested_ack".into()) =>
                {
                    ack = data.as_str().map(ToString::to_string);
                    break;
                }
                Ok(Ok(Some(_))) => continue,
                Ok(Ok(None)) | Err(_) => break,
                Ok(Err(error)) => panic!("client error: {error}"),
            }
        }
        let ack: serde_json::Value =
            serde_json::from_str(ack.as_deref().expect("nested schema ack")).unwrap();
        assert_eq!(ack["title"], "nested");
        assert_eq!(ack["child"]["value"], 5);
        assert_eq!(ack["items"], serde_json::json!([7, 9]));
        assert_eq!(ack["scores"], serde_json::json!({"a": 1, "b": 2}));
        room.leave().await.unwrap();
    }

    #[tokio::test]
    async fn panicking_on_create_returns_application_error() {
        let server = Server::new();
        server.define("panic_create", || Box::new(PanicCreateRoom::new()));
        let error = server
            .create_room("panic_create", Value::Nil)
            .await
            .unwrap_err();
        assert_eq!(error.code, agoraeus_protocol::error_code::APPLICATION_ERROR);
        assert!(server.matchmaker().list_rooms().await.is_empty());
    }

    #[tokio::test]
    async fn panicking_on_join_is_reported_without_killing_the_server() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = Server::new();
        server.define("panic_join", || Box::new(PanicJoinRoom::new()));
        server.define("ok", || Box::new(TestRoom::new()));
        tokio::spawn(async move {
            let _ = server.listen_on(listener).await;
        });

        let client = agoraeus_client::Client::new(format!("http://{addr}"));
        let error = match client
            .join_or_create("panic_join", Value::Map(Vec::new()))
            .await
        {
            Err(error) => error,
            Ok(_) => panic!("join should fail"),
        };
        assert!(matches!(
            error,
            agoraeus_client::Error::MatchMake { code, .. }
                if code == agoraeus_protocol::error_code::APPLICATION_ERROR
        ));

        let mut room = client
            .join_or_create("ok", Value::Map(Vec::new()))
            .await
            .unwrap();
        room.leave().await.unwrap();
    }

    #[tokio::test]
    async fn room_id_can_be_overridden_during_on_create() {
        let server = Server::new();
        server.define("custom_id", || Box::new(CustomIdRoom::new()));
        let room_id = server.create_room("custom_id", Value::Nil).await.unwrap();
        assert_eq!(room_id, "CUSTOM_ROOM");
        let rooms = server.matchmaker().list_rooms().await;
        assert!(rooms.iter().any(|room| room.room_id == "CUSTOM_ROOM"));
        server.shutdown().await;
    }

    #[tokio::test]
    async fn creates_a_persistent_room_without_a_seat() {
        let server = Server::new();
        server.define("persistent", || Box::new(TestRoom::new()));
        let room_id = server.create_room("persistent", Value::Nil).await.unwrap();
        let rooms = server.matchmaker().list_rooms().await;
        assert!(rooms.iter().any(|room| room.room_id == room_id));
        assert_eq!(server.matchmaker().room(&room_id).unwrap().slot_count(), 0);
        server.shutdown().await;
    }

    struct UnlistedRoom {
        state: TestState,
        context: Option<RoomContext>,
    }

    impl UnlistedRoom {
        fn new() -> Self {
            Self {
                state: TestState {
                    items: ArraySchema::new(),
                },
                context: None,
            }
        }
    }

    #[async_trait]
    impl Room for UnlistedRoom {
        fn state(&mut self) -> &mut dyn Schema {
            &mut self.state
        }

        fn set_context(&mut self, context: RoomContext) {
            self.context = Some(context);
        }

        async fn on_create(&mut self, _options: &Value) {
            if let Some(context) = &self.context {
                context.set_unlisted(true);
            }
        }
    }

    #[tokio::test]
    async fn rooms_listing_exposes_room_control_metadata() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = Server::new();
        server.define("control", || Box::new(ControlRoom::new()));
        tokio::spawn(async move {
            let _ = server.listen_on(listener).await;
        });

        let client = agoraeus_client::Client::new(format!("http://{addr}"));
        let mut room = client
            .join_or_create("control", Value::Map(Vec::new()))
            .await
            .unwrap();
        let listing: serde_json::Value = reqwest::get(format!("http://{addr}/rooms"))
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let room_id = &room.reservation.room_id;
        let found = listing
            .as_array()
            .unwrap()
            .iter()
            .find(|entry| entry["roomId"] == room_id.as_str())
            .expect("room listing");
        assert_eq!(found["metadata"]["kind"], "controlled");
        assert!(found["maxClients"].is_null());

        let by_name: serde_json::Value = reqwest::get(format!("http://{addr}/rooms/control"))
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(by_name.as_array().unwrap().len(), 1);
        let missing: serde_json::Value = reqwest::get(format!("http://{addr}/rooms/missing"))
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert!(missing.as_array().unwrap().is_empty());
        room.leave().await.unwrap();
    }

    #[tokio::test]
    async fn rooms_can_be_filtered_by_unlisted() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = Server::new();
        server.define("hidden", || Box::new(UnlistedRoom::new()));
        tokio::spawn(async move {
            let _ = server.listen_on(listener).await;
        });

        let client = agoraeus_client::Client::new(format!("http://{addr}"));
        let mut room = client
            .join_or_create("hidden", Value::Map(Vec::new()))
            .await
            .unwrap();
        let room_id = room.reservation.room_id.clone();

        let listed: serde_json::Value = reqwest::get(format!("http://{addr}/rooms"))
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert!(
            listed
                .as_array()
                .unwrap()
                .iter()
                .all(|entry| entry["roomId"] != room_id.as_str())
        );

        let unlisted: serde_json::Value =
            reqwest::get(format!("http://{addr}/rooms?unlisted=true"))
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
        assert!(
            unlisted
                .as_array()
                .unwrap()
                .iter()
                .any(|entry| entry["roomId"] == room_id.as_str())
        );
        room.leave().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn on_leave_waits_for_the_reconnection_window() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = Server::new();
        server.define("grace", || Box::new(GraceRoom::new()));
        tokio::spawn(async move {
            let _ = server.listen_on(listener).await;
        });

        let client = agoraeus_client::Client::new(format!("http://{addr}"));
        let mut observer = client
            .join_or_create("grace", Value::Map(Vec::new()))
            .await
            .unwrap();
        let room_id = observer.reservation.room_id.clone();
        let dropped = client
            .join_by_id(&room_id, Value::Map(Vec::new()))
            .await
            .unwrap();
        drop(dropped);

        let early = tokio::time::timeout(Duration::from_millis(80), async {
            loop {
                match observer.next_event().await.unwrap() {
                    Some(RoomEvent::Message {
                        message_type: MessageType::String(kind),
                        ..
                    }) if kind == "gone" => break true,
                    Some(_) => continue,
                    None => break false,
                }
            }
        })
        .await;
        assert!(
            early.is_err(),
            "on_leave ran before the reconnection window"
        );

        let gone = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                match observer.next_event().await.unwrap() {
                    Some(RoomEvent::Message {
                        message_type: MessageType::String(kind),
                        ..
                    }) if kind == "gone" => break true,
                    Some(_) => continue,
                    None => break false,
                }
            }
        })
        .await
        .expect("on_leave did not run after the window");
        assert!(gone);
        observer.leave().await.unwrap();
    }

    #[cfg(feature = "redis")]
    #[tokio::test]
    async fn redis_outage_fails_startup() {
        let result = Server::with_redis("redis://127.0.0.1:1/", None).await;
        assert!(result.is_err(), "redis-backed startup must fail fast");
    }

    #[cfg(feature = "redis")]
    #[tokio::test]
    async fn redis_outage_after_startup_returns_523() {
        use std::process::{Command, Stdio};

        if Command::new("redis-server")
            .arg("--version")
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .is_err()
        {
            return;
        }

        let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = probe.local_addr().unwrap().port();
        drop(probe);
        let mut child = Command::new("redis-server")
            .args([
                "--port",
                &port.to_string(),
                "--save",
                "",
                "--appendonly",
                "no",
                "--daemonize",
                "no",
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("redis-server");
        let mut ready = false;
        for _ in 0..100 {
            if std::net::TcpStream::connect(("127.0.0.1", port)).is_ok() {
                ready = true;
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        if !ready {
            let _ = child.kill();
            let _ = child.wait();
            eprintln!("temporary redis-server did not start; skipping outage test");
            return;
        }

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = Server::with_redis(&format!("redis://127.0.0.1:{port}/"), None)
            .await
            .expect("redis server");
        let matchmaker = server.matchmaker().clone();
        server.define("test", || Box::new(ControlRoom::new()));
        tokio::spawn(async move {
            let _ = server.listen_on(listener).await;
        });

        let client = agoraeus_client::Client::new(format!("http://{addr}"));
        let room = client
            .join_or_create("test", Value::Map(Vec::new()))
            .await
            .unwrap();
        let room_id = room.reservation.room_id.clone();
        assert!(matchmaker.room(&room_id).is_some(), "room missing");
        assert_eq!(
            matchmaker.room(&room_id).unwrap().slot_count(),
            1,
            "unexpected slot count"
        );

        child.kill().unwrap();
        child.wait().unwrap();
        assert!(
            std::net::TcpStream::connect(("127.0.0.1", port)).is_err(),
            "redis still accepting connections after kill"
        );

        let error = client
            .join_by_id(&room_id, Value::Map(Vec::new()))
            .await
            .err()
            .expect("matchmaking must fail while redis is down");
        match error {
            agoraeus_client::Error::MatchMake { code, .. } => {
                assert_eq!(code, agoraeus_protocol::error_code::MATCHMAKE_UNHANDLED);
            }
            other => panic!("unexpected error: {other}"),
        }
    }

    #[tokio::test]
    async fn room_can_disable_reconnection() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = Server::new();
        server.define("no-reconnect", || {
            Box::new(NoReconnectRoom {
                state: TestState {
                    items: ArraySchema::new(),
                },
            })
        });
        tokio::spawn(async move {
            let _ = server.listen_on(listener).await;
        });

        let client = agoraeus_client::Client::new(format!("http://{addr}"));
        let room = client
            .join_or_create("no-reconnect", Value::Map(Vec::new()))
            .await
            .unwrap();
        let token = format!(
            "{}:{}",
            room.reservation.room_id, room.reservation.reconnection_token
        );
        drop(room);
        tokio::time::sleep(Duration::from_millis(150)).await;
        assert!(client.reconnect(&token).await.is_err());
    }

    #[tokio::test]
    async fn rust_client_reconnect() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = Server::new();
        server.define("test", || Box::new(TestRoom::new()));
        tokio::spawn(async move {
            let _ = server.listen_on(listener).await;
        });

        let client = agoraeus_client::Client::new(format!("http://{addr}"));
        let room = client
            .join_or_create("test", Value::Map(Vec::new()))
            .await
            .unwrap();
        let room_id = room.reservation.room_id.clone();
        let session_id = room.reservation.session_id.clone();
        let token = format!("{room_id}:{}", room.reservation.reconnection_token);
        drop(room);

        tokio::time::sleep(Duration::from_millis(50)).await;
        let mut reconnected = client.reconnect(&token).await.unwrap();
        assert_eq!(reconnected.reservation.room_id, room_id);
        assert_eq!(reconnected.reservation.session_id, session_id);

        let state = tokio::time::timeout(Duration::from_secs(2), reconnected.wait_state())
            .await
            .unwrap()
            .unwrap();
        assert!(!state.is_empty());
        // `state` is still raw schema bytes here; the lifecycle hooks are
        // covered by the room-level reconnect path itself.
        reconnected.leave().await.unwrap();
    }

    struct AuthRoom {
        state: TestState,
    }

    #[async_trait]
    impl Room for AuthRoom {
        fn state(&mut self) -> &mut dyn Schema {
            &mut self.state
        }

        async fn on_auth(
            &mut self,
            _client: &RoomClient,
            _options: &Value,
            auth: &Value,
        ) -> Result<Value, agoraeus_core::JoinError> {
            if auth.get("token").and_then(Value::as_str) == Some("secret") {
                Ok(auth.clone())
            } else {
                Err(agoraeus_core::JoinError::auth("missing token"))
            }
        }

        async fn on_join(
            &mut self,
            client: &RoomClient,
            _options: &Value,
            auth: &Value,
        ) -> Result<(), agoraeus_core::JoinError> {
            if client.auth.get("token") == auth.get("token") {
                Ok(())
            } else {
                Err(agoraeus_core::JoinError::auth(
                    "auth data was not propagated",
                ))
            }
        }
    }

    #[tokio::test]
    async fn auth_failure_is_reported() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = Server::new();
        server.define("auth", || {
            Box::new(AuthRoom {
                state: TestState {
                    items: ArraySchema::new(),
                },
            })
        });
        tokio::spawn(async move {
            let _ = server.listen_on(listener).await;
        });

        let unauthorized = agoraeus_client::Client::new(format!("http://{addr}"));
        let error = unauthorized
            .join_or_create("auth", Value::Map(Vec::new()))
            .await
            .err()
            .expect("join without auth should fail");
        match error {
            agoraeus_client::Error::MatchMake { code, .. } => {
                assert_eq!(code, agoraeus_protocol::error_code::AUTH_FAILED);
            }
            other => panic!("unexpected error: {other}"),
        }

        let authorized =
            agoraeus_client::Client::new(format!("http://{addr}")).with_token("secret");
        let mut room = authorized
            .join_or_create("auth", Value::Map(Vec::new()))
            .await
            .unwrap();
        room.leave().await.unwrap();
    }

    #[tokio::test]
    async fn room_capacity_is_enforced() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = Server::new();
        server.define("small", || Box::new(TestRoom::new()));
        tokio::spawn(async move {
            let _ = server.listen_on(listener).await;
        });

        let client = agoraeus_client::Client::new(format!("http://{addr}"));
        let mut first = client
            .join_or_create("small", Value::Map(Vec::new()))
            .await
            .unwrap();
        let room_id = first.reservation.room_id.clone();

        let error = client
            .join_by_id(&room_id, Value::Map(Vec::new()))
            .await
            .err()
            .expect("second join should fail");
        match error {
            agoraeus_client::Error::MatchMake { code, .. } => {
                assert_eq!(
                    code,
                    agoraeus_protocol::error_code::MATCHMAKE_INVALID_ROOM_ID
                );
            }
            other => panic!("unexpected error: {other}"),
        }

        first.leave().await.unwrap();
    }

    #[tokio::test]
    async fn join_without_an_available_room_returns_521() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = Server::new();
        server.define("test", || Box::new(TestRoom::new()));
        tokio::spawn(async move {
            let _ = server.listen_on(listener).await;
        });

        let client = agoraeus_client::Client::new(format!("http://{addr}"));
        let error = client
            .join("test", Value::Map(Vec::new()))
            .await
            .err()
            .expect("join must fail with no room");
        match error {
            agoraeus_client::Error::MatchMake { code, .. } => {
                assert_eq!(
                    code,
                    agoraeus_protocol::error_code::MATCHMAKE_INVALID_CRITERIA
                );
            }
            other => panic!("unexpected error: {other}"),
        }
    }

    #[tokio::test]
    async fn join_by_id_rejects_locked_room() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = Server::new();
        let matchmaker = server.matchmaker().clone();
        server.define("control", || Box::new(ControlRoom::new()));
        tokio::spawn(async move {
            let _ = server.listen_on(listener).await;
        });

        let client = agoraeus_client::Client::new(format!("http://{addr}"));
        let room = client
            .join_or_create("control", Value::Map(Vec::new()))
            .await
            .unwrap();
        let room_id = room.reservation.room_id.clone();
        matchmaker
            .room(&room_id)
            .expect("local room")
            .control()
            .lock();

        let error = client
            .join_by_id(&room_id, Value::Map(Vec::new()))
            .await
            .err()
            .expect("locked room must reject joinById");
        match error {
            agoraeus_client::Error::MatchMake { code, .. } => {
                assert_eq!(
                    code,
                    agoraeus_protocol::error_code::MATCHMAKE_INVALID_ROOM_ID
                );
            }
            other => panic!("unexpected error: {other}"),
        }
        drop(room);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_joins_do_not_overbook_a_room() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = Server::new();
        server.define("small", || Box::new(TestRoom::new()));
        tokio::spawn(async move {
            let _ = server.listen_on(listener).await;
        });

        let client = agoraeus_client::Client::new(format!("http://{addr}"));
        let first = client
            .join_or_create("small", Value::Map(Vec::new()))
            .await
            .unwrap();
        let room_id = first.reservation.room_id.clone();

        let mut attempts = Vec::new();
        for _ in 0..10 {
            let client = agoraeus_client::Client::new(format!("http://{addr}"));
            let room_id = room_id.clone();
            attempts.push(async move { client.join_by_id(&room_id, Value::Map(Vec::new())).await });
        }
        let results = futures_util::future::join_all(attempts).await;
        let successes = results.iter().filter(|result| result.is_ok()).count();
        assert_eq!(successes, 0, "the room already has its only seat reserved");
        assert!(results.iter().all(|result| {
            matches!(
                result,
                Err(agoraeus_client::Error::MatchMake {
                    code: agoraeus_protocol::error_code::MATCHMAKE_INVALID_ROOM_ID,
                    ..
                })
            )
        }));

        drop(first);
    }
    #[tokio::test]
    async fn room_context_broadcasts_to_joined_clients() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = Server::new();
        server.define("context", || Box::new(ContextRoom::new()));
        tokio::spawn(async move {
            let _ = server.listen_on(listener).await;
        });

        let client = agoraeus_client::Client::new(format!("http://{addr}"));
        let mut room = client
            .join_or_create("context", Value::Map(Vec::new()))
            .await
            .unwrap();
        let event = tokio::time::timeout(Duration::from_secs(2), async {
            let mut welcome = None;
            loop {
                match room.next_event().await.unwrap() {
                    Some(RoomEvent::Message {
                        message_type: MessageType::String(kind),
                        data,
                    }) if kind == "welcome" => welcome = Some(data),
                    Some(RoomEvent::Message {
                        message_type: MessageType::String(kind),
                        data,
                    }) if kind == "timer" => break (welcome, data),
                    Some(_) => continue,
                    None => panic!("connection closed before timer"),
                }
            }
        })
        .await
        .expect("broadcast/timer timed out");
        assert_eq!(
            event.0,
            Some(Value::Map(vec![(
                Value::Str("kind".into()),
                Value::Str("joined".into())
            )]))
        );
        assert_eq!(event.1, Value::Int(7));
        room.leave().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn room_context_sends_directly_and_disposes_room() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = Server::new();
        server.define("context", || Box::new(ContextRoom::new()));
        tokio::spawn(async move {
            let _ = server.listen_on(listener).await;
        });

        let client = agoraeus_client::Client::new(format!("http://{addr}"));
        let mut room = client
            .join_or_create("context", Value::Map(Vec::new()))
            .await
            .unwrap();
        room.send("direct", &Value::Nil).await.unwrap();

        let got = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                match room.next_event().await.unwrap() {
                    Some(RoomEvent::Message {
                        message_type: MessageType::String(kind),
                        data,
                    }) if kind == "direct" => break data,
                    Some(_) => continue,
                    None => panic!("closed before direct message"),
                }
            }
        })
        .await
        .expect("direct message timed out");
        assert_eq!(got, Value::Str("ok".into()));

        room.send("destroy", &Value::Nil).await.unwrap();
        let left = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                match room.next_event().await.unwrap() {
                    Some(RoomEvent::Left) => break true,
                    Some(_) => continue,
                    None => break true,
                }
            }
        })
        .await
        .expect("room did not close after destroy");
        assert!(left);
    }
}
