use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use agoraeus_protocol::msgpack::Value;
use agoraeus_protocol::{ClientFrame, MessageType};
use agoraeus_schema::{
    Schema, SchemaType, build_handshake, capture, encode_patch, encode_snapshot_full,
};
use async_trait::async_trait;
use tokio::sync::{mpsc, oneshot};
use tokio::time::Instant;

use crate::client::{Client, Outbound};
use crate::input::{InputBuffer, InputDecoder, InputFrame, InputOptions};

/// An error raised while a client is joining a room.
#[derive(Debug, Clone)]
pub struct JoinError {
    pub code: u32,
    pub message: String,
}

impl JoinError {
    pub fn auth(message: impl Into<String>) -> Self {
        Self {
            code: agoraeus_protocol::error_code::AUTH_FAILED,
            message: message.into(),
        }
    }

    pub fn application(message: impl Into<String>) -> Self {
        Self {
            code: agoraeus_protocol::error_code::APPLICATION_ERROR,
            message: message.into(),
        }
    }

    pub fn room_full() -> Self {
        Self {
            code: agoraeus_protocol::error_code::MATCHMAKE_UNHANDLED,
            message: "room is full".to_string(),
        }
    }
}

impl std::fmt::Display for JoinError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} (code {})", self.message, self.code)
    }
}

impl std::error::Error for JoinError {}

/// Reply produced by `Room::on_request`.
#[derive(Debug, Clone)]
pub enum RequestOutcome {
    /// Reply with `OK`, optionally carrying a payload.
    Ok(Option<Value>),
    /// Reply with `REJECTED` and a reason.
    Rejected(Value),
    /// Reply with `ERROR` and a structured `{ name, message, code? }` payload.
    Error(RequestError),
}

#[derive(Debug, Clone)]
pub struct RequestError {
    pub name: String,
    pub message: String,
    pub code: Option<i64>,
}

impl RequestError {
    pub fn new(name: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            message: message.into(),
            code: None,
        }
    }
}

/// Shared room flags exposed to matchmaking. A room receives this handle
/// through [`Room::set_control`] and may lock itself or publish metadata.
#[derive(Clone, Default)]
pub struct RoomControl {
    inner: Arc<RoomControlInner>,
}

#[derive(Default)]
struct RoomControlInner {
    locked: AtomicBool,
    private: AtomicBool,
    unlisted: AtomicBool,
    metadata: std::sync::RwLock<Option<serde_json::Value>>,
}

impl RoomControl {
    pub fn lock(&self) {
        self.inner.locked.store(true, Ordering::Release);
    }

    pub fn unlock(&self) {
        self.inner.locked.store(false, Ordering::Release);
    }

    pub fn is_locked(&self) -> bool {
        self.inner.locked.load(Ordering::Acquire)
    }

    pub fn set_private(&self, private: bool) {
        self.inner.private.store(private, Ordering::Release);
    }

    pub fn is_private(&self) -> bool {
        self.inner.private.load(Ordering::Acquire)
    }

    pub fn set_unlisted(&self, unlisted: bool) {
        self.inner.unlisted.store(unlisted, Ordering::Release);
    }

    pub fn is_unlisted(&self) -> bool {
        self.inner.unlisted.load(Ordering::Acquire)
    }

    pub fn set_metadata(&self, metadata: serde_json::Value) {
        *self
            .inner
            .metadata
            .write()
            .expect("room metadata lock poisoned") = Some(metadata);
    }

    pub fn metadata(&self) -> Option<serde_json::Value> {
        self.inner
            .metadata
            .read()
            .expect("room metadata lock poisoned")
            .clone()
    }
}

/// A room implementation. One instance lives inside one tokio task.
#[async_trait]
pub trait Room: Send + 'static {
    /// Mutable access to the room state. The actor snapshots it every patch
    /// tick and sends `ROOM_STATE_PATCH`; newly joined clients receive a full
    /// `ROOM_STATE`.
    fn state(&mut self) -> &mut dyn Schema;

    async fn on_create(&mut self, _options: &Value) {}

    /// Receives the shared control handle before `on_create` runs. Rooms can
    /// call `lock`, `set_private`, `set_unlisted`, or `set_metadata`.
    fn set_control(&mut self, _control: RoomControl) {}

    /// Called before `on_join`, with the auth data from the matchmaking HTTP
    /// request. The returned value is exposed as `client.auth` and passed to
    /// `on_join`, mirroring Colyseus' auth flow. Return an error to refuse.
    async fn on_auth(
        &mut self,
        _client: &Client,
        _options: &Value,
        _auth: &Value,
    ) -> Result<Value, JoinError> {
        Ok(Value::Nil)
    }

    async fn on_join(
        &mut self,
        _client: &Client,
        _options: &Value,
        _auth: &Value,
    ) -> Result<(), JoinError> {
        Ok(())
    }

    async fn on_leave(&mut self, _client: &Client, _consented: bool) {
        let _ = _consented;
    }

    /// Called when a joined client's transport drops without a consented
    /// `LEAVE_ROOM`. The seat may still reconnect during the reconnection
    /// window; `on_leave` follows immediately after this hook.
    async fn on_drop(&mut self, _client: &Client, _code: Option<u16>) {}

    /// Reconnection window for a dropped client. Return `None` to release the
    /// seat immediately. Consented leaves are never reconnectable.
    fn allow_reconnection(&self, _client: &Client, consented: bool) -> Option<Duration> {
        if consented {
            None
        } else {
            Some(Duration::from_secs(30))
        }
    }

    /// Called when a dropped client successfully reconnects and reuses its
    /// original seat.
    async fn on_reconnect(&mut self, _client: &Client) {}

    /// Called immediately before the room's state patch is captured. Useful for
    /// final state mutations such as clocks or derived values.
    async fn on_before_patch(&mut self) {}

    /// Invoked when a synchronous room hook panics. The panic is caught at the
    /// actor boundary so one bad message does not take down the room task.
    async fn on_uncaught_exception(&mut self, _message: String) {}

    fn on_message(&mut self, _client: &Client, _message_type: &MessageType, _data: &Value) {}

    fn on_message_bytes(&mut self, _client: &Client, _message_type: &str, _payload: &[u8]) {}

    /// Deprecated `ROOM_DATA_SCHEMA` payload. The bytes are the schema-encoded
    /// message body; no reflection metadata is assumed here.
    fn on_message_schema(
        &mut self,
        _client: &Client,
        _message_type: &MessageType,
        _payload: &[u8],
    ) {
    }

    /// Optional schema type registered for a legacy `ROOM_DATA_SCHEMA`
    /// message. Returning `Some` enables automatic flat-primitive decoding.
    fn message_schema(&self, _message_type: &MessageType) -> Option<SchemaType> {
        None
    }

    /// Called with a fully decoded legacy schema message (including nested
    /// schemas and collections). The room supplies the schema through
    /// [`Room::message_schema`].
    fn on_message_schema_value(
        &mut self,
        _client: &Client,
        _message_type: &MessageType,
        _value: &serde_json::Value,
    ) {
    }

    /// Called with the automatically decoded flat-primitive schema message.
    fn on_message_schema_typed(
        &mut self,
        _client: &Client,
        _message_type: &MessageType,
        _frame: &InputFrame,
    ) {
    }

    /// Raw `ROOM_INPUT_RELIABLE` / `ROOM_INPUT_UNRELIABLE` body. The official
    /// SDK sends schema-encoded input bytes; applications can decode them with
    /// their own generated input schema. `timed` means a TIMED stamp prefix is
    /// present in the body.
    fn on_input(&mut self, _client: &Client, _reliable: bool, _timed: bool, _payload: &[u8]) {}

    /// Optional typed input schema. When set, the server advertises an
    /// `INPUT_REFLECTION` handshake section and also dispatches decoded frames
    /// to [`Room::on_input_typed`]. The schema must contain only primitive
    /// fields (the same restriction as Colyseus' `InputEncoder`).
    fn input_type(&self) -> Option<SchemaType> {
        None
    }

    /// Advertised to the client through the `INPUT_OPTIONS` handshake section.
    /// The default asks clients to stamp reliable input with a reckon time;
    /// override this to disable stamps or request render timestamps too.
    fn input_options(&self) -> InputOptions {
        InputOptions::reckon()
    }

    /// Called in addition to [`Room::on_input`] when `input_type` is set and the
    /// packet could be decoded. `input` is a snapshot of all fields after the
    /// packet has been applied.
    fn on_input_typed(
        &mut self,
        _client: &Client,
        _reliable: bool,
        _timed: bool,
        _input: &InputFrame,
    ) {
    }

    /// Called after an accepted input frame is appended to the client's
    /// bounded replay buffer. Applications can call `buffer.replay()` or
    /// `buffer.replay_from(seq)` here for server-side reconciliation.
    fn on_input_buffered(&mut self, _client: &Client, _buffer: &InputBuffer) {}

    /// Handles a `ROOM_REQUEST`. A room without an explicit request handler
    /// replies with the Colyseus `no_handler` error.
    fn on_request(
        &mut self,
        _client: &Client,
        _message_type: &MessageType,
        _data: &Value,
    ) -> RequestOutcome {
        RequestOutcome::Error(RequestError::new("no_handler", "no handler for request"))
    }

    fn on_update(&mut self, _dt: f32) {}

    /// Called once when the room actor stops. Runs after the last client has
    /// been disconnected and before the room task exits.
    async fn on_dispose(&mut self) {}

    fn max_clients(&self) -> usize {
        16
    }

    fn patch_rate_ms(&self) -> u64 {
        50
    }
}

pub(crate) enum RoomCommand {
    Join {
        session_id: String,
        token: String,
        options: Value,
        auth: Value,
        tx: mpsc::UnboundedSender<Outbound>,
        reply: oneshot::Sender<Result<(), JoinError>>,
    },
    Message {
        session_id: String,
        bytes: Vec<u8>,
    },
    Disconnect {
        session_id: String,
        consented: bool,
    },
    IsReconnectable {
        session_id: String,
        reply: oneshot::Sender<bool>,
    },
    Shutdown,
}

struct ClientRecord {
    client: Client,
    token: String,
    joined: bool,
    disconnected_at: Option<Instant>,
    reconnect_deadline: Option<Instant>,
    decoder: agoraeus_protocol::msgpack::Decoder,
    input_decoder: Option<InputDecoder>,
    input_buffer: InputBuffer,
}

/// Handle used by the matchmaker and the websocket layer to talk to a room.
#[derive(Clone)]
pub struct RoomHandle {
    pub room_id: String,
    pub name: String,
    pub process_id: String,
    pub max_clients: usize,
    pub(crate) created_at: Instant,
    tx: mpsc::UnboundedSender<RoomCommand>,
    clients: Arc<AtomicUsize>,
    slots: Arc<AtomicUsize>,
    closed: Arc<AtomicBool>,
    control: RoomControl,
}

fn decrement_slot(slots: &AtomicUsize) {
    let mut current = slots.load(Ordering::Acquire);
    loop {
        if current == 0 {
            return;
        }
        match slots.compare_exchange_weak(current, current - 1, Ordering::AcqRel, Ordering::Relaxed)
        {
            Ok(_) => return,
            Err(actual) => current = actual,
        }
    }
}

impl RoomHandle {
    pub fn client_count(&self) -> usize {
        self.clients.load(Ordering::Relaxed)
    }

    pub fn is_full(&self) -> bool {
        self.slots.load(Ordering::Relaxed) >= self.max_clients
    }

    pub fn slot_count(&self) -> usize {
        self.slots.load(Ordering::Relaxed)
    }

    pub fn control(&self) -> RoomControl {
        self.control.clone()
    }

    /// Reserves one seat before a websocket connection consumes it. This keeps
    /// concurrent matchmake requests from overbooking a room.
    pub fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    pub fn try_reserve_slot(&self) -> bool {
        if self.is_closed() {
            return false;
        }
        let mut current = self.slots.load(Ordering::Relaxed);
        loop {
            if current >= self.max_clients {
                return false;
            }
            match self.slots.compare_exchange_weak(
                current,
                current + 1,
                Ordering::AcqRel,
                Ordering::Relaxed,
            ) {
                Ok(_) => {
                    if self.is_closed() {
                        self.release_reservation();
                        return false;
                    }
                    return true;
                }
                Err(actual) => current = actual,
            }
        }
    }

    /// Releases a reservation that never became a connected client.
    pub fn release_reservation(&self) {
        decrement_slot(&self.slots);
    }

    pub async fn join(
        &self,
        session_id: String,
        token: String,
        options: Value,
        auth: Value,
        tx: mpsc::UnboundedSender<Outbound>,
    ) -> Result<(), JoinError> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.tx
            .send(RoomCommand::Join {
                session_id,
                token,
                options,
                auth,
                tx,
                reply: reply_tx,
            })
            .map_err(|_| JoinError::application("room is closed"))?;
        reply_rx
            .await
            .map_err(|_| JoinError::application("room is closed"))?
    }

    pub fn send_message(&self, session_id: impl Into<String>, bytes: Vec<u8>) {
        let _ = self.tx.send(RoomCommand::Message {
            session_id: session_id.into(),
            bytes,
        });
    }

    pub fn disconnect(&self, session_id: impl Into<String>, consented: bool) {
        let _ = self.tx.send(RoomCommand::Disconnect {
            session_id: session_id.into(),
            consented,
        });
    }

    pub async fn is_reconnectable(&self, session_id: impl Into<String>) -> bool {
        let (reply, rx) = oneshot::channel();
        if self
            .tx
            .send(RoomCommand::IsReconnectable {
                session_id: session_id.into(),
                reply,
            })
            .is_err()
        {
            return false;
        }
        rx.await.unwrap_or(false)
    }

    pub fn shutdown(&self) {
        self.closed.store(true, Ordering::Release);
        let _ = self.tx.send(RoomCommand::Shutdown);
    }
}

fn panic_message(payload: Box<dyn std::any::Any + Send>) -> String {
    if let Some(message) = payload.downcast_ref::<&str>() {
        (*message).to_string()
    } else if let Some(message) = payload.downcast_ref::<String>() {
        message.clone()
    } else {
        "room hook panicked".to_string()
    }
}

/// Spawns the room actor. `on_create` is called before the first command is
/// processed, so it can initialize state without holding any lock.
pub fn spawn_room(
    mut room: Box<dyn Room>,
    room_id: String,
    name: String,
    process_id: String,
    options: Value,
) -> RoomHandle {
    let max_clients = room.max_clients();
    let patch_ms = room.patch_rate_ms().max(1);
    let (tx, mut rx) = mpsc::unbounded_channel();
    let clients = Arc::new(AtomicUsize::new(0));
    let slots = Arc::new(AtomicUsize::new(0));
    let closed = Arc::new(AtomicBool::new(false));
    let control = RoomControl::default();
    room.set_control(control.clone());
    let handle = RoomHandle {
        room_id: room_id.clone(),
        name,
        process_id,
        max_clients,
        created_at: Instant::now(),
        tx,
        clients: clients.clone(),
        slots: slots.clone(),
        closed: closed.clone(),
        control,
    };

    tokio::spawn(async move {
        room.on_create(&options).await;

        let root = room.state().schema_type();
        let handshake = build_handshake(root);
        let input_type = room.input_type();
        let input_options = room.input_options();
        let input_reflection = input_type.map(build_handshake);
        let input_options_section = input_type.map(|_| input_options.encode());
        let mut connected: HashMap<String, ClientRecord> = HashMap::new();
        // Colyseus clients keep their ref-id map across full state frames.
        // Use a room-lifetime monotonic ref sequence for every frame we send.
        let mut next_ref: u64 = 0;
        let mut last_snapshot: Option<agoraeus_schema::Snapshot> = None;
        let mut ticker = tokio::time::interval_at(
            Instant::now() + Duration::from_millis(patch_ms),
            Duration::from_millis(patch_ms),
        );

        loop {
            tokio::select! {
                command = rx.recv() => {
                    let Some(command) = command else { break };
                    match command {
                        RoomCommand::Join { session_id, token, options, auth, tx, reply } => {
                            if connected.len() >= max_clients && !connected.contains_key(&session_id) {
                                let error = JoinError::room_full();
                                let _ = tx.send(Outbound::Bytes(Arc::new(agoraeus_protocol::encode_error(error.code, &error.message))));
                                let _ = tx.send(Outbound::Close { code: 4002, reason: error.message.clone() });
                                let _ = reply.send(Err(error));
                                continue;
                            }
                            if let Some(record) = connected.get(&session_id) {
                                if record.disconnected_at.is_none() || record.token != token {
                                    let error = JoinError::application("session already joined");
                                    let _ = reply.send(Err(error));
                                    continue;
                                }
                            }

                            let reconnecting = connected
                                .get(&session_id)
                                .map(|record| record.disconnected_at.is_some())
                                .unwrap_or(false);
                            let auth_data = if reconnecting {
                                auth.clone()
                            } else {
                                match room
                                    .on_auth(
                                        &Client::new(session_id.clone(), Value::Nil, tx.clone()),
                                        &options,
                                        &auth,
                                    )
                                    .await
                                {
                                    Ok(data) => data,
                                    Err(error) => {
                                        let client =
                                            Client::new(session_id.clone(), Value::Nil, tx);
                                        client.send_raw(agoraeus_protocol::encode_error(
                                            error.code,
                                            &error.message,
                                        ));
                                        client.close(4002, error.message.clone());
                                        let _ = reply.send(Err(error));
                                        continue;
                                    }
                                }
                            };
                            let client = Client::new(session_id.clone(), auth_data.clone(), tx);
                            if reconnecting {
                                room.on_reconnect(&client).await;
                            }
                            if !reconnecting {
                                if let Err(error) = room.on_join(&client, &options, &auth_data).await {
                                    client.send_raw(agoraeus_protocol::encode_error(error.code, &error.message));
                                    client.close(4002, error.message.clone());
                                    let _ = reply.send(Err(error));
                                    continue;
                                }
                            }

                            let (snapshot, next) = {
                                let state = room.state();
                                capture(state, next_ref, last_snapshot.as_ref())
                            };
                            next_ref = next;
                            if last_snapshot.as_ref() != Some(&snapshot) {
                                let patch = match &last_snapshot {
                                    Some(previous) => encode_patch(previous, &snapshot),
                                    None => encode_snapshot_full(&snapshot),
                                };
                                if !patch.is_empty() {
                                    let frame =
                                        Arc::new(agoraeus_protocol::encode_state_patch(&patch));
                                    for record in connected.values() {
                                        if record.joined {
                                            record.client.send_shared(frame.clone());
                                        }
                                    }
                                }
                                last_snapshot = Some(snapshot);
                            }

                            let mut sections = Vec::new();
                            if let Some(reflection) = &input_reflection {
                                sections.push((1u8, reflection.clone()));
                            }
                            if let Some(options) = &input_options_section {
                                sections.push((2u8, options.clone()));
                            }
                            client.send_raw(agoraeus_protocol::encode_join(
                                &token,
                                "schema",
                                &handshake,
                                &sections,
                            ));
                            let decoder = connected
                                .remove(&session_id)
                                .map(|record| record.decoder)
                                .unwrap_or_default();
                            connected.insert(
                                session_id.clone(),
                                ClientRecord {
                                    client,
                                    token,
                                    joined: false,
                                    disconnected_at: None,
                                    reconnect_deadline: None,
                                    decoder,
                                    input_decoder: input_type
                                        .map(|schema| InputDecoder::new(schema, input_options)),
                                    input_buffer: InputBuffer::new(128),
                                },
                            );
                            clients.store(connected.values().filter(|record| record.disconnected_at.is_none()).count(), Ordering::Relaxed);
                            let _ = reply.send(Ok(()));
                        }
                        RoomCommand::Message { session_id, bytes } => {
                            tracing::debug!(len = bytes.len(), "room command message");
                            let Some(record) = connected.get_mut(&session_id) else { continue };
                            let parsed = agoraeus_protocol::parse_client_frame_with(&bytes, &mut record.decoder);
                            tracing::debug!(?parsed, "parsed client frame");
                            match parsed {
                                Ok(ClientFrame::JoinAck) => {
                                    if !record.joined {
                                        record.joined = true;
                                        record.disconnected_at = None;
                                        record.reconnect_deadline = None;
                                        let (snapshot, next) = {
                                            let state = room.state();
                                            capture(state, next_ref, last_snapshot.as_ref())
                                        };
                                        next_ref = next;
                                        let full = encode_snapshot_full(&snapshot);
                                        record
                                            .client
                                            .send_raw(agoraeus_protocol::encode_state(&full));
                                        last_snapshot = Some(snapshot);
                                    }
                                }
                                Ok(ClientFrame::Ping) => {
                                    record.client.send_raw(vec![agoraeus_protocol::PING]);
                                }
                                Ok(ClientFrame::Leave) => {
                                    let client = record.client.clone();
                                    record.client.close(agoraeus_protocol::close_code::CONSENTED, "");
                                    connected.remove(&session_id);
                                    clients.store(connected.len(), Ordering::Relaxed);
                                    decrement_slot(&slots);
                                    room.on_leave(&client, true).await;
                                }
                                Ok(ClientFrame::RoomData { message_type, data }) => {
                                    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(
                                        || room.on_message(&record.client, &message_type, &data),
                                    ));
                                    if let Err(payload) = result {
                                        room.on_uncaught_exception(panic_message(payload)).await;
                                    }
                                }
                                Ok(ClientFrame::RoomDataBytes { message_type, payload }) => {
                                    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(
                                        || room.on_message_bytes(&record.client, &message_type, &payload),
                                    ));
                                    if let Err(payload) = result {
                                        room.on_uncaught_exception(panic_message(payload)).await;
                                    }
                                }
                                Ok(ClientFrame::RoomDataSchema { message_type, payload }) => {
                                    room.on_message_schema(&record.client, &message_type, &payload);
                                    if let Some(schema) = room.message_schema(&message_type) {
                                        match agoraeus_schema::decode_schema_message(schema, &payload)
                                        {
                                            Ok(value) => room.on_message_schema_value(
                                                &record.client,
                                                &message_type,
                                                &value,
                                            ),
                                            Err(error) => tracing::debug!(
                                                %error,
                                                "unable to decode nested schema message"
                                            ),
                                        }
                                        let mut decoder =
                                            InputDecoder::new(schema, InputOptions::default());
                                        match decoder.decode_packet(true, false, &payload) {
                                            Ok(frames) => {
                                                for frame in frames {
                                                    room.on_message_schema_typed(
                                                        &record.client,
                                                        &message_type,
                                                        &frame,
                                                    );
                                                }
                                            }
                                            Err(error) => {
                                                tracing::debug!(
                                                    %error,
                                                    "unable to decode legacy schema message"
                                                );
                                            }
                                        }
                                    }
                                }
                                Ok(ClientFrame::Input { reliable, timed, payload }) => {
                                    room.on_input(&record.client, reliable, timed, &payload);
                                    if let Some(input_decoder) = record.input_decoder.as_mut() {
                                        match input_decoder.decode_packet(reliable, timed, &payload) {
                                            Ok(frames) => {
                                                for input in frames {
                                                    if record.input_buffer.push(input.clone()) {
                                                        room.on_input_buffered(
                                                            &record.client,
                                                            &record.input_buffer,
                                                        );
                                                        room.on_input_typed(
                                                            &record.client,
                                                            reliable,
                                                            timed,
                                                            &input,
                                                        );
                                                    }
                                                }
                                            }
                                            Err(error) => {
                                                tracing::debug!(%error, "failed to decode input packet");
                                            }
                                        }
                                    }
                                }
                                Ok(ClientFrame::Request { request_id, message_type, data }) => {
                                    let (status, payload) = match room
                                        .on_request(&record.client, &message_type, &data)
                                    {
                                        RequestOutcome::Ok(payload) => (
                                            agoraeus_protocol::response_status::OK,
                                            payload,
                                        ),
                                        RequestOutcome::Rejected(reason) => (
                                            agoraeus_protocol::response_status::REJECTED,
                                            Some(reason),
                                        ),
                                        RequestOutcome::Error(error) => {
                                            let mut entries = vec![
                                                (
                                                    Value::Str("name".into()),
                                                    Value::Str(error.name),
                                                ),
                                                (
                                                    Value::Str("message".into()),
                                                    Value::Str(error.message),
                                                ),
                                            ];
                                            if let Some(code) = error.code {
                                                entries.push((
                                                    Value::Str("code".into()),
                                                    Value::Int(code),
                                                ));
                                            }
                                            (
                                                agoraeus_protocol::response_status::ERROR,
                                                Some(Value::Map(entries)),
                                            )
                                        }
                                    };
                                    record.client.send_raw(agoraeus_protocol::encode_response(
                                        request_id,
                                        status,
                                        payload.as_ref(),
                                    ));
                                }
                                Ok(ClientFrame::Unknown { .. }) => {}
                                Err(message) => {
                                    record.client.send_raw(agoraeus_protocol::encode_error(
                                        agoraeus_protocol::error_code::INVALID_PAYLOAD,
                                        &message,
                                    ));
                                    record.client.close(4002, message);
                                    connected.remove(&session_id);
                                    decrement_slot(&slots);
                                    clients.store(connected.len(), Ordering::Relaxed);
                                }
                            }
                        }
                        RoomCommand::Disconnect { session_id, consented } => {
                            let mut remove = false;
                            if let Some(record) = connected.get_mut(&session_id) {
                                if record.disconnected_at.is_none() {
                                    if record.joined {
                                        record.joined = false;
                                        room.on_drop(&record.client, None).await;
                                        room.on_leave(&record.client, consented).await;
                                        if consented {
                                            remove = true;
                                        } else {
                                            let now = Instant::now();
                                            record.disconnected_at = Some(now);
                                            record.reconnect_deadline = room
                                                .allow_reconnection(&record.client, false)
                                                .map(|duration| now + duration);
                                            remove = record.reconnect_deadline.is_none();
                                        }
                                    } else {
                                        room.on_leave(&record.client, consented).await;
                                        remove = true;
                                    }
                                }
                            }
                            if remove {
                                connected.remove(&session_id);
                                decrement_slot(&slots);
                            }
                            clients.store(connected.values().filter(|record| record.disconnected_at.is_none()).count(), Ordering::Relaxed);
                        }
                        RoomCommand::IsReconnectable { session_id, reply } => {
                            let reconnectable = connected
                                .get(&session_id)
                                .map(|record| record.reconnect_deadline.is_some())
                                .unwrap_or(false);
                            let _ = reply.send(reconnectable);
                        }
                        RoomCommand::Shutdown => {
                            for record in connected.values() {
                                record.client.close(agoraeus_protocol::close_code::SERVER_SHUTDOWN, "server shutdown");
                            }
                            break;
                        }
                    }
                }
                _ = ticker.tick() => {
                    room.on_before_patch().await;
                    let now = Instant::now();
                    let expired: Vec<String> = connected
                        .iter()
                        .filter(|(_, record)| {
                            record
                                .reconnect_deadline
                                .map(|deadline| now >= deadline)
                                .unwrap_or(false)
                        })
                        .map(|(session_id, _)| session_id.clone())
                        .collect();
                    for session_id in &expired {
                        connected.remove(session_id);
                        decrement_slot(&slots);
                    }
                    if !expired.is_empty() {
                        clients.store(
                            connected
                                .values()
                                .filter(|record| record.disconnected_at.is_none())
                                .count(),
                            Ordering::Relaxed,
                        );
                    }
                    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        room.on_update((patch_ms as f32) / 1000.0);
                    }));
                    if let Err(payload) = result {
                        room.on_uncaught_exception(panic_message(payload)).await;
                    }
                    if connected.values().any(|record| record.joined) {
                        let (snapshot, next) = {
                            let state = room.state();
                            capture(state, next_ref, last_snapshot.as_ref())
                        };
                        next_ref = next;
                        if last_snapshot.as_ref() != Some(&snapshot) {
                            let patch = match &last_snapshot {
                                Some(previous) => encode_patch(previous, &snapshot),
                                None => encode_snapshot_full(&snapshot),
                            };
                            if !patch.is_empty() {
                                let frame =
                                    Arc::new(agoraeus_protocol::encode_state_patch(&patch));
                                for record in connected.values() {
                                    if record.joined {
                                        record.client.send_shared(frame.clone());
                                    }
                                }
                            }
                            last_snapshot = Some(snapshot);
                        }
                    }
                }
            }
        }
        room.on_dispose().await;
    });

    handle
}
