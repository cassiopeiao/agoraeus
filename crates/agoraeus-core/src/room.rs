use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use agoraeus_protocol::msgpack::Value;
use agoraeus_protocol::{ClientFrame, MessageType};
use agoraeus_schema::{
    Schema, SchemaType, build_handshake, capture, encode_patch, encode_snapshot_full,
};
use futures_util::FutureExt;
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

/// A joined client as seen by [`RoomContext`].
#[derive(Clone, Debug)]
pub struct ClientInfo {
    pub session_id: String,
    pub auth: Value,
    pub reconnection_token: String,
}

/// A cloneable handle to the room actor. Pass it to the room through
/// [`Room::set_context`] to broadcast messages or inspect connected clients
/// from inside lifecycle hooks.
#[derive(Clone)]
pub struct RoomContext {
    room_id: Arc<RwLock<String>>,
    room_name: String,
    tx: mpsc::UnboundedSender<RoomCommand>,
    clients: Arc<RwLock<Vec<ClientInfo>>>,
    max_clients: Arc<AtomicUsize>,
    auto_dispose: Arc<AtomicBool>,
    control: RoomControl,
    timers: Arc<std::sync::Mutex<std::collections::HashMap<u64, tokio::task::JoinHandle<()>>>>,
    #[cfg(feature = "redis")]
    presence: Option<Arc<crate::redis::RedisBackend>>,
}

impl RoomContext {
    pub fn room_id(&self) -> String {
        self.room_id.read().expect("room id lock poisoned").clone()
    }

    pub fn room_name(&self) -> &str {
        &self.room_name
    }

    /// Override the room id during `on_create`, mirroring Colyseus'
    /// `this.roomId = ...` setter. The final id is used for matchmaking,
    /// listings, and the WebSocket endpoint.
    pub fn set_room_id(&self, room_id: impl Into<String>) {
        *self.room_id.write().expect("room id lock poisoned") = room_id.into();
    }

    /// Broadcast a msgpack message to every joined client.
    pub fn broadcast(&self, message_type: impl Into<MessageType>, data: Value) {
        self.send_broadcast(message_type.into(), Some(data), None, false);
    }

    /// Broadcast a message with no payload bytes (the official SDK receives
    /// `undefined` for the payload).
    pub fn broadcast_empty(&self, message_type: impl Into<MessageType>) {
        self.send_broadcast(message_type.into(), None, None, false);
    }

    /// Broadcast a message to every joined client except `except_session_id`.
    pub fn broadcast_except(
        &self,
        except_session_id: impl Into<String>,
        message_type: impl Into<MessageType>,
        data: Value,
    ) {
        self.send_broadcast(
            message_type.into(),
            Some(data),
            Some(except_session_id.into()),
            false,
        );
    }

    /// Broadcast after the next state patch is sent. Matches Colyseus'
    /// `{ afterNextPatch: true }` option.
    pub fn broadcast_after_patch(&self, message_type: impl Into<MessageType>, data: Value) {
        self.send_broadcast(message_type.into(), Some(data), None, true);
    }

    /// Snapshot of currently joined clients.
    pub fn clients(&self) -> Vec<ClientInfo> {
        self.clients
            .read()
            .expect("room clients lock poisoned")
            .clone()
    }

    pub fn client_count(&self) -> usize {
        self.clients
            .read()
            .expect("room clients lock poisoned")
            .len()
    }

    pub fn has_clients(&self) -> bool {
        self.client_count() > 0
    }

    pub fn max_clients(&self) -> usize {
        self.max_clients.load(Ordering::Acquire)
    }

    pub fn auto_dispose(&self) -> bool {
        self.auto_dispose.load(Ordering::Acquire)
    }

    /// Change the room capacity at runtime. Existing clients above the new
    /// limit stay connected; new reservations are rejected.
    pub fn set_max_clients(&self, max_clients: usize) {
        self.max_clients.store(max_clients, Ordering::Release);
    }

    /// Disable or re-enable automatic disposal after the room becomes empty.
    pub fn set_auto_dispose(&self, auto_dispose: bool) {
        self.auto_dispose.store(auto_dispose, Ordering::Release);
    }

    /// Invoke `Room::on_timer(id)` after the given delay.
    pub fn set_timeout(&self, delay: Duration, id: u64) {
        let tx = self.tx.clone();
        let handle = tokio::spawn(async move {
            tokio::time::sleep(delay).await;
            let _ = tx.send(RoomCommand::Timer { id });
        });
        self.replace_timer(id, handle);
    }

    /// Invoke `Room::on_timer(id)` repeatedly until the room closes or
    /// [`RoomContext::clear_interval`] is called.
    pub fn set_interval(&self, period: Duration, id: u64) {
        let tx = self.tx.clone();
        let handle = tokio::spawn(async move {
            let mut ticker = tokio::time::interval(period);
            ticker.tick().await;
            loop {
                if tx.send(RoomCommand::Timer { id }).is_err() {
                    break;
                }
                ticker.tick().await;
            }
        });
        self.replace_timer(id, handle);
    }

    /// Cancel a timeout created by [`RoomContext::set_timeout`].
    pub fn clear_timeout(&self, id: u64) {
        self.clear_timer(id);
    }

    /// Cancel an interval created by [`RoomContext::set_interval`].
    pub fn clear_interval(&self, id: u64) {
        self.clear_timer(id);
    }

    pub fn clear_timer(&self, id: u64) {
        if let Some(handle) = self
            .timers
            .lock()
            .expect("room timers lock poisoned")
            .remove(&id)
        {
            handle.abort();
        }
    }

    fn replace_timer(&self, id: u64, handle: tokio::task::JoinHandle<()>) {
        let mut timers = self.timers.lock().expect("room timers lock poisoned");
        if let Some(previous) = timers.insert(id, handle) {
            previous.abort();
        }
    }

    /// Lock the room for new matchmaking joins. `joinById` still works,
    /// matching Colyseus' `this.lock()`.
    pub fn lock(&self) {
        self.control.lock();
    }

    pub fn unlock(&self) {
        self.control.unlock();
    }

    pub fn set_private(&self, private: bool) {
        self.control.set_private(private);
    }

    pub fn set_unlisted(&self, unlisted: bool) {
        self.control.set_unlisted(unlisted);
    }

    pub fn set_metadata(&self, metadata: serde_json::Value) {
        self.control.set_metadata(metadata);
    }

    pub fn metadata(&self) -> Option<serde_json::Value> {
        self.control.metadata()
    }

    /// Redis presence backend shared with matchmaking, when configured.
    #[cfg(feature = "redis")]
    pub fn presence(&self) -> Option<Arc<crate::redis::RedisBackend>> {
        self.presence.clone()
    }

    pub fn client(&self, session_id: &str) -> Option<ClientInfo> {
        self.clients()
            .into_iter()
            .find(|client| client.session_id == session_id)
    }

    /// Send a message to one client. `after_patch` defers it until the next
    /// state patch has been written, matching `{ afterNextPatch: true }`.
    pub fn send_to(
        &self,
        client: &Client,
        message_type: impl Into<MessageType>,
        data: Option<Value>,
        after_patch: bool,
    ) {
        self.send_to_session(&client.session_id, message_type, data, after_patch);
    }

    /// Send a message to one session id, useful while iterating
    /// [`RoomContext::clients`].
    pub fn send_to_session(
        &self,
        session_id: impl Into<String>,
        message_type: impl Into<MessageType>,
        data: Option<Value>,
        after_patch: bool,
    ) {
        let _ = self.tx.send(RoomCommand::Send {
            session_id: session_id.into(),
            message_type: message_type.into(),
            data,
            after_patch,
        });
    }

    /// Dispose the room and close its connections, matching Colyseus'
    /// `this.disconnect()` / `this.destroy()`.
    pub fn disconnect(&self) {
        let _ = self.tx.send(RoomCommand::Shutdown);
    }

    fn send_broadcast(
        &self,
        message_type: MessageType,
        data: Option<Value>,
        except: Option<String>,
        after_patch: bool,
    ) {
        let _ = self.tx.send(RoomCommand::Broadcast {
            message_type,
            data,
            except,
            after_patch,
        });
    }
}

/// A room implementation. One instance lives inside one tokio task.
///
/// Lifecycle hooks are written as `async fn` in implementations. The trait
/// spells their return types as `impl Future + Send` so the runtime can box
/// them behind the object-safe [`RoomObject`] bridge.
pub trait Room: Send + 'static {
    /// Mutable access to the room state. The actor snapshots it every patch
    /// tick and sends `ROOM_STATE_PATCH`; newly joined clients receive a full
    /// `ROOM_STATE`.
    fn state(&mut self) -> &mut dyn Schema;

    fn on_create<'a>(&'a mut self, _options: &'a Value) -> impl Future<Output = ()> + Send + 'a {
        async {}
    }

    /// Receives the shared control handle before `on_create` runs. Rooms can
    /// call `lock`, `set_private`, `set_unlisted`, or `set_metadata`.
    fn set_control(&mut self, _control: RoomControl) {}

    /// Receives the room actor handle before `on_create` runs. Store it to
    /// broadcast messages or inspect connected clients from lifecycle hooks.
    fn set_context(&mut self, _context: RoomContext) {}

    /// Called before `on_join`, with the auth data from the matchmaking HTTP
    /// request. The returned value is exposed as `client.auth` and passed to
    /// `on_join`, mirroring Colyseus' auth flow. Return an error to refuse.
    fn on_auth<'a>(
        &'a mut self,
        _client: &'a Client,
        _options: &'a Value,
        _auth: &'a Value,
    ) -> impl Future<Output = Result<Value, JoinError>> + Send + 'a {
        async { Ok(Value::Nil) }
    }

    fn on_join<'a>(
        &'a mut self,
        _client: &'a Client,
        _options: &'a Value,
        _auth: &'a Value,
    ) -> impl Future<Output = Result<(), JoinError>> + Send + 'a {
        async { Ok(()) }
    }

    fn on_leave<'a>(
        &'a mut self,
        _client: &'a Client,
        _code: Option<u16>,
    ) -> impl Future<Output = ()> + Send + 'a {
        async {}
    }

    /// Called when a joined client's transport drops without a consented
    /// `LEAVE_ROOM`. The seat may still reconnect during the reconnection
    /// window; `on_leave` follows immediately after this hook.
    fn on_drop<'a>(
        &'a mut self,
        _client: &'a Client,
        _code: Option<u16>,
    ) -> impl Future<Output = ()> + Send + 'a {
        async {}
    }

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
    fn on_reconnect<'a>(&'a mut self, _client: &'a Client) -> impl Future<Output = ()> + Send + 'a {
        async {}
    }

    /// Called immediately before the room's state patch is captured. Useful for
    /// final state mutations such as clocks or derived values.
    fn on_before_patch<'a>(&'a mut self) -> impl Future<Output = ()> + Send + 'a {
        async {}
    }

    /// Called by [`RoomContext::set_timeout`] / [`RoomContext::set_interval`].
    fn on_timer<'a>(&'a mut self, _id: u64) -> impl Future<Output = ()> + Send + 'a {
        async {}
    }

    /// Invoked when a synchronous room hook panics. The panic is caught at the
    /// actor boundary so one bad message does not take down the room task.
    fn on_uncaught_exception<'a>(
        &'a mut self,
        _message: String,
    ) -> impl Future<Output = ()> + Send + 'a {
        async {}
    }

    /// Validates a decoded `ROOM_DATA` payload before [`Room::on_message`].
    /// Returning `Err` closes the client with `WITH_ERROR` (4002), matching
    /// Colyseus' validator behavior.
    fn validate_message(
        &self,
        _client: &Client,
        _message_type: &MessageType,
        _data: &Value,
    ) -> Result<(), String> {
        Ok(())
    }

    /// Handles a decoded `ROOM_DATA` payload. The actor awaits this method, so
    /// implementations may perform database or network I/O. Commands for the
    /// same room are queued while it runs.
    fn on_message<'a>(
        &'a mut self,
        _client: &'a Client,
        _message_type: &'a MessageType,
        _data: &'a Value,
    ) -> impl Future<Output = ()> + Send + 'a {
        async {}
    }

    /// Handles a raw `ROOM_DATA_BYTES` payload. Like [`Room::on_message`], this
    /// is awaited by the room actor.
    fn on_message_bytes<'a>(
        &'a mut self,
        _client: &'a Client,
        _message_type: &'a str,
        _payload: &'a [u8],
    ) -> impl Future<Output = ()> + Send + 'a {
        async {}
    }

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
    fn on_request<'a>(
        &'a mut self,
        _client: &'a Client,
        _message_type: &'a MessageType,
        _data: &'a Value,
    ) -> impl Future<Output = RequestOutcome> + Send + 'a {
        async { RequestOutcome::Error(RequestError::new("no_handler", "no handler for request")) }
    }

    fn on_update(&mut self, _dt: f32) {}

    /// Called once when the room actor stops. Runs after the last client has
    /// been disconnected and before the room task exits.
    fn on_dispose<'a>(&'a mut self) -> impl Future<Output = ()> + Send + 'a {
        async {}
    }

    fn max_clients(&self) -> usize {
        usize::MAX
    }

    fn patch_rate_ms(&self) -> u64 {
        50
    }
}

/// Object-safe bridge for [`Room`], used by [`crate::MatchMaker`].
///
/// Implemented automatically for every `Room`. Applications normally do not
/// name this trait directly.
#[doc(hidden)]
pub trait RoomObject: Send + 'static {
    fn state(&mut self) -> &mut dyn Schema;
    fn set_control(&mut self, control: RoomControl);
    fn set_context(&mut self, context: RoomContext);
    fn allow_reconnection(&self, client: &Client, consented: bool) -> Option<Duration>;
    fn validate_message(
        &self,
        client: &Client,
        message_type: &MessageType,
        data: &Value,
    ) -> Result<(), String>;
    fn on_message_schema(&mut self, client: &Client, message_type: &MessageType, payload: &[u8]);
    fn message_schema(&self, message_type: &MessageType) -> Option<SchemaType>;
    fn on_message_schema_value(
        &mut self,
        client: &Client,
        message_type: &MessageType,
        value: &serde_json::Value,
    );
    fn on_message_schema_typed(
        &mut self,
        client: &Client,
        message_type: &MessageType,
        frame: &InputFrame,
    );
    fn on_input(&mut self, client: &Client, reliable: bool, timed: bool, payload: &[u8]);
    fn input_type(&self) -> Option<SchemaType>;
    fn input_options(&self) -> InputOptions;
    fn on_input_typed(&mut self, client: &Client, reliable: bool, timed: bool, input: &InputFrame);
    fn on_input_buffered(&mut self, client: &Client, buffer: &InputBuffer);
    fn on_update(&mut self, dt: f32);
    fn max_clients(&self) -> usize;
    fn patch_rate_ms(&self) -> u64;

    fn on_create<'a>(
        &'a mut self,
        options: &'a Value,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>>;
    fn on_auth<'a>(
        &'a mut self,
        client: &'a Client,
        options: &'a Value,
        auth: &'a Value,
    ) -> Pin<Box<dyn Future<Output = Result<Value, JoinError>> + Send + 'a>>;
    fn on_join<'a>(
        &'a mut self,
        client: &'a Client,
        options: &'a Value,
        auth: &'a Value,
    ) -> Pin<Box<dyn Future<Output = Result<(), JoinError>> + Send + 'a>>;
    fn on_leave<'a>(
        &'a mut self,
        client: &'a Client,
        code: Option<u16>,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>>;
    fn on_drop<'a>(
        &'a mut self,
        client: &'a Client,
        code: Option<u16>,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>>;
    fn on_reconnect<'a>(
        &'a mut self,
        client: &'a Client,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>>;
    fn on_before_patch<'a>(&'a mut self) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>>;
    fn on_timer<'a>(&'a mut self, id: u64) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>>;
    fn on_uncaught_exception<'a>(
        &'a mut self,
        message: String,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>>;
    fn on_message<'a>(
        &'a mut self,
        client: &'a Client,
        message_type: &'a MessageType,
        data: &'a Value,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>>;
    fn on_message_bytes<'a>(
        &'a mut self,
        client: &'a Client,
        message_type: &'a str,
        payload: &'a [u8],
    ) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>>;
    fn on_request<'a>(
        &'a mut self,
        client: &'a Client,
        message_type: &'a MessageType,
        data: &'a Value,
    ) -> Pin<Box<dyn Future<Output = RequestOutcome> + Send + 'a>>;
    fn on_dispose<'a>(&'a mut self) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>>;
}

impl<T: Room> RoomObject for T {
    fn state(&mut self) -> &mut dyn Schema {
        <T as Room>::state(self)
    }

    fn set_control(&mut self, control: RoomControl) {
        <T as Room>::set_control(self, control)
    }

    fn set_context(&mut self, context: RoomContext) {
        <T as Room>::set_context(self, context)
    }

    fn allow_reconnection(&self, client: &Client, consented: bool) -> Option<Duration> {
        <T as Room>::allow_reconnection(self, client, consented)
    }

    fn validate_message(
        &self,
        client: &Client,
        message_type: &MessageType,
        data: &Value,
    ) -> Result<(), String> {
        <T as Room>::validate_message(self, client, message_type, data)
    }

    fn on_message_schema(&mut self, client: &Client, message_type: &MessageType, payload: &[u8]) {
        <T as Room>::on_message_schema(self, client, message_type, payload)
    }

    fn message_schema(&self, message_type: &MessageType) -> Option<SchemaType> {
        <T as Room>::message_schema(self, message_type)
    }

    fn on_message_schema_value(
        &mut self,
        client: &Client,
        message_type: &MessageType,
        value: &serde_json::Value,
    ) {
        <T as Room>::on_message_schema_value(self, client, message_type, value)
    }

    fn on_message_schema_typed(
        &mut self,
        client: &Client,
        message_type: &MessageType,
        frame: &InputFrame,
    ) {
        <T as Room>::on_message_schema_typed(self, client, message_type, frame)
    }

    fn on_input(&mut self, client: &Client, reliable: bool, timed: bool, payload: &[u8]) {
        <T as Room>::on_input(self, client, reliable, timed, payload)
    }

    fn input_type(&self) -> Option<SchemaType> {
        <T as Room>::input_type(self)
    }

    fn input_options(&self) -> InputOptions {
        <T as Room>::input_options(self)
    }

    fn on_input_typed(&mut self, client: &Client, reliable: bool, timed: bool, input: &InputFrame) {
        <T as Room>::on_input_typed(self, client, reliable, timed, input)
    }

    fn on_input_buffered(&mut self, client: &Client, buffer: &InputBuffer) {
        <T as Room>::on_input_buffered(self, client, buffer)
    }

    fn on_update(&mut self, dt: f32) {
        <T as Room>::on_update(self, dt)
    }

    fn max_clients(&self) -> usize {
        <T as Room>::max_clients(self)
    }

    fn patch_rate_ms(&self) -> u64 {
        <T as Room>::patch_rate_ms(self)
    }

    fn on_create<'a>(
        &'a mut self,
        options: &'a Value,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        Box::pin(<T as Room>::on_create(self, options))
    }

    fn on_auth<'a>(
        &'a mut self,
        client: &'a Client,
        options: &'a Value,
        auth: &'a Value,
    ) -> Pin<Box<dyn Future<Output = Result<Value, JoinError>> + Send + 'a>> {
        Box::pin(<T as Room>::on_auth(self, client, options, auth))
    }

    fn on_join<'a>(
        &'a mut self,
        client: &'a Client,
        options: &'a Value,
        auth: &'a Value,
    ) -> Pin<Box<dyn Future<Output = Result<(), JoinError>> + Send + 'a>> {
        Box::pin(<T as Room>::on_join(self, client, options, auth))
    }

    fn on_leave<'a>(
        &'a mut self,
        client: &'a Client,
        code: Option<u16>,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        Box::pin(<T as Room>::on_leave(self, client, code))
    }

    fn on_drop<'a>(
        &'a mut self,
        client: &'a Client,
        code: Option<u16>,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        Box::pin(<T as Room>::on_drop(self, client, code))
    }

    fn on_reconnect<'a>(
        &'a mut self,
        client: &'a Client,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        Box::pin(<T as Room>::on_reconnect(self, client))
    }

    fn on_before_patch<'a>(&'a mut self) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        Box::pin(<T as Room>::on_before_patch(self))
    }

    fn on_timer<'a>(&'a mut self, id: u64) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        Box::pin(<T as Room>::on_timer(self, id))
    }

    fn on_uncaught_exception<'a>(
        &'a mut self,
        message: String,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        Box::pin(<T as Room>::on_uncaught_exception(self, message))
    }

    fn on_message<'a>(
        &'a mut self,
        client: &'a Client,
        message_type: &'a MessageType,
        data: &'a Value,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        Box::pin(<T as Room>::on_message(self, client, message_type, data))
    }

    fn on_message_bytes<'a>(
        &'a mut self,
        client: &'a Client,
        message_type: &'a str,
        payload: &'a [u8],
    ) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        Box::pin(<T as Room>::on_message_bytes(
            self,
            client,
            message_type,
            payload,
        ))
    }

    fn on_request<'a>(
        &'a mut self,
        client: &'a Client,
        message_type: &'a MessageType,
        data: &'a Value,
    ) -> Pin<Box<dyn Future<Output = RequestOutcome> + Send + 'a>> {
        Box::pin(<T as Room>::on_request(self, client, message_type, data))
    }

    fn on_dispose<'a>(&'a mut self) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        Box::pin(<T as Room>::on_dispose(self))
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
        code: Option<u16>,
    },
    IsReconnectable {
        session_id: String,
        reply: oneshot::Sender<bool>,
    },
    Broadcast {
        message_type: MessageType,
        data: Option<Value>,
        except: Option<String>,
        after_patch: bool,
    },
    Send {
        session_id: String,
        message_type: MessageType,
        data: Option<Value>,
        after_patch: bool,
    },
    Timer {
        id: u64,
    },
    Shutdown,
}

fn sync_clients(connected: &HashMap<String, ClientRecord>, view: &RwLock<Vec<ClientInfo>>) {
    let snapshot = connected
        .values()
        .filter(|record| record.disconnected_at.is_none())
        .map(|record| ClientInfo {
            session_id: record.client.session_id.clone(),
            auth: record.client.auth.clone(),
            reconnection_token: record.client.reconnection_token.clone(),
        })
        .collect();
    *view.write().expect("room clients lock poisoned") = snapshot;
}

fn send_to(
    connected: &mut HashMap<String, ClientRecord>,
    session_id: &str,
    message_type: &MessageType,
    data: Option<&Value>,
) {
    let Some(record) = connected.get_mut(session_id) else {
        return;
    };
    let frame = Arc::new(match data {
        Some(value) => match message_type {
            MessageType::String(kind) => agoraeus_protocol::encode_room_data(kind, value),
            MessageType::Number(kind) => agoraeus_protocol::encode_room_data_number(*kind, value),
        },
        None => agoraeus_protocol::encode_room_data_empty(message_type),
    });
    if record.joined {
        record.client.send_shared(frame);
    } else {
        record.pending.push(frame);
    }
}

fn broadcast_to(
    connected: &mut HashMap<String, ClientRecord>,
    message_type: &MessageType,
    data: Option<&Value>,
    except: Option<&str>,
) {
    let frame = Arc::new(match data {
        Some(value) => match message_type {
            MessageType::String(kind) => agoraeus_protocol::encode_room_data(kind, value),
            MessageType::Number(kind) => agoraeus_protocol::encode_room_data_number(*kind, value),
        },
        None => agoraeus_protocol::encode_room_data_empty(message_type),
    });
    for record in connected.values_mut() {
        if except == Some(record.client.session_id.as_str()) {
            continue;
        }
        if record.joined {
            record.client.send_shared(frame.clone());
        } else {
            record.pending.push(frame.clone());
        }
    }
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
    pending: Vec<Arc<Vec<u8>>>,
}

/// Handle used by the matchmaker and the websocket layer to talk to a room.
#[derive(Clone)]
pub struct RoomHandle {
    pub room_id: String,
    pub name: String,
    pub process_id: String,
    max_clients: Arc<AtomicUsize>,
    auto_dispose: Arc<AtomicBool>,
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

    pub fn max_clients(&self) -> usize {
        self.max_clients.load(Ordering::Acquire)
    }

    pub fn auto_dispose(&self) -> bool {
        self.auto_dispose.load(Ordering::Acquire)
    }

    pub fn is_full(&self) -> bool {
        self.slots.load(Ordering::Relaxed) >= self.max_clients()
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
            if current >= self.max_clients() {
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

    pub fn disconnect(&self, session_id: impl Into<String>, consented: bool, code: Option<u16>) {
        let _ = self.tx.send(RoomCommand::Disconnect {
            session_id: session_id.into(),
            consented,
            code,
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

async fn guard<T>(future: impl Future<Output = T>) -> Result<T, Box<dyn std::any::Any + Send>> {
    std::panic::AssertUnwindSafe(future).catch_unwind().await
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
pub async fn spawn_room(
    mut room: Box<dyn RoomObject>,
    room_id: String,
    name: String,
    process_id: String,
    options: Value,
    #[cfg(feature = "redis")] presence: Option<Arc<crate::redis::RedisBackend>>,
) -> Result<RoomHandle, String> {
    let max_clients = Arc::new(AtomicUsize::new(room.max_clients()));
    let auto_dispose = Arc::new(AtomicBool::new(true));
    let patch_ms = room.patch_rate_ms().max(1);
    let (tx, mut rx) = mpsc::unbounded_channel();
    let clients = Arc::new(AtomicUsize::new(0));
    let clients_view = Arc::new(RwLock::new(Vec::new()));
    let slots = Arc::new(AtomicUsize::new(0));
    let closed = Arc::new(AtomicBool::new(false));
    let control = RoomControl::default();
    room.set_control(control.clone());
    let room_id = Arc::new(RwLock::new(room_id));
    room.set_context(RoomContext {
        room_id: room_id.clone(),
        room_name: name.clone(),
        tx: tx.clone(),
        clients: clients_view.clone(),
        max_clients: max_clients.clone(),
        auto_dispose: auto_dispose.clone(),
        control: control.clone(),
        timers: Arc::new(std::sync::Mutex::new(std::collections::HashMap::new())),
        #[cfg(feature = "redis")]
        presence,
    });
    if let Err(payload) = guard(room.on_create(&options)).await {
        return Err(panic_message(payload));
    }
    let room_id = room_id.read().expect("room id lock poisoned").clone();
    let handle = RoomHandle {
        room_id: room_id.clone(),
        name,
        process_id,
        max_clients: max_clients.clone(),
        auto_dispose: auto_dispose.clone(),
        created_at: Instant::now(),
        tx,
        clients: clients.clone(),
        slots: slots.clone(),
        closed: closed.clone(),
        control,
    };

    tokio::spawn(async move {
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
        let mut after_patch: Vec<(MessageType, Option<Value>, Option<String>)> = Vec::new();
        let mut after_patch_sends: Vec<(String, MessageType, Option<Value>)> = Vec::new();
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
                            if connected.len() >= max_clients.load(Ordering::Acquire)
                                && !connected.contains_key(&session_id)
                            {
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
                                let auth_result = guard(room.on_auth(
                                    &Client::new(session_id.clone(), Value::Nil, token.clone(), tx.clone()),
                                    &options,
                                    &auth,
                                ))
                                .await;
                                match auth_result {
                                    Ok(Ok(data)) => data,
                                    Ok(Err(error)) => {
                                        let client =
                                            Client::new(session_id.clone(), Value::Nil, token.clone(), tx);
                                        client.send_raw(agoraeus_protocol::encode_error(
                                            error.code,
                                            &error.message,
                                        ));
                                        client.close(4002, error.message.clone());
                                        let _ = reply.send(Err(error));
                                        continue;
                                    }
                                    Err(payload) => {
                                        room.on_uncaught_exception(panic_message(payload)).await;
                                        let error = JoinError::application("onAuth panicked");
                                        let client =
                                            Client::new(session_id.clone(), Value::Nil, token.clone(), tx);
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
                            let client = Client::new(session_id.clone(), auth_data.clone(), token.clone(), tx);
                            if reconnecting {
                                if let Err(payload) = guard(room.on_reconnect(&client)).await {
                                    room.on_uncaught_exception(panic_message(payload)).await;
                                }
                            }
                            if !reconnecting {
                                let join_result = guard(room.on_join(&client, &options, &auth_data)).await;
                                match join_result {
                                    Ok(Ok(())) => {}
                                    Ok(Err(error)) => {
                                        client.send_raw(agoraeus_protocol::encode_error(error.code, &error.message));
                                        client.close(4002, error.message.clone());
                                        let _ = reply.send(Err(error));
                                        continue;
                                    }
                                    Err(payload) => {
                                        room.on_uncaught_exception(panic_message(payload)).await;
                                        let error = JoinError::application("onJoin panicked");
                                        client.send_raw(agoraeus_protocol::encode_error(error.code, &error.message));
                                        client.close(4002, error.message.clone());
                                        let _ = reply.send(Err(error));
                                        continue;
                                    }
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
                                    pending: Vec::new(),
                                },
                            );
                            clients.store(connected.values().filter(|record| record.disconnected_at.is_none()).count(), Ordering::Relaxed);
                            sync_clients(&connected, &clients_view);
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
                                        for pending in record.pending.drain(..) {
                                            record.client.send_shared(pending);
                                        }
                                        last_snapshot = Some(snapshot);
                                    }
                                    sync_clients(&connected, &clients_view);
                                }
                                Ok(ClientFrame::Ping) => {
                                    record.client.send_raw(vec![agoraeus_protocol::PING]);
                                }
                                Ok(ClientFrame::Leave) => {
                                    let client = record.client.clone();
                                    record.client.close(agoraeus_protocol::close_code::CONSENTED, "");
                                    connected.remove(&session_id);
                                    clients.store(connected.len(), Ordering::Relaxed);
                                    sync_clients(&connected, &clients_view);
                                    decrement_slot(&slots);
                                    if let Err(payload) = guard(room.on_leave(&client, Some(agoraeus_protocol::close_code::CONSENTED))).await {
                                        room.on_uncaught_exception(panic_message(payload)).await;
                                    }
                                }
                                Ok(ClientFrame::RoomData { message_type, data }) => {
                                    let client = record.client.clone();
                                    if let Err(reason) =
                                        room.validate_message(&client, &message_type, &data)
                                    {
                                        client.close(
                                            agoraeus_protocol::close_code::WITH_ERROR,
                                            reason,
                                        );
                                        continue;
                                    }
                                    let result = std::panic::AssertUnwindSafe(
                                        room.on_message(&client, &message_type, &data),
                                    )
                                    .catch_unwind()
                                    .await;
                                    if let Err(payload) = result {
                                        room.on_uncaught_exception(panic_message(payload)).await;
                                    }
                                }
                                Ok(ClientFrame::RoomDataBytes { message_type, payload }) => {
                                    let client = record.client.clone();
                                    let result = std::panic::AssertUnwindSafe(
                                        room.on_message_bytes(&client, &message_type, &payload),
                                    )
                                    .catch_unwind()
                                    .await;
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
                                    let client = record.client.clone();
                                    let outcome = room.on_request(&client, &message_type, &data).await;
                                    let (status, payload) = match outcome {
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
                                    client.send_raw(agoraeus_protocol::encode_response(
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
                                    sync_clients(&connected, &clients_view);
                                }
                            }
                        }
                        RoomCommand::Disconnect {
                            session_id,
                            consented,
                            code,
                        } => {
                            let mut remove = false;
                            if let Some(record) = connected.get_mut(&session_id) {
                                if record.disconnected_at.is_none() {
                                    if record.joined {
                                        record.joined = false;
                                        if let Err(payload) = guard(room.on_drop(&record.client, code)).await {
                                            room.on_uncaught_exception(panic_message(payload)).await;
                                        }
                                        if consented {
                                            if let Err(payload) =
                                                guard(room.on_leave(&record.client, Some(agoraeus_protocol::close_code::CONSENTED))).await
                                            {
                                                room.on_uncaught_exception(panic_message(payload)).await;
                                            }
                                            remove = true;
                                        } else {
                                            let now = Instant::now();
                                            let reconnection = room
                                                .allow_reconnection(&record.client, false)
                                                .map(|duration| now + duration);
                                            if reconnection.is_none() {
                                                if let Err(payload) =
                                                    guard(room.on_leave(&record.client, code)).await
                                                {
                                                    room.on_uncaught_exception(panic_message(payload)).await;
                                                }
                                            }
                                            record.disconnected_at = Some(now);
                                            record.reconnect_deadline = reconnection;
                                            remove = record.reconnect_deadline.is_none();
                                        }
                                    } else {
                                        if let Err(payload) =
                                            guard(room.on_leave(&record.client, code.or(consented.then_some(agoraeus_protocol::close_code::CONSENTED)))).await
                                        {
                                            room.on_uncaught_exception(panic_message(payload)).await;
                                        }
                                        remove = true;
                                    }
                                }
                            }
                            if remove {
                                connected.remove(&session_id);
                                decrement_slot(&slots);
                            }
                            clients.store(connected.values().filter(|record| record.disconnected_at.is_none()).count(), Ordering::Relaxed);
                            sync_clients(&connected, &clients_view);
                        }
                        RoomCommand::IsReconnectable { session_id, reply } => {
                            let reconnectable = connected
                                .get(&session_id)
                                .map(|record| record.reconnect_deadline.is_some())
                                .unwrap_or(false);
                            let _ = reply.send(reconnectable);
                        }
                        RoomCommand::Broadcast { message_type, data, except, after_patch: later } => {
                            if later {
                                after_patch.push((message_type, data, except));
                            } else {
                                broadcast_to(&mut connected, &message_type, data.as_ref(), except.as_deref());
                            }
                        }
                        RoomCommand::Send { session_id, message_type, data, after_patch: later } => {
                            if later {
                                after_patch_sends.push((session_id, message_type, data));
                            } else {
                                send_to(&mut connected, &session_id, &message_type, data.as_ref());
                            }
                        }
                        RoomCommand::Timer { id } => {
                            if let Err(payload) = guard(room.on_timer(id)).await {
                                room.on_uncaught_exception(panic_message(payload)).await;
                            }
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
                    if let Err(payload) = guard(room.on_before_patch()).await {
                        room.on_uncaught_exception(panic_message(payload)).await;
                    }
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
                        let Some(client) = connected
                            .remove(session_id)
                            .map(|record| record.client)
                        else {
                            continue;
                        };
                        decrement_slot(&slots);
                        if let Err(payload) = guard(room.on_leave(&client, None)).await {
                            room.on_uncaught_exception(panic_message(payload)).await;
                        }
                    }
                    if !expired.is_empty() {
                        clients.store(
                            connected
                                .values()
                                .filter(|record| record.disconnected_at.is_none())
                                .count(),
                            Ordering::Relaxed,
                        );
                        sync_clients(&connected, &clients_view);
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
                    for (message_type, data, except) in after_patch.drain(..) {
                        broadcast_to(&mut connected, &message_type, data.as_ref(), except.as_deref());
                    }
                    for (session_id, message_type, data) in after_patch_sends.drain(..) {
                        send_to(&mut connected, &session_id, &message_type, data.as_ref());
                    }
                }
            }
        }
        if let Err(payload) = guard(room.on_dispose()).await {
            tracing::error!(panic = %panic_message(payload), "onDispose panicked");
        }
    });

    Ok(handle)
}
