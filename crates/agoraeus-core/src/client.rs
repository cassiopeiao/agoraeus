use std::sync::Arc;

use agoraeus_protocol::msgpack::Value;
use tokio::sync::mpsc;

/// A frame queued for the websocket writer task.
#[derive(Debug)]
pub enum Outbound {
    Bytes(Arc<Vec<u8>>),
    Close { code: u16, reason: String },
}

/// A connected client, as seen from inside a room.
#[derive(Clone)]
pub struct Client {
    pub session_id: String,
    /// Data returned by `Room::on_auth`. Mirrors Colyseus' `client.auth`.
    pub auth: Value,
    /// Token used to reconnect this seat. Mirrors Colyseus'
    /// `client.reconnectionToken`.
    pub reconnection_token: String,
    tx: mpsc::UnboundedSender<Outbound>,
}

impl Client {
    pub(crate) fn new(
        session_id: String,
        auth: Value,
        reconnection_token: String,
        tx: mpsc::UnboundedSender<Outbound>,
    ) -> Self {
        Self {
            session_id,
            auth,
            reconnection_token,
            tx,
        }
    }

    pub fn send(&self, message_type: &str, data: &Value) {
        self.send_type(&agoraeus_protocol::MessageType::from(message_type), data);
    }

    /// Send a message using either a string or numeric message type.
    pub fn send_type(&self, message_type: &agoraeus_protocol::MessageType, data: &Value) {
        self.send_raw(agoraeus_protocol::encode_room_data_type(message_type, data));
    }

    /// Send a message with no payload bytes.
    pub fn send_empty(&self, message_type: &str) {
        self.send_empty_type(&agoraeus_protocol::MessageType::from(message_type));
    }

    pub fn send_empty_type(&self, message_type: &agoraeus_protocol::MessageType) {
        self.send_raw(agoraeus_protocol::encode_room_data_empty(message_type));
    }

    pub fn send_bytes(&self, message_type: &str, payload: &[u8]) {
        self.send_raw(agoraeus_protocol::encode_room_data_bytes(
            message_type,
            payload,
        ));
    }

    pub fn send_raw(&self, bytes: Vec<u8>) {
        let _ = self.tx.send(Outbound::Bytes(Arc::new(bytes)));
    }

    pub(crate) fn send_shared(&self, bytes: Arc<Vec<u8>>) {
        let _ = self.tx.send(Outbound::Bytes(bytes));
    }

    /// Send a Colyseus `ERROR` frame without closing the socket. Mirrors
    /// `client.error()` in the TypeScript SDK.
    pub fn error(&self, code: u32, message: &str) {
        self.send_raw(agoraeus_protocol::encode_error(code, message));
    }

    /// Ask the client to leave the room (consented close, code 4000).
    pub fn leave(&self) {
        self.close(agoraeus_protocol::close_code::CONSENTED, "");
    }

    pub fn close(&self, code: u16, reason: impl Into<String>) {
        let _ = self.tx.send(Outbound::Close {
            code,
            reason: reason.into(),
        });
    }
}
