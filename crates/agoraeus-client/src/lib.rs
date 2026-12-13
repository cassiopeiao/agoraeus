//! Native Rust client for `agoraeus` and Colyseus-compatible servers.
//!
//! The client performs matchmaking over HTTP and speaks the Colyseus
//! WebSocket protocol, exposing room state, patches, messages, requests,
//! typed input and reconnection.

#![forbid(unsafe_code)]

use std::collections::VecDeque;

use agoraeus_protocol::msgpack::{self, Value};
use agoraeus_protocol::{ClientFrame, MessageType, ROOM_STATE, read_number, read_string};
use futures_util::{SinkExt, StreamExt};
use serde::Deserialize;
use tokio::net::TcpStream;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("http error: {0}")]
    Http(#[from] reqwest::Error),
    #[error("websocket error: {0}")]
    WebSocket(#[from] tokio_tungstenite::tungstenite::Error),
    #[error("matchmake failed with code {code}: {message}")]
    MatchMake { code: u32, message: String },
    #[error("protocol error: {0}")]
    Protocol(String),
}

impl From<String> for Error {
    fn from(value: String) -> Self {
        Self::Protocol(value)
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SeatReservation {
    pub name: String,
    pub room_id: String,
    pub process_id: String,
    pub session_id: String,
    #[serde(default)]
    pub reconnection_token: String,
    #[serde(default)]
    pub public_address: Option<String>,
    #[serde(default)]
    pub fingerprint: Option<Vec<u8>>,
}

#[derive(Debug)]
pub enum RoomEvent {
    State(Vec<u8>),
    Patch(Vec<u8>),
    Message {
        message_type: MessageType,
        data: Value,
    },
    MessageBytes {
        message_type: String,
        payload: Vec<u8>,
    },
    Response {
        request_id: u64,
        status: u8,
        data: Option<Value>,
    },
    Error {
        code: u32,
        message: String,
    },
    Left,
}

pub struct Client {
    endpoint: String,
    http: reqwest::Client,
    auth_token: Option<String>,
}

impl Client {
    pub fn new(endpoint: impl Into<String>) -> Self {
        Self {
            endpoint: endpoint.into().trim_end_matches('/').to_string(),
            http: reqwest::Client::new(),
            auth_token: None,
        }
    }

    pub fn with_token(mut self, token: impl Into<String>) -> Self {
        self.auth_token = Some(token.into());
        self
    }

    pub async fn join_or_create(&self, room_name: &str, options: Value) -> Result<Room, Error> {
        self.join_with("joinOrCreate", room_name, options).await
    }

    pub async fn create(&self, room_name: &str, options: Value) -> Result<Room, Error> {
        self.join_with("create", room_name, options).await
    }

    pub async fn join(&self, room_name: &str, options: Value) -> Result<Room, Error> {
        self.join_with("join", room_name, options).await
    }

    pub async fn join_by_id(&self, room_id: &str, options: Value) -> Result<Room, Error> {
        self.join_with("joinById", room_id, options).await
    }

    /// Reconnects using a token in the form `roomId:reconnectionToken`.
    pub async fn reconnect(&self, reconnection_token: &str) -> Result<Room, Error> {
        let (room_id, token) = reconnection_token
            .split_once(':')
            .ok_or_else(|| Error::Protocol("invalid reconnection token".into()))?;
        let mut options = Value::Map(Vec::new());
        if let Value::Map(entries) = &mut options {
            entries.push((
                Value::Str("reconnectionToken".into()),
                Value::Str(token.to_string()),
            ));
        }
        self.join_with("reconnect", room_id, options).await
    }

    async fn join_with(
        &self,
        method: &str,
        room_name: &str,
        options: Value,
    ) -> Result<Room, Error> {
        let url = format!("{}/matchmake/{}/{}", self.endpoint, method, room_name);
        let mut request = self
            .http
            .post(url)
            .header("Accept", "application/json")
            .json(&to_json(&options));
        if let Some(token) = &self.auth_token {
            request = request.bearer_auth(token);
        }

        let response = request.send().await?;
        let status = response.status();
        let body = response.text().await?;
        if !status.is_success() {
            let value: serde_json::Value = serde_json::from_str(&body).unwrap_or_default();
            let code = value
                .get("code")
                .and_then(|value| value.as_u64())
                .unwrap_or(status.as_u16() as u64) as u32;
            let message = value
                .get("message")
                .and_then(|value| value.as_str())
                .unwrap_or(&body)
                .to_string();
            return Err(Error::MatchMake { code, message });
        }

        let reservation: SeatReservation =
            serde_json::from_str(&body).map_err(|error| Error::Protocol(error.to_string()))?;
        Room::connect(self.endpoint.clone(), reservation, self.auth_token.clone()).await
    }
}

pub struct Room {
    pub reservation: SeatReservation,
    pub handshake: Vec<u8>,
    pub state: Option<Vec<u8>>,
    ws: WebSocketStream<MaybeTlsStream<TcpStream>>,
    events: VecDeque<RoomEvent>,
    request_seq: u64,
    decoder: msgpack::Decoder,
}

impl Room {
    async fn connect(
        endpoint: String,
        reservation: SeatReservation,
        auth_token: Option<String>,
    ) -> Result<Self, Error> {
        let base = if let Some(address) = &reservation.public_address {
            address.clone()
        } else {
            endpoint
        };
        let ws_base = if let Some(rest) = base.strip_prefix("https://") {
            format!("wss://{rest}")
        } else if let Some(rest) = base.strip_prefix("http://") {
            format!("ws://{rest}")
        } else if base.starts_with("ws://") || base.starts_with("wss://") {
            base
        } else {
            format!("ws://{base}")
        };

        let mut url = reqwest::Url::parse(&format!(
            "{}/{}/{}",
            ws_base, reservation.process_id, reservation.room_id
        ))
        .map_err(|error| Error::Protocol(error.to_string()))?;
        {
            let mut query = url.query_pairs_mut();
            query.append_pair("sessionId", &reservation.session_id);
            if !reservation.reconnection_token.is_empty() {
                query.append_pair("reconnectionToken", &reservation.reconnection_token);
            }
            if let Some(token) = &auth_token {
                query.append_pair("_authToken", token);
            }
        }

        let (mut ws, _) = tokio_tungstenite::connect_async(url.as_str()).await?;
        let (handshake, state) = handshake(&mut ws).await?;

        Ok(Self {
            reservation,
            handshake,
            state: Some(state),
            ws,
            events: VecDeque::new(),
            request_seq: 0,
            decoder: msgpack::Decoder::new(),
        })
    }

    pub async fn send(&mut self, message_type: &str, data: &Value) -> Result<(), Error> {
        let frame = agoraeus_protocol::encode_room_data(message_type, data);
        self.ws.send(Message::Binary(frame.into())).await?;
        Ok(())
    }

    pub async fn send_bytes(&mut self, message_type: &str, payload: &[u8]) -> Result<(), Error> {
        let frame = agoraeus_protocol::encode_room_data_bytes(message_type, payload);
        self.ws.send(Message::Binary(frame.into())).await?;
        Ok(())
    }

    pub async fn send_schema(
        &mut self,
        message_type: &MessageType,
        payload: &[u8],
    ) -> Result<(), Error> {
        let frame = agoraeus_protocol::encode_room_data_schema(message_type, payload);
        self.ws.send(Message::Binary(frame.into())).await?;
        Ok(())
    }

    pub async fn request(
        &mut self,
        message_type: &str,
        data: &Value,
    ) -> Result<(u8, Option<Value>), Error> {
        self.request_seq += 1;
        let request_id = self.request_seq;
        let frame = agoraeus_protocol::encode_request(
            request_id,
            &MessageType::String(message_type.to_string()),
            data,
        );
        self.ws.send(Message::Binary(frame.into())).await?;

        loop {
            match self.next_event().await? {
                Some(RoomEvent::Response {
                    request_id: id,
                    status,
                    data,
                }) if id == request_id => return Ok((status, data)),
                Some(event) => self.events.push_back(event),
                None => return Err(Error::Protocol("connection closed before response".into())),
            }
        }
    }

    pub async fn ping(&mut self) -> Result<(), Error> {
        self.ws
            .send(Message::Binary(vec![agoraeus_protocol::PING].into()))
            .await?;
        Ok(())
    }

    pub async fn leave(&mut self) -> Result<(), Error> {
        self.ws
            .send(Message::Binary(vec![agoraeus_protocol::LEAVE_ROOM].into()))
            .await?;
        Ok(())
    }

    pub async fn next_event(&mut self) -> Result<Option<RoomEvent>, Error> {
        if let Some(event) = self.events.pop_front() {
            return Ok(Some(event));
        }
        loop {
            let Some(message) = self.ws.next().await else {
                return Ok(None);
            };
            let message = message?;
            match message {
                Message::Binary(bytes) => {
                    if bytes.is_empty() {
                        continue;
                    }
                    let code = bytes[0] & agoraeus_protocol::CODE_MASK;
                    match code {
                        ROOM_STATE => {
                            let state = bytes[1..].to_vec();
                            self.state = Some(state.clone());
                            return Ok(Some(RoomEvent::State(state)));
                        }
                        agoraeus_protocol::ROOM_STATE_PATCH => {
                            return Ok(Some(RoomEvent::Patch(bytes[1..].to_vec())));
                        }
                        agoraeus_protocol::ROOM_DATA
                        | agoraeus_protocol::ROOM_DATA_BYTES
                        | agoraeus_protocol::ROOM_REQUEST => {
                            if let Ok(frame) = agoraeus_protocol::parse_client_frame_with(
                                &bytes,
                                &mut self.decoder,
                            ) {
                                return Ok(Some(match frame {
                                    ClientFrame::RoomData { message_type, data } => {
                                        RoomEvent::Message { message_type, data }
                                    }
                                    ClientFrame::RoomDataBytes {
                                        message_type,
                                        payload,
                                    } => RoomEvent::MessageBytes {
                                        message_type,
                                        payload,
                                    },
                                    _ => continue,
                                }));
                            }
                        }
                        agoraeus_protocol::ROOM_RESPONSE => {
                            let (request_id, offset) = read_number(&bytes, 1)?;
                            let status = *bytes
                                .get(offset)
                                .ok_or_else(|| Error::Protocol("bad ROOM_RESPONSE".into()))?;
                            let data = if offset + 1 < bytes.len() {
                                Some(msgpack::decode_at(&bytes, offset + 1)?.0)
                            } else {
                                None
                            };
                            return Ok(Some(RoomEvent::Response {
                                request_id: request_id.max(0) as u64,
                                status,
                                data,
                            }));
                        }
                        agoraeus_protocol::ERROR => {
                            let (code, offset) = read_number(&bytes, 1)?;
                            let (message, _) = read_string(&bytes, offset)?;
                            return Ok(Some(RoomEvent::Error {
                                code: code.max(0) as u32,
                                message,
                            }));
                        }
                        agoraeus_protocol::LEAVE_ROOM => return Ok(Some(RoomEvent::Left)),
                        _ => {}
                    }
                }
                Message::Ping(payload) => {
                    self.ws.send(Message::Pong(payload)).await?;
                }
                Message::Close(_) => return Ok(None),
                _ => {}
            }
        }
    }

    pub async fn wait_state(&mut self) -> Result<Vec<u8>, Error> {
        if let Some(state) = &self.state {
            return Ok(state.clone());
        }
        loop {
            match self.next_event().await? {
                Some(RoomEvent::State(state)) => return Ok(state),
                Some(_) => {}
                None => return Err(Error::Protocol("connection closed".into())),
            }
        }
    }
}

async fn handshake(
    ws: &mut WebSocketStream<MaybeTlsStream<TcpStream>>,
) -> Result<(Vec<u8>, Vec<u8>), Error> {
    loop {
        let Some(message) = ws.next().await else {
            return Err(Error::Protocol("connection closed during handshake".into()));
        };
        let message = message?;
        let Message::Binary(bytes) = message else {
            continue;
        };
        if bytes.is_empty() {
            continue;
        }
        let code = bytes[0] & agoraeus_protocol::CODE_MASK;
        if code == agoraeus_protocol::ERROR {
            let (code, offset) = read_number(&bytes, 1)?;
            let (message, _) = read_string(&bytes, offset)?;
            return Err(Error::MatchMake {
                code: code.max(0) as u32,
                message,
            });
        }
        if code != agoraeus_protocol::JOIN_ROOM {
            continue;
        }

        let (handshake, _) = parse_join(&bytes)?;
        ws.send(Message::Binary(vec![agoraeus_protocol::JOIN_ROOM].into()))
            .await?;

        loop {
            let Some(message) = ws.next().await else {
                return Err(Error::Protocol("connection closed before state".into()));
            };
            let message = message?;
            let Message::Binary(bytes) = message else {
                continue;
            };
            if !bytes.is_empty() && (bytes[0] & agoraeus_protocol::CODE_MASK) == ROOM_STATE {
                return Ok((handshake, bytes[1..].to_vec()));
            }
            if !bytes.is_empty()
                && (bytes[0] & agoraeus_protocol::CODE_MASK) == agoraeus_protocol::ERROR
            {
                let (code, offset) = read_number(&bytes, 1)?;
                let (message, _) = read_string(&bytes, offset)?;
                return Err(Error::MatchMake {
                    code: code.max(0) as u32,
                    message,
                });
            }
        }
    }
}

fn parse_join(bytes: &[u8]) -> Result<(Vec<u8>, String), Error> {
    let mut cursor = 1;
    let token_len = *bytes
        .get(cursor)
        .ok_or_else(|| Error::Protocol("bad JOIN_ROOM".into()))? as usize;
    cursor += 1 + token_len;

    let serializer_len = *bytes
        .get(cursor)
        .ok_or_else(|| Error::Protocol("bad JOIN_ROOM".into()))? as usize;
    cursor += 1;
    let serializer = std::str::from_utf8(
        bytes
            .get(cursor..cursor + serializer_len)
            .ok_or_else(|| Error::Protocol("bad JOIN_ROOM".into()))?,
    )
    .map_err(|error| Error::Protocol(error.to_string()))?
    .to_string();
    cursor += serializer_len;

    let (handshake_len, next) = read_number(bytes, cursor)?;
    cursor = next;
    let handshake = bytes
        .get(cursor..cursor + handshake_len.max(0) as usize)
        .ok_or_else(|| Error::Protocol("bad JOIN_ROOM handshake".into()))?
        .to_vec();

    Ok((handshake, serializer))
}

fn to_json(value: &Value) -> serde_json::Value {
    match value {
        Value::Nil => serde_json::Value::Null,
        Value::Bool(value) => serde_json::Value::Bool(*value),
        Value::Int(value) => serde_json::Value::Number((*value).into()),
        Value::UInt(value) => serde_json::Value::Number((*value).into()),
        Value::Float(value) => serde_json::Number::from_f64(*value)
            .map(serde_json::Value::Number)
            .unwrap_or(serde_json::Value::Null),
        Value::Str(value) => serde_json::Value::String(value.clone()),
        Value::Bin(value) => serde_json::Value::Array(
            value
                .iter()
                .map(|byte| serde_json::Value::Number((*byte as u64).into()))
                .collect(),
        ),
        Value::Array(values) => serde_json::Value::Array(values.iter().map(to_json).collect()),
        Value::Map(entries) => serde_json::Value::Object(
            entries
                .iter()
                .map(|(key, value)| (key.as_str().unwrap_or_default().to_string(), to_json(value)))
                .collect(),
        ),
    }
}
