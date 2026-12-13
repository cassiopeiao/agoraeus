use std::fmt;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use agoraeus_axum::Server;
use agoraeus_core::{JoinError, Outbound};
use agoraeus_protocol::{encode_error, read_number, read_string, write_len};
use axum::Router;
use axum::extract::Extension;
use axum::http::{StatusCode, Uri};
use axum::routing::any;
use axum_server::tls_rustls::RustlsConfig;
use h3_axum::{WebTransportUpgrade, serve_h3_connection_with_axum};
use h3_quinn::quinn;
use sha2::{Digest, Sha256};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::mpsc;

/// Errors raised while starting or serving the h3 transport.
#[derive(Debug)]
pub struct H3Error {
    message: String,
}

impl H3Error {
    fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }
}

impl fmt::Display for H3Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for H3Error {}

impl From<std::io::Error> for H3Error {
    fn from(error: std::io::Error) -> Self {
        Self::new(error.to_string())
    }
}

impl From<JoinError> for H3Error {
    fn from(error: JoinError) -> Self {
        Self::new(error.to_string())
    }
}

impl From<h3_axum::BoxError> for H3Error {
    fn from(error: h3_axum::BoxError) -> Self {
        Self::new(error.to_string())
    }
}

/// An agoraeus server that serves HTTPS matchmaking over TCP and HTTP/3
/// WebTransport rooms over UDP on one port.
pub struct H3Server {
    inner: Server,
    cert_pem: Vec<u8>,
    key_pem: Vec<u8>,
    fingerprint: Vec<u8>,
}

impl H3Server {
    /// Creates a server with a new self-signed certificate.
    pub fn new() -> Result<Self, H3Error> {
        Self::from_server(Server::new())
    }

    /// Wraps an existing axum server (for example one configured with Redis).
    pub fn from_server(server: Server) -> Result<Self, H3Error> {
        let _ = rustls::crypto::ring::default_provider().install_default();
        let mut params = rcgen::CertificateParams::new(vec![
            "localhost".to_string(),
            "127.0.0.1".to_string(),
            "::1".to_string(),
        ])
        .map_err(|error| H3Error::new(format!("TLS certificate parameters: {error}")))?;
        params.is_ca = rcgen::IsCa::NoCa;
        params.not_before = time::OffsetDateTime::now_utc() - time::Duration::days(1);
        params.not_after = time::OffsetDateTime::now_utc() + time::Duration::days(13);
        params.extended_key_usages = vec![rcgen::ExtendedKeyUsagePurpose::ServerAuth];
        params.key_usages = vec![
            rcgen::KeyUsagePurpose::DigitalSignature,
            rcgen::KeyUsagePurpose::KeyEncipherment,
        ];
        params
            .distinguished_name
            .push(rcgen::DnType::CommonName, "agoraeus local");
        let key_pair = rcgen::KeyPair::generate()
            .map_err(|error| H3Error::new(format!("TLS key: {error}")))?;
        let certified = params
            .self_signed(&key_pair)
            .map_err(|error| H3Error::new(format!("TLS certificate: {error}")))?;

        let cert_der = certified.der().to_vec();
        let fingerprint = Sha256::digest(&cert_der).to_vec();
        let cert_pem = certified.pem().into_bytes();
        let key_pem = key_pair.serialize_pem().into_bytes();
        let inner = server.with_fingerprint(fingerprint.clone());

        Ok(Self {
            inner,
            cert_pem,
            key_pem,
            fingerprint,
        })
    }

    /// The SHA-256 fingerprint of the certificate presented to clients.
    pub fn fingerprint(&self) -> &[u8] {
        &self.fingerprint
    }

    pub fn define<F>(&self, name: impl Into<String>, factory: F) -> &Self
    where
        F: Fn() -> Box<dyn agoraeus_core::RoomObject> + Send + Sync + 'static,
    {
        self.inner.define(name, factory);
        self
    }

    pub fn inner(&self) -> &Server {
        &self.inner
    }

    /// Serves HTTPS matchmaking over TCP and HTTP/3 WebTransport over UDP.
    pub async fn listen(self, addr: SocketAddr) -> Result<(), H3Error> {
        let tls = RustlsConfig::from_pem(self.cert_pem.clone(), self.key_pem.clone())
            .await
            .map_err(|error| H3Error::new(format!("TLS config: {error}")))?;

        let state = H3State {
            matchmaker: self.inner.matchmaker().clone(),
        };
        let router: Router = self
            .inner
            .router::<()>()
            .route("/", any(webtransport))
            .layer(Extension(state));

        let tcp_router = router.clone();
        let tcp = axum_server::bind_rustls(addr, tls).serve(tcp_router.into_make_service());

        let cert_der = self.cert_pem_der()?;
        let key_der = self.key_pem_der()?;
        let quic = run_quic(router, cert_der, key_der, addr);

        tokio::select! {
            result = tcp => result.map_err(|error| H3Error::new(format!("HTTPS server: {error}"))),
            result = quic => result,
        }
    }

    fn cert_pem_der(&self) -> Result<Vec<u8>, H3Error> {
        let mut reader = std::io::BufReader::new(std::io::Cursor::new(&self.cert_pem));
        let cert = rustls_pemfile::certs(&mut reader)
            .next()
            .transpose()
            .map_err(|error| H3Error::new(format!("certificate PEM: {error}")))?
            .ok_or_else(|| H3Error::new("certificate PEM is empty"))?;
        Ok(cert.to_vec())
    }

    fn key_pem_der(&self) -> Result<Vec<u8>, H3Error> {
        let mut reader = std::io::BufReader::new(std::io::Cursor::new(&self.key_pem));
        let key = rustls_pemfile::private_key(&mut reader)
            .map_err(|error| H3Error::new(format!("private key PEM: {error}")))?
            .ok_or_else(|| H3Error::new("private key PEM is empty"))?;
        Ok(key.secret_der().to_vec())
    }
}

#[derive(Clone)]
struct H3State {
    matchmaker: Arc<agoraeus_core::MatchMaker>,
}

async fn run_quic(
    router: Router,
    cert_der: Vec<u8>,
    key_der: Vec<u8>,
    addr: SocketAddr,
) -> Result<(), H3Error> {
    let mut tls = rustls::ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(
            vec![rustls::pki_types::CertificateDer::from(cert_der)],
            rustls::pki_types::PrivateKeyDer::Pkcs8(key_der.into()),
        )
        .map_err(|error| H3Error::new(format!("QUIC TLS: {error}")))?;
    tls.alpn_protocols = vec![b"h3".to_vec()];
    tls.max_early_data_size = u32::MAX;

    let mut server_config = quinn::ServerConfig::with_crypto(Arc::new(
        quinn::crypto::rustls::QuicServerConfig::try_from(tls)
            .map_err(|error| H3Error::new(format!("QUIC config: {error}")))?,
    ));
    if let Some(transport) = Arc::get_mut(&mut server_config.transport) {
        transport.max_concurrent_bidi_streams(100u32.into());
        transport.max_concurrent_uni_streams(100u32.into());
        transport.max_idle_timeout(Some(
            Duration::from_secs(60)
                .try_into()
                .map_err(|error| H3Error::new(format!("QUIC idle timeout: {error}")))?,
        ));
    }

    let endpoint = quinn::Endpoint::server(server_config, addr)
        .map_err(|error| H3Error::new(format!("HTTP/3 endpoint: {error}")))?;

    while let Some(incoming) = endpoint.accept().await {
        let router = router.clone();
        tokio::spawn(async move {
            if let Err(error) = handle_connection(incoming, router).await {
                tracing::debug!(%error, "HTTP/3 connection error");
            }
        });
    }
    Ok(())
}

async fn handle_connection(incoming: quinn::Incoming, router: Router) -> Result<(), H3Error> {
    let connection = incoming
        .await
        .map_err(|error| H3Error::new(format!("QUIC handshake: {error}")))?;
    let h3_connection = h3::server::builder()
        .enable_webtransport(true)
        .enable_extended_connect(true)
        .enable_datagram(true)
        .max_webtransport_sessions(1)
        .build(h3_quinn::Connection::new(connection))
        .await
        .map_err(|error| H3Error::new(format!("HTTP/3 handshake: {error}")))?;

    serve_h3_connection_with_axum(router, h3_connection).await?;
    Ok(())
}

async fn webtransport(
    upgrade: WebTransportUpgrade,
    Extension(state): Extension<H3State>,
    uri: Uri,
) -> StatusCode {
    let session = match upgrade.accept().await {
        Ok(session) => session,
        Err(error) => {
            tracing::debug!(%error, "WebTransport upgrade failed");
            return StatusCode::BAD_REQUEST;
        }
    };

    if let Err(error) = run_session(session, state.matchmaker, uri).await {
        tracing::debug!(%error, "WebTransport session ended");
    }
    StatusCode::OK
}

async fn run_session(
    session: h3_axum::WebTransportSession,
    matchmaker: Arc<agoraeus_core::MatchMaker>,
    uri: Uri,
) -> Result<(), H3Error> {
    let expects_token = query_value(uri.query().unwrap_or_default(), "reconnectionToken").is_some();
    let expects_skip = query_value(uri.query().unwrap_or_default(), "skipHandshake")
        .map(|value| value == "true" || value == "1")
        .unwrap_or(false);

    // The official h3 client waits for a server-initiated bidirectional
    // stream, then writes the raw room/session handshake into it.
    let stream = session
        .open_bi(session.session_id())
        .await
        .map_err(|error| H3Error::new(format!("open bidi: {error}")))?;
    let (mut recv, mut send) = tokio::io::split(stream);

    let (room_id, session_id, token, _skip, mut pending) =
        match read_seat_message(&mut recv, expects_token, expects_skip).await {
            Ok(value) => value,
            Err(error) => {
                tracing::debug!(%error, "seat handshake failed");
                close_with_error(&mut send, 522, "invalid room handshake").await;
                return Err(error);
            }
        };

    let seat = match matchmaker.consume_seat(&session_id, token.as_deref()) {
        Some(seat) => seat,
        None => {
            close_with_error(&mut send, 522, "invalid room id").await;
            return Err(H3Error::new("unknown seat"));
        }
    };

    if seat.room_id != room_id {
        matchmaker.restore_seat(seat);
        close_with_error(&mut send, 522, "invalid room id").await;
        return Err(H3Error::new("seat room mismatch"));
    }

    let room = match matchmaker.room(&room_id) {
        Some(room) => room,
        None => {
            close_with_error(&mut send, 522, "room not found").await;
            return Err(H3Error::new("room not found"));
        }
    };

    let (out_tx, out_rx) = mpsc::unbounded_channel();
    spawn_writer(send, out_rx);

    if let Err(error) = room
        .join(
            session_id.clone(),
            seat.token.clone(),
            seat.options.clone(),
            seat.auth.clone(),
            out_tx.clone(),
        )
        .await
    {
        let bytes = agoraeus_protocol::encode_error(error.code, &error.message);
        let _ = out_tx.send(Outbound::Bytes(Arc::new(bytes)));
        tokio::time::sleep(Duration::from_millis(100)).await;
        matchmaker.restore_seat(seat);
        return Err(error.into());
    }

    let mut left = false;
    for frame in take_frames(&mut pending)? {
        if frame.first().map(|byte| byte & 0x1f) == Some(agoraeus_protocol::LEAVE_ROOM) {
            left = true;
        }
        room.send_message(session_id.clone(), frame);
    }

    let mut buffer = vec![0u8; 8192];
    loop {
        match recv.read(&mut buffer).await {
            Ok(0) => break,
            Ok(size) => {
                pending.extend_from_slice(&buffer[..size]);
                for frame in take_frames(&mut pending)? {
                    if frame.first().map(|byte| byte & 0x1f) == Some(agoraeus_protocol::LEAVE_ROOM)
                    {
                        left = true;
                    }
                    room.send_message(session_id.clone(), frame);
                }
            }
            Err(_) => break,
        }
    }

    let reconnectable = room.is_reconnectable(&session_id).await;
    room.disconnect(session_id, left, None);
    if reconnectable && !left {
        matchmaker.restore_seat(seat);
    }
    Ok(())
}

fn spawn_writer<W>(mut send: W, mut out_rx: mpsc::UnboundedReceiver<Outbound>)
where
    W: AsyncWrite + Unpin + Send + 'static,
{
    tokio::spawn(async move {
        while let Some(outbound) = out_rx.recv().await {
            match outbound {
                Outbound::Bytes(bytes) => {
                    let mut frame = Vec::with_capacity(9 + bytes.len());
                    write_len(&mut frame, bytes.len() as u64);
                    frame.extend_from_slice(&bytes);
                    if send.write_all(&frame).await.is_err() || send.flush().await.is_err() {
                        break;
                    }
                }
                Outbound::Close { .. } => {
                    let _ = send.shutdown().await;
                    break;
                }
            }
        }
    });
}

async fn close_with_error<W>(send: &mut W, code: u32, message: &str)
where
    W: AsyncWrite + Unpin,
{
    let bytes = encode_error(code, message);
    let mut frame = Vec::with_capacity(9 + bytes.len());
    write_len(&mut frame, bytes.len() as u64);
    frame.extend_from_slice(&bytes);
    let _ = send.write_all(&frame).await;
    let _ = send.flush().await;
    let _ = send.shutdown().await;
}

type SeatHandshake = (String, String, Option<String>, bool, Vec<u8>);

async fn read_seat_message<R>(
    recv: &mut R,
    _expects_token: bool,
    expects_skip: bool,
) -> Result<SeatHandshake, H3Error>
where
    R: AsyncRead + Unpin,
{
    let mut buffer = Vec::new();
    let mut chunk = [0u8; 2048];
    loop {
        if let Some(parsed) = parse_seat_message(&buffer, _expects_token, expects_skip)? {
            return Ok(parsed);
        }
        let size = recv
            .read(&mut chunk)
            .await
            .map_err(|error| H3Error::new(format!("seat handshake read: {error}")))?;
        if size == 0 {
            return Err(H3Error::new("closed before seat handshake"));
        }
        buffer.extend_from_slice(&chunk[..size]);
    }
}

fn parse_seat_message(
    bytes: &[u8],
    _expects_token: bool,
    expects_skip: bool,
) -> Result<Option<SeatHandshake>, H3Error> {
    let (room_id, offset) = match read_string(bytes, 0) {
        Ok(value) => value,
        Err(_) => return Ok(None),
    };
    let (session_id, mut offset) = match read_string(bytes, offset) {
        Ok(value) => value,
        Err(_) => return Ok(None),
    };

    // The H3 client always appends a reconnection token when it has one,
    // even if the URL did not carry a `reconnectionToken` query parameter.
    // Treat it as optional: if the next bytes are a complete schema string,
    // consume it as the token; otherwise they are the first framed message.
    let token = match read_string(bytes, offset) {
        Ok((token, next)) => {
            offset = next;
            Some(token)
        }
        Err(_) => None,
    };

    let skip = if expects_skip {
        let Some(byte) = bytes.get(offset) else {
            return Ok(None);
        };
        offset += 1;
        *byte != 0
    } else {
        false
    };

    Ok(Some((
        room_id,
        session_id,
        token,
        skip,
        bytes[offset..].to_vec(),
    )))
}

fn take_frames(buffer: &mut Vec<u8>) -> Result<Vec<Vec<u8>>, H3Error> {
    let mut frames = Vec::new();
    while let Ok((length, offset)) = read_number(buffer, 0) {
        if length < 0 {
            return Err(H3Error::new("negative frame length"));
        }
        let length = length as usize;
        if buffer.len() < offset + length {
            break;
        }
        frames.push(buffer[offset..offset + length].to_vec());
        buffer.drain(..offset + length);
    }
    Ok(frames)
}

fn query_value<'a>(query: &'a str, key: &str) -> Option<&'a str> {
    query.split('&').find_map(|entry| {
        let (name, value) = entry.split_once('=')?;
        (name == key).then_some(value)
    })
}
