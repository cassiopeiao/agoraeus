use std::fmt;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use agoraeus_axum::Server;
use agoraeus_core::{JoinError, Outbound};
use agoraeus_protocol::{encode_error, read_number, read_string, write_len};
use axum::Router;
use axum::extract::Extension;
use axum::http::StatusCode;
use axum::routing::any;
use axum_server::tls_rustls::RustlsConfig;
use h3_axum::forked::{WebTransportUpgrade, h3_quinn, serve_webtransport_connection_with_axum};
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

    /// Wraps an existing axum server with a generated self-signed certificate.
    pub fn from_server(server: Server) -> Result<Self, H3Error> {
        let (cert_pem, key_pem) = generate_self_signed()?;
        Self::from_server_parts(server, cert_pem, key_pem, true)
    }

    /// Creates a server using an existing PEM certificate chain and private key.
    ///
    /// A trusted certificate is used as-is and no fingerprint is published to
    /// matchmaking; clients validate it through their normal TLS trust store.
    pub fn from_pem(
        cert_pem: impl Into<Vec<u8>>,
        key_pem: impl Into<Vec<u8>>,
    ) -> Result<Self, H3Error> {
        Self::from_server_with_pem(Server::new(), cert_pem.into(), key_pem.into())
    }

    /// Wraps an existing server with an existing PEM certificate chain and key.
    pub fn from_server_with_pem(
        server: Server,
        cert_pem: impl Into<Vec<u8>>,
        key_pem: impl Into<Vec<u8>>,
    ) -> Result<Self, H3Error> {
        Self::from_server_parts(server, cert_pem.into(), key_pem.into(), false)
    }

    /// Creates a server from PEM files on disk.
    pub fn from_pem_file(
        cert_path: impl AsRef<std::path::Path>,
        key_path: impl AsRef<std::path::Path>,
    ) -> Result<Self, H3Error> {
        let cert_pem = std::fs::read(cert_path)
            .map_err(|error| H3Error::new(format!("read certificate: {error}")))?;
        let key_pem = std::fs::read(key_path)
            .map_err(|error| H3Error::new(format!("read private key: {error}")))?;
        Self::from_pem(cert_pem, key_pem)
    }

    fn from_server_parts(
        server: Server,
        cert_pem: Vec<u8>,
        key_pem: Vec<u8>,
        publish_fingerprint: bool,
    ) -> Result<Self, H3Error> {
        let cert_der = first_certificate_der(&cert_pem)?;
        let fingerprint = Sha256::digest(&cert_der).to_vec();
        let inner = if publish_fingerprint {
            server.with_fingerprint(fingerprint.clone())
        } else {
            server
        };
        Ok(Self {
            inner,
            cert_pem,
            key_pem,
            fingerprint,
        })
    }

    /// The SHA-256 fingerprint of the leaf certificate presented to clients.
    ///
    /// It is published to matchmaking only for the generated self-signed
    /// certificate; a caller-supplied certificate relies on normal TLS trust.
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
        self.listen_with_shutdown(addr, std::future::pending::<()>())
            .await
    }

    /// Like [`Self::listen`], but returns when `shutdown` completes.
    pub async fn listen_with_shutdown<F>(self, addr: SocketAddr, shutdown: F) -> Result<(), H3Error>
    where
        F: std::future::Future<Output = ()> + Send + 'static,
    {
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
        let quic = run_quic(
            router,
            self.cert_pem_der_chain()?,
            self.key_pem_der()?,
            addr,
        );

        tokio::pin!(shutdown);
        tokio::select! {
            _ = shutdown => Ok(()),
            result = tcp => result.map_err(|error| H3Error::new(format!("HTTPS server: {error}"))),
            result = quic => result,
        }
    }

    fn cert_pem_der_chain(
        &self,
    ) -> Result<Vec<rustls::pki_types::CertificateDer<'static>>, H3Error> {
        let mut reader = std::io::BufReader::new(std::io::Cursor::new(&self.cert_pem));
        let certs = rustls_pemfile::certs(&mut reader)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|error| H3Error::new(format!("certificate PEM: {error}")))?;
        if certs.is_empty() {
            return Err(H3Error::new("certificate PEM is empty"));
        }
        Ok(certs)
    }

    fn key_pem_der(&self) -> Result<rustls::pki_types::PrivateKeyDer<'static>, H3Error> {
        let mut reader = std::io::BufReader::new(std::io::Cursor::new(&self.key_pem));
        rustls_pemfile::private_key(&mut reader)
            .map_err(|error| H3Error::new(format!("private key PEM: {error}")))?
            .ok_or_else(|| H3Error::new("private key PEM is empty"))
    }
}

fn generate_self_signed() -> Result<(Vec<u8>, Vec<u8>), H3Error> {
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
    let key_pair =
        rcgen::KeyPair::generate().map_err(|error| H3Error::new(format!("TLS key: {error}")))?;
    let certified = params
        .self_signed(&key_pair)
        .map_err(|error| H3Error::new(format!("TLS certificate: {error}")))?;
    Ok((
        certified.pem().into_bytes(),
        key_pair.serialize_pem().into_bytes(),
    ))
}

fn first_certificate_der(pem: &[u8]) -> Result<Vec<u8>, H3Error> {
    let mut reader = std::io::BufReader::new(std::io::Cursor::new(pem));
    let cert = rustls_pemfile::certs(&mut reader)
        .next()
        .transpose()
        .map_err(|error| H3Error::new(format!("certificate PEM: {error}")))?
        .ok_or_else(|| H3Error::new("certificate PEM is empty"))?;
    Ok(cert.to_vec())
}

#[derive(Clone)]
struct H3State {
    matchmaker: Arc<agoraeus_core::MatchMaker>,
}

async fn run_quic(
    router: Router,
    cert_chain: Vec<rustls::pki_types::CertificateDer<'static>>,
    key_der: rustls::pki_types::PrivateKeyDer<'static>,
    addr: SocketAddr,
) -> Result<(), H3Error> {
    let mut tls = rustls::ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(cert_chain, key_der)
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
    let h3_connection = h3_axum::forked::h3::server::builder()
        .enable_webtransport(true)
        .enable_extended_connect(true)
        .enable_datagram(true)
        .max_webtransport_sessions(1)
        .build(h3_axum::forked::h3_quinn::Connection::new(connection))
        .await
        .map_err(|error| H3Error::new(format!("HTTP/3 handshake: {error}")))?;

    serve_webtransport_connection_with_axum(
        router,
        h3_connection,
        std::num::NonZeroUsize::new(64).expect("non-zero capacity"),
    )
    .await?;
    Ok(())
}

async fn webtransport(
    upgrade: WebTransportUpgrade,
    Extension(state): Extension<H3State>,
) -> StatusCode {
    let session = match upgrade.accept().await {
        Ok(session) => session,
        Err(error) => {
            tracing::debug!(%error, "WebTransport upgrade failed");
            return StatusCode::BAD_REQUEST;
        }
    };

    if let Err(error) = run_session(session, state.matchmaker).await {
        tracing::debug!(%error, "WebTransport session ended");
    }
    StatusCode::OK
}

async fn run_session(
    session: h3_axum::forked::WebTransportSession,
    matchmaker: Arc<agoraeus_core::MatchMaker>,
) -> Result<(), H3Error> {
    // The official h3 client waits for a server-initiated bidirectional
    // stream, then writes the raw room/session handshake into it.
    let stream = session
        .open_bi()
        .await
        .map_err(|error| H3Error::new(format!("open bidi: {error}")))?;
    let (mut recv, mut send) = tokio::io::split(stream);

    let (room_id, session_id, token, _skip, mut pending) = match read_seat_message(&mut recv).await
    {
        Ok(value) => value,
        Err(error) => {
            tracing::debug!(%error, "seat handshake failed");
            close_with_error(&mut send, 522, "invalid room handshake").await;
            return Err(error);
        }
    };

    if room_id.is_empty() && session_id.is_empty() {
        return run_ping_pong(recv, send).await;
    }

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
        tokio::select! {
            _ = session.closed() => break,
            read = recv.read(&mut buffer) => match read {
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
    }

    room.disconnect(session_id.clone(), left, None);
    if !left && room.is_reconnectable(&session_id).await {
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

async fn read_seat_message<R>(recv: &mut R) -> Result<SeatHandshake, H3Error>
where
    R: AsyncRead + Unpin,
{
    let mut buffer = Vec::new();
    let mut chunk = [0u8; 2048];
    loop {
        if let Some(parsed) = parse_seat_message(&buffer)? {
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

fn parse_seat_message(bytes: &[u8]) -> Result<Option<SeatHandshake>, H3Error> {
    let (room_id, offset) = match read_string(bytes, 0) {
        Ok(value) => value,
        Err(_) => return Ok(None),
    };
    let (session_id, mut offset) = match read_string(bytes, offset) {
        Ok(value) => value,
        Err(_) => return Ok(None),
    };

    if room_id.is_empty() && session_id.is_empty() {
        return Ok(Some((
            room_id,
            session_id,
            None,
            false,
            bytes[offset..].to_vec(),
        )));
    }

    // The H3 SDK always puts the reconnection token in the seat message when
    // the seat reservation has one, and the skip flag when reconnecting with
    // `skipHandshake`. These are optional prefixes; they are followed by the
    // first framed room message only after JOIN_ROOM has been acknowledged, so
    // at handshake time any remaining bytes belong to them.
    let token = match read_string(bytes, offset) {
        Ok((token, next)) => {
            offset = next;
            Some(token)
        }
        Err(_) => None,
    };

    let skip = match read_bool(bytes, offset) {
        Some((skip, next)) => {
            offset = next;
            skip
        }
        None => false,
    };

    Ok(Some((
        room_id,
        session_id,
        token,
        skip,
        bytes[offset..].to_vec(),
    )))
}

async fn run_ping_pong<R, W>(mut recv: R, mut send: W) -> Result<(), H3Error>
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    let deadline = tokio::time::Instant::now() + Duration::from_secs(1);
    let mut pending = Vec::new();
    let mut buffer = vec![0u8; 1024];
    loop {
        tokio::select! {
            _ = tokio::time::sleep_until(deadline) => break,
            read = recv.read(&mut buffer) => {
                match read {
                    Ok(0) | Err(_) => break,
                    Ok(size) => pending.extend_from_slice(&buffer[..size]),
                }
            }
        }
        for frame in take_frames(&mut pending)? {
            if frame.first() == Some(&agoraeus_protocol::protocol::PING) {
                let mut out = Vec::with_capacity(2);
                write_len(&mut out, 1);
                out.push(agoraeus_protocol::protocol::PING);
                send.write_all(&out)
                    .await
                    .map_err(|error| H3Error::new(format!("ping write: {error}")))?;
                send.flush()
                    .await
                    .map_err(|error| H3Error::new(format!("ping flush: {error}")))?;
            }
        }
    }
    let _ = send.shutdown().await;
    Ok(())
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

fn read_bool(bytes: &[u8], offset: usize) -> Option<(bool, usize)> {
    let byte = *bytes.get(offset)?;
    // Schema booleans are a single 0/1 byte.
    Some((byte != 0, offset + 1))
}
