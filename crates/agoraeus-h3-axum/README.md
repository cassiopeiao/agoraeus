# agoraeus-h3-axum

HTTP/3 + WebTransport transport for [agoraeus](https://crates.io/crates/agoraeus).
It mirrors Colyseus' `@colyseus/h3-transport`: the matchmaking HTTP API is served
over HTTPS and room traffic runs over WebTransport on the same port.

```rust,no_run
use agoraeus_h3_axum::H3Server;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let server = H3Server::new()?;
    server.listen("0.0.0.0:2568".parse()?).await?;
    Ok(())
}
```

The server generates a short-lived local leaf certificate. Its SHA-256
fingerprint is returned in matchmake responses so browsers and the official
`@colyseus/sdk` H3 transport can pin it with `serverCertificateHashes`. The
matchmake call itself is HTTPS: browser same-origin requests work, while
non-browser clients need to trust the certificate for that request.
