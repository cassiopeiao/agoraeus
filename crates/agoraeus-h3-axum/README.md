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

`H3Server::new()` generates a short-lived local leaf certificate. Its SHA-256
fingerprint is returned in matchmake responses so browsers and the official
`@colyseus/sdk` H3 transport can pin it with `serverCertificateHashes`. The
matchmake call itself is HTTPS: browser same-origin requests work, while
non-browser clients need to trust the certificate for that request.

Use a real certificate chain instead of the generated one when the HTTPS
endpoint is served behind a trusted hostname:

```rust,no_run
use agoraeus_h3_axum::H3Server;

# async fn run() -> Result<(), Box<dyn std::error::Error>> {
let server = H3Server::from_pem_file("fullchain.pem", "privkey.pem")?;
server.listen("0.0.0.0:2568".parse()?).await?;
# Ok(())
# }
```

Caller-supplied certificates are not fingerprinted into matchmaking; clients
validate them through the normal TLS trust store. The listener can also be
stopped cleanly:

```rust,no_run
# use agoraeus_h3_axum::H3Server;
# async fn run() -> Result<(), Box<dyn std::error::Error>> {
let server = H3Server::new()?;
server
    .listen_with_shutdown("0.0.0.0:2568".parse()?, async {
        let _ = tokio::signal::ctrl_c().await;
    })
    .await?;
# Ok(())
# }
```

```toml
agoraeus = { version = "0.1.1", features = ["h3"] }
```
