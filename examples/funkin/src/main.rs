//! Funkin-Online-Server lobby, migrated to agoraeus.
//!
//! This example intentionally keeps only the room/schema layer. Express,
//! Prisma/MongoDB, JWT, Discord, email and the static frontend are not part of
//! the port.

mod room;
mod schema;

use agoraeus::axum::Server;
use room::GameRoom;

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "agoraeus=info,funkin=info".into()),
        )
        .init();

    let server = Server::new();
    server.define("game", || Box::new(GameRoom::new()));
    let port = std::env::var("PORT").unwrap_or_else(|_| "2570".into());
    if let Err(error) = server.listen(format!("0.0.0.0:{port}")).await {
        eprintln!("server error: {error}");
    }
}
