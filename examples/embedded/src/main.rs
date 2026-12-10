use agoraeus_axum::Server;
use agoraeus_core::{Client, MessageType, Room, Value};
use agoraeus_schema::Schema;
use axum::Router;
use axum::routing::get;

#[derive(Schema)]
struct CounterState {
    value: u32,
}

struct CounterRoom {
    state: CounterState,
}

impl CounterRoom {
    fn new() -> Self {
        Self {
            state: CounterState { value: 0 },
        }
    }
}

#[async_trait::async_trait]
impl Room for CounterRoom {
    fn state(&mut self) -> &mut dyn Schema {
        &mut self.state
    }

    async fn on_message(&mut self, _client: &Client, message_type: &MessageType, _data: &Value) {
        if message_type == &MessageType::String("increment".into()) {
            self.state.value += 1;
        }
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();

    // Build the game server independently of the HTTP application.
    let game = Server::new();
    game.define("counter", || Box::new(CounterRoom::new()));

    // The application keeps its own routes; game routes live under /game.
    let app = Router::new()
        .route("/api/health", get(|| async { "ok" }))
        .route("/", get(|| async { "existing axum app" }))
        .nest("/game", game.router());

    let listener = tokio::net::TcpListener::bind("127.0.0.1:3000").await?;
    println!("app:  http://127.0.0.1:3000/");
    println!("game: http://127.0.0.1:3000/game/health");

    axum::serve(listener, app)
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await?;

    game.shutdown().await;
    Ok(())
}
