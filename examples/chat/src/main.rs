use agoraeus_axum::Server;
use agoraeus_core::{Client, InputFrame, MessageType, RequestOutcome, Room, Value};
use agoraeus_schema::{ArraySchema, MapSchema, Schema, SchemaMap, SchemaType, SetSchema};

#[derive(Schema, Clone)]
struct ChatMessage {
    author: String,
    text: String,
}

#[derive(Schema, Clone)]
struct Person {
    name: String,
    ping: u32,
}

#[derive(Schema, Clone)]
#[agoraeus(extends = Person)]
struct Player {
    #[agoraeus(parent)]
    person: Person,
    score: u32,
}

#[derive(Schema, Clone)]
struct ChatMeta {
    title: String,
    count: u32,
    ratio: f64,
    small: f32,
    flag: bool,
    tags: ArraySchema<String>,
    note: Option<String>,
}

#[derive(Schema, Default)]
struct PlayerInput {
    x: f32,
    y: f32,
    seq: u32,
    label: String,
    power: f64,
}

#[derive(Schema)]
struct ChatState {
    messages: ArraySchema<ChatMessage>,
    meta: ChatMeta,
    scores: MapSchema<u32>,
    flags: SetSchema<String>,
    empty: ArraySchema<String>,
    plain: Vec<String>,
    person: Person,
    player: Player,
    cast: SchemaMap<Person>,
}

struct ChatRoom {
    state: ChatState,
}

impl ChatRoom {
    fn new() -> Self {
        let mut tags = ArraySchema::new();
        tags.push("a".into());
        tags.push("b".into());
        let mut scores = MapSchema::new();
        scores.set("alice", 10);
        scores.set("bob", 20);
        let mut flags = SetSchema::new();
        flags.insert("ready".into());
        let mut cast = SchemaMap::new();
        cast.set(
            "alice",
            Person {
                name: "alice".into(),
                ping: 4,
            },
        );
        cast.set(
            "bob",
            Player {
                person: Person {
                    name: "bob".into(),
                    ping: 5,
                },
                score: 99,
            },
        );
        Self {
            state: ChatState {
                messages: ArraySchema::new(),
                meta: ChatMeta {
                    title: "agoraeus".into(),
                    count: 7,
                    ratio: 1.5,
                    small: 2.5,
                    flag: true,
                    tags,
                    note: None,
                },
                scores,
                flags,
                empty: ArraySchema::new(),
                plain: vec!["x".into()],
                person: Person {
                    name: "spectator".into(),
                    ping: 3,
                },
                player: Player {
                    person: Person {
                        name: "inherited".into(),
                        ping: 8,
                    },
                    score: 42,
                },
                cast,
            },
        }
    }

    fn push(&mut self, author: impl Into<String>, text: impl Into<String>) {
        self.state.messages.push(ChatMessage {
            author: author.into(),
            text: text.into(),
        });
        while self.state.messages.len() > 100 {
            self.state.messages.remove(0);
        }
    }
}

#[async_trait::async_trait]
impl Room for ChatRoom {
    fn state(&mut self) -> &mut dyn Schema {
        &mut self.state
    }

    async fn on_create(&mut self, _options: &Value) {
        self.push("server", "chat room created");
    }

    async fn on_join(
        &mut self,
        client: &Client,
        _options: &Value,
        _auth: &Value,
    ) -> Result<(), agoraeus_core::JoinError> {
        self.push("server", format!("{} joined", client.session_id));
        Ok(())
    }

    async fn on_leave(&mut self, client: &Client, _code: Option<u16>) {
        self.push("server", format!("{} left", client.session_id));
    }

    fn validate_message(
        &self,
        _client: &Client,
        message_type: &MessageType,
        _data: &Value,
    ) -> Result<(), String> {
        if matches!(message_type, MessageType::String(value) if value == "bad") {
            Err("rejected by validator".into())
        } else {
            Ok(())
        }
    }

    async fn on_message(&mut self, client: &Client, message_type: &MessageType, data: &Value) {
        tracing::debug!(?message_type, ?data, "chat message");
        let MessageType::String(kind) = message_type else {
            return;
        };
        match kind.as_str() {
            "edit" => {
                if let Some(last) = self.state.messages.get_mut(self.state.messages.len() - 1) {
                    last.text = "edited".into();
                }
            }
            "shrink" => {
                if self.state.messages.len() > 1 {
                    self.state.messages.remove(0);
                }
            }
            "title" => {
                self.state.meta.title = "changed".into();
            }
            "meta" => {
                self.state.meta = ChatMeta {
                    title: "replaced".into(),
                    count: 99,
                    ratio: 2.5,
                    small: 3.5,
                    flag: false,
                    tags: ArraySchema::new(),
                    note: None,
                };
            }
            "bump" => {
                self.state.meta.count += 1;
                self.state.player.score += 1;
                self.state.scores.set("carol", 30);
                self.state.flags.insert("go".into());
            }
            "cast" => {
                self.state.cast.set(
                    "bob",
                    Player {
                        person: Person {
                            name: "bob".into(),
                            ping: 5,
                        },
                        score: 100,
                    },
                );
            }
            "remove" => {
                self.state.scores.delete("bob");
                if !self.state.flags.is_empty() {
                    self.state.flags.remove(0);
                }
            }
            "chat" => {
                let Some(text) = data.get("text").and_then(Value::as_str) else {
                    return;
                };
                self.push(client.session_id.clone(), text);
            }
            _ => {}
        }
    }

    fn on_message_schema(&mut self, _client: &Client, message_type: &MessageType, payload: &[u8]) {
        let label = match message_type {
            MessageType::String(value) => value.clone(),
            MessageType::Number(value) => value.to_string(),
        };
        self.push("schema", format!("{label}:{}", payload.len()));
    }

    fn on_input(&mut self, _client: &Client, reliable: bool, timed: bool, payload: &[u8]) {
        self.push("input", format!("{reliable}:{timed}:{}", payload.len()));
    }

    fn input_type(&self) -> Option<SchemaType> {
        Some(SchemaType::of::<PlayerInput>())
    }

    fn on_input_typed(
        &mut self,
        _client: &Client,
        _reliable: bool,
        timed: bool,
        input: &InputFrame,
    ) {
        let x = input
            .get_by_name("x")
            .and_then(|value| value.as_f64())
            .unwrap_or_default();
        let y = input
            .get_by_name("y")
            .and_then(|value| value.as_f64())
            .unwrap_or_default();
        let seq = input
            .get_by_name("seq")
            .and_then(|value| value.as_u64())
            .unwrap_or_default();
        let label = input
            .get_by_name("label")
            .and_then(|value| value.as_str())
            .unwrap_or_default();
        let power = input
            .get_by_name("power")
            .and_then(|value| value.as_f64())
            .unwrap_or_default();
        self.push(
            "typed",
            format!("typed:{x:.2}:{y:.2}:{seq}:{label}:{power:.2}:{timed}"),
        );
    }

    async fn on_request(
        &mut self,
        client: &Client,
        message_type: &MessageType,
        data: &Value,
    ) -> RequestOutcome {
        if message_type == &MessageType::String("echo".to_string()) {
            return RequestOutcome::Ok(Some(data.clone()));
        }
        self.on_message(client, message_type, data).await;
        RequestOutcome::Ok(None)
    }

    fn max_clients(&self) -> usize {
        100
    }

    fn patch_rate_ms(&self) -> u64 {
        50
    }
}

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "agoraeus=info,chat=info".into()),
        )
        .init();

    let server = match std::env::var("REDIS_URL") {
        Ok(redis_url) => {
            let public_address = std::env::var("PUBLIC_ADDRESS").ok();
            match Server::with_redis(&redis_url, public_address).await {
                Ok(server) => server,
                Err(error) => {
                    eprintln!("redis error: {error}");
                    return;
                }
            }
        }
        Err(_) => Server::new(),
    };
    server.define("chat", || Box::new(ChatRoom::new()));
    let port = std::env::var("PORT").unwrap_or_else(|_| "2567".into());
    if let Err(error) = server.listen(format!("0.0.0.0:{port}")).await {
        eprintln!("server error: {error}");
    }
}
