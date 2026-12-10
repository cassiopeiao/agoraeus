#![cfg(feature = "redis")]

use agoraeus_axum::Server;
use agoraeus_core::{Client, MessageType, Room};
use agoraeus_protocol::msgpack::Value;
use agoraeus_schema::{ArraySchema, Schema};

#[derive(Schema)]
struct TestState {
    messages: ArraySchema<String>,
}

struct TestRoom {
    state: TestState,
}

impl TestRoom {
    fn new() -> Self {
        Self {
            state: TestState {
                messages: ArraySchema::new(),
            },
        }
    }
}

#[async_trait::async_trait]
impl Room for TestRoom {
    fn state(&mut self) -> &mut dyn Schema {
        &mut self.state
    }

    async fn on_join(
        &mut self,
        client: &Client,
        _options: &Value,
        _auth: &Value,
    ) -> Result<(), agoraeus_core::JoinError> {
        self.state
            .messages
            .push(format!("{} joined", client.session_id));
        Ok(())
    }

    async fn on_message(&mut self, client: &Client, _message_type: &MessageType, data: &Value) {
        if let Some(text) = data.get("text").and_then(Value::as_str) {
            self.state
                .messages
                .push(format!("{}: {text}", client.session_id));
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn join_by_id_routes_to_the_owning_process() {
    let Ok(redis_url) = std::env::var("AGORAEUS_REDIS_URL") else {
        eprintln!("AGORAEUS_REDIS_URL not set; skipping redis cross-process test");
        return;
    };

    let listener_a = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr_a = listener_a.local_addr().unwrap();
    let listener_b = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr_b = listener_b.local_addr().unwrap();

    let room_name = format!("redis-cross-{}", uuid::Uuid::new_v4());
    let server_a = Server::with_redis(&redis_url, Some(addr_a.to_string()))
        .await
        .unwrap();
    server_a.define(&room_name, || Box::new(TestRoom::new()));
    tokio::spawn(async move {
        let _ = server_a.listen_on(listener_a).await;
    });

    let server_b = Server::with_redis(&redis_url, Some(addr_b.to_string()))
        .await
        .unwrap();
    server_b.define(&room_name, || Box::new(TestRoom::new()));
    tokio::spawn(async move {
        let _ = server_b.listen_on(listener_b).await;
    });

    // Give both subscribers time to establish their pub/sub connections.
    tokio::time::sleep(std::time::Duration::from_millis(150)).await;

    let client_a = agoraeus_client::Client::new(format!("http://{addr_a}"));
    let room_a = client_a
        .join_or_create(&room_name, Value::Map(Vec::new()))
        .await
        .unwrap();

    let client_b = agoraeus_client::Client::new(format!("http://{addr_b}"));
    let mut room_b = client_b
        .join_by_id(&room_a.reservation.room_id, Value::Map(Vec::new()))
        .await
        .unwrap();

    assert_eq!(room_a.reservation.room_id, room_b.reservation.room_id);
    // processId is a server-generated id; the public address is what proves the
    // reservation was served by process A.
    assert_eq!(
        room_b.reservation.public_address.as_deref(),
        Some(addr_a.to_string().as_str())
    );

    let mut data = Value::Map(Vec::new());
    if let Value::Map(entries) = &mut data {
        entries.push((Value::Str("text".into()), Value::Str("hello".into())));
    }
    room_b.send("chat", &data).await.unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;

    let room_id = room_a.reservation.room_id.clone();
    let token = format!("{}:{}", room_id, room_a.reservation.reconnection_token);
    drop(room_a);
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;

    let mut reconnected = client_b.reconnect(&token).await.unwrap();
    assert_eq!(reconnected.reservation.room_id, room_id);

    reconnected.leave().await.unwrap();
    room_b.leave().await.unwrap();
}

#[tokio::test]
async fn presence_commands_round_trip() {
    let Ok(redis_url) = std::env::var("AGORAEUS_REDIS_URL") else {
        eprintln!("AGORAEUS_REDIS_URL not set; skipping presence test");
        return;
    };
    let backend = agoraeus_core::RedisBackend::connect(&redis_url, "presence-test")
        .await
        .unwrap();
    let key = format!("presence:{}", uuid::Uuid::new_v4());

    backend.hset(&key, "a", "1").await.unwrap();
    assert_eq!(backend.hget(&key, "a").await.unwrap().as_deref(), Some("1"));
    assert_eq!(backend.hgetall(&key).await.unwrap().get("a").unwrap(), "1");
    assert_eq!(backend.hdel(&key, "a").await.unwrap(), 1);

    backend.sadd(&key, "m1").await.unwrap();
    assert!(backend.sismember(&key, "m1").await.unwrap());
    assert_eq!(backend.scard(&key).await.unwrap(), 1);
    assert_eq!(
        backend.smembers(&key).await.unwrap(),
        vec!["m1".to_string()]
    );
    assert_eq!(backend.srem(&key, "m1").await.unwrap(), 1);

    assert_eq!(backend.incr(&key).await.unwrap(), 1);
    assert_eq!(backend.decr(&key).await.unwrap(), 0);
    backend.set_ex(&key, "v", 30).await.unwrap();
    assert!(backend.exists(&key).await.unwrap());
    assert!(backend.expire(&key, 30).await.unwrap());
    assert_eq!(backend.del(&key).await.unwrap(), 1);
}
