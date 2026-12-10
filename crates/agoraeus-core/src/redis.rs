use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Weak};
use std::time::Duration;

use dashmap::DashMap;
use futures_util::StreamExt;
use redis::AsyncCommands;
use serde_json::{Value as Json, json};
use tokio::sync::oneshot;

use crate::matchmaker::{MatchMaker, RoomListing};

const ROOMCACHES_KEY: &str = "roomcaches";
const ROOMCOUNT_KEY: &str = "roomcount";
const HEARTBEAT_PREFIX: &str = "agoraeus:proc:";
const HEARTBEAT_TTL_SECS: u64 = 10;
const COMMAND_TIMEOUT: Duration = Duration::from_secs(2);

#[derive(Debug, thiserror::Error)]
pub enum RedisError {
    #[error("redis: {0}")]
    Redis(#[from] redis::RedisError),
    #[error("json: {0}")]
    Json(#[from] serde_json::Error),
    #[error("ipc: {0}")]
    Ipc(String),
    #[error("redis command timed out")]
    Timeout,
    #[error("remote {code}: {message}")]
    Remote { code: u32, message: String },
}

async fn timed<T>(
    future: impl std::future::Future<Output = Result<T, redis::RedisError>>,
) -> Result<T, RedisError> {
    match tokio::time::timeout(COMMAND_TIMEOUT, future).await {
        Ok(result) => result.map_err(RedisError::from),
        Err(_) => Err(RedisError::Timeout),
    }
}

pub struct RedisBackend {
    client: redis::Client,
    commands: redis::aio::ConnectionManager,
    process_id: String,
    pending: DashMap<String, oneshot::Sender<(i32, Json)>>,
}

impl RedisBackend {
    pub async fn connect(url: &str, process_id: impl Into<String>) -> Result<Self, RedisError> {
        let client = redis::Client::open(url)?;
        let commands = client.get_connection_manager().await?;
        let backend = Self {
            client,
            commands,
            process_id: process_id.into(),
            pending: DashMap::new(),
        };
        backend.heartbeat().await?;
        Ok(backend)
    }

    pub fn process_id(&self) -> &str {
        &self.process_id
    }

    /// Starts the pub/sub listener. The task reconnects with a short backoff
    /// and keeps serving local matchmaking while Redis is unavailable.
    pub fn start(self: Arc<Self>, matchmaker: Weak<MatchMaker>) {
        let heartbeat = Arc::clone(&self);
        tokio::spawn(async move {
            loop {
                if let Err(error) = heartbeat.heartbeat().await {
                    tracing::warn!(%error, "redis heartbeat failed");
                }
                if let Err(error) = heartbeat.sweep_stale_listings().await {
                    tracing::warn!(%error, "redis stale listing sweep failed");
                }
                tokio::time::sleep(Duration::from_secs(2)).await;
            }
        });

        tokio::spawn(async move {
            loop {
                if let Err(error) = Self::subscribe(&self, &matchmaker).await {
                    tracing::warn!(%error, "redis subscriber disconnected");
                }
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        });
    }

    pub async fn process_alive(&self, process_id: &str) -> Result<bool, RedisError> {
        let mut connection = self.commands.clone();
        let key = format!("{HEARTBEAT_PREFIX}{process_id}");
        timed(connection.exists(key)).await
    }

    /// Confirms a remote process is actually serving, not just that its
    /// heartbeat key has not expired yet. A killed process may leave the key
    /// behind for up to `HEARTBEAT_TTL_SECS`.
    pub async fn check_process(&self, process_id: &str) -> bool {
        if process_id == self.process_id {
            return true;
        }
        match self.process_alive(process_id).await {
            Ok(false) => return false,
            Ok(true) => {}
            Err(error) => {
                tracing::warn!(%error, %process_id, "failed to read process heartbeat");
                return true;
            }
        }
        match self
            .request(
                &format!("p:{process_id}"),
                "healthcheck",
                json!([]),
                Duration::from_millis(500),
            )
            .await
        {
            Ok(_) => true,
            Err(RedisError::Ipc(_)) | Err(RedisError::Remote { .. }) => false,
            Err(error) => {
                tracing::warn!(%error, %process_id, "failed to healthcheck process");
                true
            }
        }
    }

    async fn heartbeat(&self) -> Result<(), RedisError> {
        let mut connection = self.commands.clone();
        let key = format!("{HEARTBEAT_PREFIX}{}", self.process_id);
        let _: () = timed(connection.set_ex(key, 1, HEARTBEAT_TTL_SECS)).await?;
        Ok(())
    }

    /// Removes listings left behind by processes whose heartbeat expired.
    /// Heartbeats are refreshed every 2s with a 10s TTL, so a crashed process
    /// is collected after roughly 10-12 seconds.
    pub async fn sweep_stale_listings(&self) -> Result<usize, RedisError> {
        let mut connection = self.commands.clone();
        let values: HashMap<String, String> = timed(connection.hgetall(ROOMCACHES_KEY)).await?;

        let mut stale_processes = HashSet::new();
        for payload in values.values() {
            let Ok(listing) = serde_json::from_str::<RoomListing>(payload) else {
                continue;
            };
            if listing.process_id == self.process_id
                || stale_processes.contains(&listing.process_id)
            {
                continue;
            }
            let key = format!("{}{}", HEARTBEAT_PREFIX, listing.process_id);
            let alive: bool = timed(connection.exists(key)).await?;
            if !alive {
                stale_processes.insert(listing.process_id.clone());
            }
        }

        let mut removed = 0;
        for (room_id, payload) in values {
            let Ok(listing) = serde_json::from_str::<RoomListing>(&payload) else {
                continue;
            };
            if stale_processes.contains(&listing.process_id) {
                let _: () = timed(connection.hdel(ROOMCACHES_KEY, &room_id)).await?;
                removed += 1;
            }
        }
        for process_id in stale_processes {
            let _: () = timed(connection.hdel(ROOMCOUNT_KEY, &process_id)).await?;
        }
        Ok(removed)
    }

    pub async fn clear_process(&self, process_id: &str) -> Result<(), RedisError> {
        let mut connection = self.commands.clone();
        let values: HashMap<String, String> = timed(connection.hgetall(ROOMCACHES_KEY)).await?;
        for (room_id, payload) in values {
            let Ok(listing) = serde_json::from_str::<RoomListing>(&payload) else {
                continue;
            };
            if listing.process_id == process_id {
                let _: () = timed(connection.hdel(ROOMCACHES_KEY, &room_id)).await?;
            }
        }
        let _: () = timed(connection.hdel(ROOMCOUNT_KEY, process_id)).await?;
        let _: () = timed(connection.del(format!("{HEARTBEAT_PREFIX}{process_id}"))).await?;
        Ok(())
    }

    async fn subscribe(
        backend: &Arc<Self>,
        matchmaker: &Weak<MatchMaker>,
    ) -> Result<(), RedisError> {
        let mut pubsub = backend.client.get_async_pubsub().await?;
        pubsub.psubscribe("$*").await?;
        pubsub.psubscribe("ipc:*").await?;
        pubsub
            .subscribe(format!("p:{}", backend.process_id))
            .await?;

        let mut messages = pubsub.on_message();
        while let Some(message) = messages.next().await {
            let channel = message.get_channel_name().to_string();
            let payload: String = match message.get_payload() {
                Ok(payload) => payload,
                Err(error) => {
                    tracing::warn!(%error, %channel, "invalid redis pubsub payload");
                    continue;
                }
            };

            if let Some(request_id) = channel.strip_prefix("ipc:") {
                match serde_json::from_str::<(i32, Json)>(&payload) {
                    Ok(reply) => {
                        if let Some((_, sender)) = backend.pending.remove(request_id) {
                            let _ = sender.send(reply);
                        }
                    }
                    Err(error) => {
                        tracing::warn!(%error, %request_id, "invalid ipc reply");
                    }
                }
                continue;
            }

            let parsed = serde_json::from_str::<(String, String, Json)>(&payload);
            let (method, request_id, args) = match parsed {
                Ok(parsed) => parsed,
                Err(error) => {
                    tracing::warn!(%error, %channel, "invalid ipc request");
                    continue;
                }
            };

            let reply_channel = format!("ipc:{request_id}");
            let result = if let Some(room_id) = channel.strip_prefix('$') {
                let Some(matchmaker) = matchmaker.upgrade() else {
                    continue;
                };
                // Every process receives the `$*` pattern. Only the owner of
                // the room may answer, otherwise the requester can get a
                // "room not found" reply from the wrong process.
                if matchmaker.room(room_id).is_none() {
                    continue;
                }
                match matchmaker.handle_remote(room_id, &method, args).await {
                    Ok(value) => (0, value),
                    Err(error) => (1, json!({ "code": error.code, "message": error.message })),
                }
            } else if channel == format!("p:{}", backend.process_id) {
                match method.as_str() {
                    "healthcheck" => (0, json!(true)),
                    other => (
                        1,
                        json!({ "code": 523, "message": format!("unknown process method '{other}'") }),
                    ),
                }
            } else {
                (1, json!({ "code": 523, "message": "unknown channel" }))
            };

            if let Err(error) = backend
                .publish(&reply_channel, &json!([result.0, result.1]))
                .await
            {
                tracing::warn!(%error, %reply_channel, "failed to publish ipc reply");
            }
        }
        Ok(())
    }

    pub async fn request(
        &self,
        channel: &str,
        method: &str,
        args: Json,
        timeout: Duration,
    ) -> Result<Json, RedisError> {
        let request_id = uuid::Uuid::new_v4().to_string();
        let (sender, receiver) = oneshot::channel();
        self.pending.insert(request_id.clone(), sender);

        let payload = json!([method, request_id, args]);
        if let Err(error) = self.publish(channel, &payload).await {
            self.pending.remove(&request_id);
            return Err(error);
        }

        match tokio::time::timeout(timeout, receiver).await {
            Ok(Ok((0, value))) => Ok(value),
            Ok(Ok((_, value))) => {
                let code = value.get("code").and_then(Json::as_u64).unwrap_or(523) as u32;
                let message = value
                    .get("message")
                    .and_then(Json::as_str)
                    .unwrap_or("remote call failed")
                    .to_string();
                Err(RedisError::Remote { code, message })
            }
            Ok(Err(_)) => {
                self.pending.remove(&request_id);
                Err(RedisError::Ipc("ipc reply channel closed".into()))
            }
            Err(_) => {
                self.pending.remove(&request_id);
                Err(RedisError::Ipc("ipc request timed out".into()))
            }
        }
    }

    async fn publish(&self, channel: &str, payload: &Json) -> Result<(), RedisError> {
        let mut connection = self.commands.clone();
        let _: i64 = timed(connection.publish(channel, payload.to_string())).await?;
        Ok(())
    }

    /// Read a hash field. Exposed to rooms through `RoomContext::presence`.
    pub async fn hget(&self, key: &str, field: &str) -> Result<Option<String>, RedisError> {
        let mut connection = self.commands.clone();
        timed(connection.hget(key, field)).await
    }

    pub async fn hset(&self, key: &str, field: &str, value: &str) -> Result<(), RedisError> {
        let mut connection = self.commands.clone();
        let _: () = timed(connection.hset(key, field, value)).await?;
        Ok(())
    }

    pub async fn sadd(&self, key: &str, member: &str) -> Result<i64, RedisError> {
        let mut connection = self.commands.clone();
        timed(connection.sadd(key, member)).await
    }

    pub async fn srem(&self, key: &str, member: &str) -> Result<i64, RedisError> {
        let mut connection = self.commands.clone();
        timed(connection.srem(key, member)).await
    }

    pub async fn smembers(&self, key: &str) -> Result<Vec<String>, RedisError> {
        let mut connection = self.commands.clone();
        timed(connection.smembers(key)).await
    }

    pub async fn hgetall(&self, key: &str) -> Result<HashMap<String, String>, RedisError> {
        let mut connection = self.commands.clone();
        timed(connection.hgetall(key)).await
    }

    pub async fn hdel(&self, key: &str, field: &str) -> Result<i64, RedisError> {
        let mut connection = self.commands.clone();
        timed(connection.hdel(key, field)).await
    }

    pub async fn del(&self, key: &str) -> Result<i64, RedisError> {
        let mut connection = self.commands.clone();
        timed(connection.del(key)).await
    }

    pub async fn exists(&self, key: &str) -> Result<bool, RedisError> {
        let mut connection = self.commands.clone();
        timed(connection.exists(key)).await
    }

    pub async fn sismember(&self, key: &str, member: &str) -> Result<bool, RedisError> {
        let mut connection = self.commands.clone();
        timed(connection.sismember(key, member)).await
    }

    pub async fn scard(&self, key: &str) -> Result<i64, RedisError> {
        let mut connection = self.commands.clone();
        timed(connection.scard(key)).await
    }

    pub async fn incr(&self, key: &str) -> Result<i64, RedisError> {
        let mut connection = self.commands.clone();
        timed(connection.incr(key, 1)).await
    }

    pub async fn decr(&self, key: &str) -> Result<i64, RedisError> {
        let mut connection = self.commands.clone();
        timed(connection.decr(key, 1)).await
    }

    pub async fn expire(&self, key: &str, seconds: u64) -> Result<bool, RedisError> {
        let mut connection = self.commands.clone();
        timed(connection.expire(key, seconds as i64)).await
    }

    pub async fn set_ex(&self, key: &str, value: &str, seconds: u64) -> Result<(), RedisError> {
        let mut connection = self.commands.clone();
        let _: () = timed(connection.set_ex(key, value, seconds)).await?;
        Ok(())
    }

    pub async fn upsert_listing(&self, listing: &RoomListing) -> Result<(), RedisError> {
        let payload = serde_json::to_string(listing)?;
        let mut connection = self.commands.clone();
        let _: () = timed(connection.hset(ROOMCACHES_KEY, &listing.room_id, payload)).await?;
        Ok(())
    }

    pub async fn remove_listing(&self, room_id: &str) -> Result<(), RedisError> {
        let mut connection = self.commands.clone();
        let _: () = timed(connection.hdel(ROOMCACHES_KEY, room_id)).await?;
        Ok(())
    }

    pub async fn get_room_listing(&self, room_id: &str) -> Result<Option<RoomListing>, RedisError> {
        let mut connection = self.commands.clone();
        let payload: Option<String> = timed(connection.hget(ROOMCACHES_KEY, room_id)).await?;
        Ok(match payload {
            Some(payload) => serde_json::from_str(&payload).ok(),
            None => None,
        })
    }

    pub async fn query_room_listings(&self) -> Result<Vec<RoomListing>, RedisError> {
        let mut connection = self.commands.clone();
        let values: HashMap<String, String> = timed(connection.hgetall(ROOMCACHES_KEY)).await?;
        Ok(values
            .into_values()
            .filter_map(|payload| serde_json::from_str(&payload).ok())
            .collect())
    }

    pub async fn clear_room_count(&self, process_id: &str) -> Result<(), RedisError> {
        let mut connection = self.commands.clone();
        let _: () = timed(connection.hdel(ROOMCOUNT_KEY, process_id)).await?;
        Ok(())
    }

    pub async fn set_room_count(
        &self,
        process_id: &str,
        room_count: usize,
        ccu: usize,
    ) -> Result<(), RedisError> {
        let mut connection = self.commands.clone();
        let value = format!("{room_count},{ccu}");
        let _: () = timed(connection.hset(ROOMCOUNT_KEY, process_id, value)).await?;
        Ok(())
    }
}
