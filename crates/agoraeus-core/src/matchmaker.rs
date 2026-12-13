use std::collections::HashMap;
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use agoraeus_protocol::msgpack::Value;
use dashmap::DashMap;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[cfg(feature = "redis")]
use crate::redis::RedisBackend;
use crate::room::{RoomHandle, RoomObject, spawn_room};

pub trait RoomFactory: Send + Sync + 'static {
    fn create(&self) -> Box<dyn RoomObject>;
}

impl<F> RoomFactory for F
where
    F: Fn() -> Box<dyn RoomObject> + Send + Sync + 'static,
{
    fn create(&self) -> Box<dyn RoomObject> {
        self()
    }
}

#[derive(Debug, Clone)]
pub struct MatchMakeError {
    pub code: u32,
    pub message: String,
}

impl MatchMakeError {
    pub fn new(code: u32, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }

    pub fn no_handler(name: &str) -> Self {
        Self::new(
            agoraeus_protocol::error_code::MATCHMAKE_NO_HANDLER,
            format!("no handler for room '{name}'"),
        )
    }

    pub fn invalid_room(name: &str) -> Self {
        Self::new(
            agoraeus_protocol::error_code::MATCHMAKE_INVALID_ROOM_ID,
            format!("room '{name}' not found"),
        )
    }

    pub fn invalid_criteria(name: &str) -> Self {
        Self::new(
            agoraeus_protocol::error_code::MATCHMAKE_INVALID_CRITERIA,
            format!("no rooms found with provided criteria for '{name}'"),
        )
    }

    pub fn expired() -> Self {
        Self::new(
            agoraeus_protocol::error_code::MATCHMAKE_EXPIRED,
            "seat reservation expired",
        )
    }

    pub fn backend(error: impl std::fmt::Display) -> Self {
        Self::new(
            agoraeus_protocol::error_code::MATCHMAKE_UNHANDLED,
            format!("redis backend error: {error}"),
        )
    }
}

impl std::fmt::Display for MatchMakeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} (code {})", self.message, self.code)
    }
}

impl std::error::Error for MatchMakeError {}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Reservation {
    pub name: String,
    pub room_id: String,
    pub process_id: String,
    pub session_id: String,
    pub reconnection_token: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub public_address: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fingerprint: Option<Vec<u8>>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RoomListing {
    pub name: String,
    pub room_id: String,
    pub process_id: String,
    pub clients: usize,
    pub max_clients: Option<usize>,
    pub created_at: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub public_address: Option<String>,
    #[serde(default)]
    pub locked: bool,
    #[serde(default)]
    pub private: bool,
    #[serde(default)]
    pub unlisted: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metadata: Option<serde_json::Value>,
}

#[derive(Clone, Debug)]
pub struct Seat {
    pub room_id: String,
    pub name: String,
    pub session_id: String,
    pub token: String,
    pub options: Value,
    pub auth: Value,
    pub created_at: Instant,
    /// True for a seat restored after a websocket disconnect. The room actor
    /// owns the slot in that case and will release it when reconnection expires.
    pub reconnectable: bool,
}

pub struct MatchMaker {
    handlers: RwLock<HashMap<String, Arc<dyn RoomFactory>>>,
    rooms: DashMap<String, RoomHandle>,
    seats: DashMap<String, Seat>,
    process_id: String,
    #[cfg(feature = "redis")]
    redis: Option<Arc<RedisBackend>>,
    #[cfg(feature = "redis")]
    public_address: Option<String>,
}

/// Filters applied by [`MatchMaker::query_rooms`]. `unlisted` is `None` for
/// the normal listing (unlisted rooms omitted), `Some(true)` for unlisted rooms
/// only, and `Some(false)` for listed rooms only.
#[derive(Clone, Debug, Default)]
pub struct RoomFilter {
    pub name: Option<String>,
    pub locked: Option<bool>,
    pub private: Option<bool>,
    pub unlisted: Option<bool>,
}

impl MatchMaker {
    pub fn new(process_id: impl Into<String>) -> Self {
        Self {
            handlers: RwLock::new(HashMap::new()),
            rooms: DashMap::new(),
            seats: DashMap::new(),
            process_id: process_id.into(),
            #[cfg(feature = "redis")]
            redis: None,
            #[cfg(feature = "redis")]
            public_address: None,
        }
    }

    #[cfg(feature = "redis")]
    pub fn with_redis(
        process_id: impl Into<String>,
        redis: Arc<RedisBackend>,
        public_address: Option<String>,
    ) -> Self {
        Self {
            handlers: RwLock::new(HashMap::new()),
            rooms: DashMap::new(),
            seats: DashMap::new(),
            process_id: process_id.into(),
            redis: Some(redis),
            public_address,
        }
    }

    #[cfg(feature = "redis")]
    pub fn redis(&self) -> Option<&Arc<RedisBackend>> {
        self.redis.as_ref()
    }

    #[cfg(feature = "redis")]
    pub fn start_redis(self: &Arc<Self>) {
        let Some(backend) = self.redis.clone() else {
            return;
        };
        backend.clone().start(Arc::downgrade(self));
        let weak = Arc::downgrade(self);
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(1));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                interval.tick().await;
                let Some(matchmaker) = weak.upgrade() else {
                    break;
                };
                matchmaker.sweep_expired_seats();
                matchmaker.sweep_empty_rooms();
                for room in matchmaker.rooms() {
                    let listing = matchmaker.listing_for(&room);
                    if let Err(error) = backend.upsert_listing(&listing).await {
                        tracing::warn!(%error, "failed to update redis room listing");
                    }
                }
                let count = matchmaker.rooms().len();
                let ccu: usize = matchmaker
                    .rooms()
                    .iter()
                    .map(RoomHandle::client_count)
                    .sum();
                if let Err(error) = backend
                    .set_room_count(&matchmaker.process_id, count, ccu)
                    .await
                {
                    tracing::warn!(%error, "failed to update redis room count");
                }
            }
        });
    }

    pub fn process_id(&self) -> &str {
        &self.process_id
    }

    pub fn define<F>(&self, name: impl Into<String>, factory: F)
    where
        F: Fn() -> Box<dyn RoomObject> + Send + Sync + 'static,
    {
        self.handlers
            .write()
            .expect("room handlers poisoned")
            .insert(name.into(), Arc::new(factory));
    }

    pub fn has_handler(&self, name: &str) -> bool {
        self.handlers
            .read()
            .expect("room handlers poisoned")
            .contains_key(name)
    }

    pub async fn join_or_create(
        &self,
        name: &str,
        options: Value,
        auth: Value,
    ) -> Result<Reservation, MatchMakeError> {
        self.sweep_expired_seats();
        self.sweep_empty_rooms();
        self.ensure_handler(name)?;
        if let Some(room) = self.find_room(name) {
            return self.reserve(name, &room, options, auth).await;
        }
        #[cfg(feature = "redis")]
        if let Some(listing) = self.find_remote_room(name).await? {
            match self
                .reserve_remote(&listing, options.clone(), auth.clone())
                .await
            {
                Ok(reservation) => return Ok(reservation),
                Err(error)
                    if error.code == agoraeus_protocol::error_code::MATCHMAKE_INVALID_ROOM_ID =>
                {
                    tracing::warn!(room_id = %listing.room_id, %error, "stale room listing");
                    self.remove_listing(&listing.room_id);
                }
                Err(error) => return Err(error),
            }
        }
        let room = self.create_room(name, options.clone()).await?;
        self.reserve(name, &room, options, auth).await
    }

    /// Creates a room without reserving a seat. Useful for persistent rooms
    /// created during application start-up.
    pub async fn create_room_only(
        &self,
        name: &str,
        options: Value,
    ) -> Result<String, MatchMakeError> {
        self.sweep_empty_rooms();
        let handle = self.create_room(name, options).await?;
        Ok(handle.room_id.clone())
    }

    pub async fn create(
        &self,
        name: &str,
        options: Value,
        auth: Value,
    ) -> Result<Reservation, MatchMakeError> {
        self.sweep_expired_seats();
        self.sweep_empty_rooms();
        self.ensure_handler(name)?;
        let room = self.create_room(name, options.clone()).await?;
        self.reserve(name, &room, options, auth).await
    }

    pub async fn join(
        &self,
        name: &str,
        options: Value,
        auth: Value,
    ) -> Result<Reservation, MatchMakeError> {
        self.sweep_expired_seats();
        self.sweep_empty_rooms();
        self.ensure_handler(name)?;
        if let Some(room) = self.find_room(name) {
            return self.reserve(name, &room, options, auth).await;
        }
        #[cfg(feature = "redis")]
        if let Some(listing) = self.find_remote_room(name).await? {
            return self.reserve_remote(&listing, options, auth).await;
        }
        Err(MatchMakeError::invalid_criteria(name))
    }

    pub async fn join_by_id(
        &self,
        room_id: &str,
        options: Value,
        auth: Value,
    ) -> Result<Reservation, MatchMakeError> {
        self.sweep_expired_seats();
        self.sweep_empty_rooms();
        if let Some(room) = self.room(room_id) {
            if room.is_closed() || room.is_full() || room.control().is_locked() {
                return Err(MatchMakeError::invalid_room(room_id));
            }
            let name = room.name.clone();
            return self.reserve(&name, &room, options, auth).await;
        }
        #[cfg(feature = "redis")]
        if let Some(listing) = self.find_remote_room_by_id(room_id).await? {
            if listing.locked {
                return Err(MatchMakeError::invalid_room(room_id));
            }
            return self.reserve_remote(&listing, options, auth).await;
        }
        Err(MatchMakeError::invalid_room(room_id))
    }

    /// Reconnect endpoint: validates a reconnection token against the seats
    /// retained for disconnected clients in the given room.
    pub async fn reconnect(
        &self,
        room_id: &str,
        options: &Value,
    ) -> Result<Reservation, MatchMakeError> {
        self.sweep_expired_seats();
        let token = options
            .get("reconnectionToken")
            .and_then(Value::as_str)
            .ok_or_else(|| {
                MatchMakeError::new(
                    agoraeus_protocol::error_code::MATCHMAKE_UNHANDLED,
                    "'reconnectionToken' must be provided for reconnection",
                )
            })?;
        if self.room(room_id).is_some() {
            let seat = self
                .seats
                .iter()
                .find(|entry| entry.room_id == room_id && entry.token == token)
                .map(|entry| entry.value().clone())
                .ok_or_else(MatchMakeError::expired)?;

            return Ok(Reservation {
                name: seat.name.clone(),
                room_id: seat.room_id.clone(),
                process_id: self.process_id.clone(),
                session_id: seat.session_id.clone(),
                reconnection_token: seat.token.clone(),
                public_address: self.public_address(),
                fingerprint: None,
            });
        }
        #[cfg(feature = "redis")]
        if let Some(listing) = self.find_remote_room_by_id(room_id).await? {
            if let Some(session_id) = self.remote_check_token(&listing, token).await? {
                return Ok(Reservation {
                    name: listing.name,
                    room_id: listing.room_id,
                    process_id: listing.process_id,
                    session_id,
                    reconnection_token: token.to_string(),
                    public_address: listing.public_address,
                    fingerprint: None,
                });
            }
        }
        Err(MatchMakeError::invalid_room(room_id))
    }

    /// Puts a consumed seat back after the websocket closed. The room actor
    /// keeps the disconnected client for the same timeout window.
    pub fn restore_seat(&self, mut seat: Seat) {
        seat.created_at = Instant::now();
        seat.reconnectable = true;
        self.seats.insert(seat.session_id.clone(), seat);
    }

    fn sweep_expired_seats(&self) {
        let ttl = Duration::from_secs(30);
        let expired: Vec<String> = self
            .seats
            .iter()
            .filter(|entry| entry.created_at.elapsed() >= ttl)
            .map(|entry| entry.session_id.clone())
            .collect();
        for session_id in expired {
            if let Some((_, seat)) = self.seats.remove(&session_id) {
                if !seat.reconnectable {
                    if let Some(room) = self.rooms.get(&seat.room_id) {
                        room.release_reservation();
                    }
                }
            }
        }
    }

    fn sweep_empty_rooms(&self) {
        let empty: Vec<String> = self
            .rooms
            .iter()
            .filter(|entry| {
                entry.client_count() == 0
                    && entry.slot_count() == 0
                    && entry.auto_dispose()
                    && entry.created_at.elapsed() >= Duration::from_secs(5)
            })
            .map(|entry| entry.room_id.clone())
            .collect();
        for room_id in empty {
            if let Some(room) = self.rooms.get(&room_id).map(|entry| entry.clone()) {
                // Mark the room closed before removing it from the map so a
                // concurrent reservation can observe the shutdown.
                room.shutdown();
                self.rooms.remove(&room_id);
                self.remove_listing(&room_id);
            }
        }
    }

    pub fn consume_seat(&self, session_id: &str, token: Option<&str>) -> Option<Seat> {
        let (_, seat) = self.seats.remove(session_id)?;
        if token.map(|token| token == seat.token).unwrap_or(true) {
            Some(seat)
        } else {
            self.seats.insert(session_id.to_string(), seat);
            None
        }
    }

    pub fn seat(&self, session_id: &str) -> Option<Seat> {
        self.seats.get(session_id).map(|entry| entry.clone())
    }

    pub fn room(&self, room_id: &str) -> Option<RoomHandle> {
        self.rooms
            .get(room_id)
            .filter(|entry| !entry.is_closed())
            .map(|entry| entry.clone())
    }

    pub fn rooms(&self) -> Vec<RoomHandle> {
        self.rooms.iter().map(|entry| entry.clone()).collect()
    }

    /// Lists local rooms plus rooms advertised by other processes.
    pub async fn list_rooms(&self) -> Vec<RoomListing> {
        self.query_rooms(&RoomFilter::default()).await
    }

    /// Queries local and remote room listings with the same filters as
    /// Colyseus' `matchMaker.query()`.
    pub async fn query_rooms(&self, filter: &RoomFilter) -> Vec<RoomListing> {
        #[allow(unused_mut)]
        let mut listings: HashMap<String, RoomListing> = self
            .rooms
            .iter()
            .filter(|entry| !entry.is_closed())
            .map(|entry| {
                let listing = self.listing_for(entry.value());
                (listing.room_id.clone(), listing)
            })
            .collect();

        #[cfg(feature = "redis")]
        if let Some(backend) = &self.redis {
            match backend.query_room_listings().await {
                Ok(remote) => {
                    for listing in remote {
                        listings.entry(listing.room_id.clone()).or_insert(listing);
                    }
                }
                Err(error) => tracing::warn!(%error, "failed to list remote rooms"),
            }
        }

        let unlisted = filter.unlisted.unwrap_or(false);
        let mut rooms: Vec<RoomListing> = listings
            .into_values()
            .filter(|listing| {
                listing.unlisted == unlisted
                    && filter
                        .name
                        .as_ref()
                        .map(|name| &listing.name == name)
                        .unwrap_or(true)
                    && filter
                        .locked
                        .map(|locked| listing.locked == locked)
                        .unwrap_or(true)
                    && filter
                        .private
                        .map(|private| listing.private == private)
                        .unwrap_or(true)
            })
            .collect();
        rooms.sort_by(|a, b| {
            a.name
                .cmp(&b.name)
                .then(a.clients.cmp(&b.clients))
                .then(a.room_id.cmp(&b.room_id))
        });
        rooms
    }

    /// Stops all local room actors and removes their Redis listings. Call this
    /// before process exit so other processes stop routing clients to us.
    pub async fn shutdown(&self) {
        let rooms = self.rooms();
        for room in &rooms {
            room.shutdown();
            self.rooms.remove(&room.room_id);
        }
        #[cfg(feature = "redis")]
        if let Some(backend) = &self.redis {
            if let Err(error) = backend.clear_process(&self.process_id).await {
                tracing::warn!(%error, "failed to clear process listings");
            }
        }
    }

    pub fn seat_count(&self) -> usize {
        self.seats.len()
    }

    fn ensure_handler(&self, name: &str) -> Result<(), MatchMakeError> {
        if self.has_handler(name) {
            Ok(())
        } else {
            Err(MatchMakeError::no_handler(name))
        }
    }

    fn find_room(&self, name: &str) -> Option<RoomHandle> {
        self.rooms
            .iter()
            .find(|entry| {
                let control = entry.control();
                entry.name == name
                    && !entry.is_closed()
                    && !entry.is_full()
                    && !control.is_locked()
                    && !control.is_private()
            })
            .map(|entry| entry.clone())
    }

    async fn create_room(&self, name: &str, options: Value) -> Result<RoomHandle, MatchMakeError> {
        let factory = self
            .handlers
            .read()
            .expect("room handlers poisoned")
            .get(name)
            .cloned()
            .ok_or_else(|| MatchMakeError::no_handler(name))?;
        let room = factory.create();
        let room_id = Uuid::new_v4().to_string();
        #[cfg(feature = "redis")]
        let handle = match spawn_room(
            room,
            room_id.clone(),
            name.to_string(),
            self.process_id.clone(),
            options,
            self.redis.clone(),
        )
        .await
        {
            Ok(handle) => handle,
            Err(message) => {
                return Err(MatchMakeError::new(
                    agoraeus_protocol::error_code::APPLICATION_ERROR,
                    message,
                ));
            }
        };
        #[cfg(not(feature = "redis"))]
        let handle = match spawn_room(
            room,
            room_id.clone(),
            name.to_string(),
            self.process_id.clone(),
            options,
        )
        .await
        {
            Ok(handle) => handle,
            Err(message) => {
                return Err(MatchMakeError::new(
                    agoraeus_protocol::error_code::APPLICATION_ERROR,
                    message,
                ));
            }
        };
        if self.rooms.contains_key(&handle.room_id) {
            handle.shutdown();
            return Err(MatchMakeError::new(
                agoraeus_protocol::error_code::APPLICATION_ERROR,
                "room id is already in use",
            ));
        }
        let room_id = handle.room_id.clone();
        self.rooms.insert(room_id.clone(), handle.clone());
        if let Err(error) = self.publish_listing(&handle).await {
            handle.shutdown();
            self.rooms.remove(&room_id);
            return Err(MatchMakeError::backend(error));
        }
        Ok(handle)
    }

    async fn reserve(
        &self,
        name: &str,
        room: &RoomHandle,
        options: Value,
        auth: Value,
    ) -> Result<Reservation, MatchMakeError> {
        if !room.try_reserve_slot() {
            return Err(MatchMakeError::new(
                agoraeus_protocol::error_code::MATCHMAKE_UNHANDLED,
                "room is full",
            ));
        }

        let session_id = Uuid::new_v4().to_string();
        let token = Uuid::new_v4().to_string();
        self.seats.insert(
            session_id.clone(),
            Seat {
                room_id: room.room_id.clone(),
                name: name.to_string(),
                session_id: session_id.clone(),
                token: token.clone(),
                options,
                auth,
                created_at: Instant::now(),
                reconnectable: false,
            },
        );
        if room.is_closed() {
            self.seats.remove(&session_id);
            room.release_reservation();
            return Err(MatchMakeError::invalid_room(name));
        }

        if let Err(error) = self.persist_room_listing(room).await {
            self.seats.remove(&session_id);
            room.release_reservation();
            return Err(error);
        }

        Ok(Reservation {
            name: name.to_string(),
            room_id: room.room_id.clone(),
            process_id: room.process_id.clone(),
            session_id,
            reconnection_token: token,
            public_address: self.public_address(),
            fingerprint: None,
        })
    }

    fn listing_for(&self, room: &RoomHandle) -> RoomListing {
        let created_at = unix_millis().saturating_sub(room.created_at.elapsed().as_millis() as u64);
        RoomListing {
            name: room.name.clone(),
            room_id: room.room_id.clone(),
            process_id: room.process_id.clone(),
            clients: room.slot_count(),
            max_clients: (room.max_clients() != usize::MAX).then_some(room.max_clients()),
            created_at,
            public_address: self.public_address(),
            locked: room.control().is_locked(),
            private: room.control().is_private(),
            unlisted: room.control().is_unlisted(),
            metadata: room.control().metadata(),
        }
    }

    fn public_address(&self) -> Option<String> {
        #[cfg(feature = "redis")]
        {
            self.public_address.clone()
        }
        #[cfg(not(feature = "redis"))]
        {
            None
        }
    }

    async fn persist_room_listing(&self, room: &RoomHandle) -> Result<(), MatchMakeError> {
        #[cfg(feature = "redis")]
        if let Some(backend) = &self.redis {
            let listing = self.listing_for(room);
            backend
                .upsert_listing(&listing)
                .await
                .map_err(MatchMakeError::backend)?;
        }
        #[cfg(not(feature = "redis"))]
        let _ = room;
        Ok(())
    }

    async fn publish_listing(&self, room: &RoomHandle) -> Result<(), String> {
        #[cfg(feature = "redis")]
        if let Some(backend) = &self.redis {
            let listing = self.listing_for(room);
            backend
                .upsert_listing(&listing)
                .await
                .map_err(|error| error.to_string())?;
        }
        #[cfg(not(feature = "redis"))]
        let _ = room;
        Ok(())
    }

    fn remove_listing(&self, room_id: &str) {
        #[cfg(feature = "redis")]
        if let Some(backend) = self.redis.clone() {
            let room_id = room_id.to_string();
            tokio::spawn(async move {
                if let Err(error) = backend.remove_listing(&room_id).await {
                    tracing::warn!(%error, %room_id, "failed to remove room listing");
                }
            });
        }
        #[cfg(not(feature = "redis"))]
        let _ = room_id;
    }

    #[cfg(feature = "redis")]
    async fn find_remote_room(&self, name: &str) -> Result<Option<RoomListing>, MatchMakeError> {
        let Some(backend) = &self.redis else {
            return Ok(None);
        };
        let mut listings = backend
            .query_room_listings()
            .await
            .map_err(MatchMakeError::backend)?;
        listings.retain(|listing| {
            listing.name == name
                && listing.process_id != self.process_id
                && !listing.locked
                && !listing.private
                && listing
                    .max_clients
                    .map(|max| listing.clients < max)
                    .unwrap_or(true)
        });
        let mut alive = Vec::with_capacity(listings.len());
        for listing in listings {
            if backend.check_process(&listing.process_id).await {
                alive.push(listing);
            } else {
                tracing::warn!(room_id = %listing.room_id, process_id = %listing.process_id, "removing stale room listing");
                self.remove_listing(&listing.room_id);
            }
        }
        let mut listings = alive;
        listings.sort_by(|a, b| {
            a.clients
                .cmp(&b.clients)
                .then(a.created_at.cmp(&b.created_at))
                .then(a.process_id.cmp(&b.process_id))
                .then(a.room_id.cmp(&b.room_id))
        });
        Ok(listings.into_iter().next())
    }

    #[cfg(feature = "redis")]
    async fn find_remote_room_by_id(
        &self,
        room_id: &str,
    ) -> Result<Option<RoomListing>, MatchMakeError> {
        let Some(backend) = &self.redis else {
            return Ok(None);
        };
        let listing = backend
            .get_room_listing(room_id)
            .await
            .map_err(MatchMakeError::backend)?;
        if listing
            .as_ref()
            .map(|listing| listing.process_id == self.process_id)
            .unwrap_or(false)
        {
            self.remove_listing(room_id);
            return Ok(None);
        }
        if let Some(listing) = &listing {
            if !backend.check_process(&listing.process_id).await {
                tracing::warn!(room_id, process_id = %listing.process_id, "removing stale room listing");
                self.remove_listing(room_id);
                return Ok(None);
            }
        }
        Ok(listing)
    }

    #[cfg(feature = "redis")]
    async fn reserve_remote(
        &self,
        listing: &RoomListing,
        options: Value,
        auth: Value,
    ) -> Result<Reservation, MatchMakeError> {
        let session_id = Uuid::new_v4().to_string();
        let token = Uuid::new_v4().to_string();
        let args = serde_json::json!([
            session_id,
            token,
            value_to_json(&options),
            value_to_json(&auth)
        ]);
        let result = self
            .remote_call(listing, "_agoraeusReserveSeat", args)
            .await?;
        if result.as_bool() != Some(true) {
            return Err(MatchMakeError::new(
                agoraeus_protocol::error_code::MATCHMAKE_UNHANDLED,
                "room is full",
            ));
        }
        Ok(Reservation {
            name: listing.name.clone(),
            room_id: listing.room_id.clone(),
            process_id: listing.process_id.clone(),
            session_id,
            reconnection_token: token,
            public_address: listing.public_address.clone(),
            fingerprint: None,
        })
    }

    #[cfg(feature = "redis")]
    async fn remote_check_token(
        &self,
        listing: &RoomListing,
        token: &str,
    ) -> Result<Option<String>, MatchMakeError> {
        let result = self
            .remote_call(
                listing,
                "_agoraeusCheckReconnectionToken",
                serde_json::json!([token]),
            )
            .await?;
        Ok(result.as_str().map(str::to_string))
    }

    #[cfg(feature = "redis")]
    async fn remote_call(
        &self,
        listing: &RoomListing,
        method: &str,
        args: serde_json::Value,
    ) -> Result<serde_json::Value, MatchMakeError> {
        let backend = self
            .redis
            .as_ref()
            .ok_or_else(|| MatchMakeError::backend("redis is not configured"))?;
        match backend
            .request(
                &format!("${}", listing.room_id),
                method,
                args,
                Duration::from_secs(2),
            )
            .await
        {
            Ok(value) => Ok(value),
            Err(crate::redis::RedisError::Remote { code, message }) => {
                Err(MatchMakeError::new(code, message))
            }
            Err(error) => Err(MatchMakeError::backend(error)),
        }
    }

    /// Handles an IPC call addressed to one of this process's rooms.
    #[cfg(feature = "redis")]
    pub async fn handle_remote(
        &self,
        room_id: &str,
        method: &str,
        args: serde_json::Value,
    ) -> Result<serde_json::Value, MatchMakeError> {
        let args = args.as_array().cloned().unwrap_or_default();
        match method {
            "_agoraeusReserveSeat" => {
                let session_id = args.first().and_then(|value| value.as_str());
                let token = args.get(1).and_then(|value| value.as_str());
                let (Some(session_id), Some(token)) = (session_id, token) else {
                    return Err(MatchMakeError::backend("invalid reserve args"));
                };
                let room = self
                    .room(room_id)
                    .ok_or_else(|| MatchMakeError::invalid_room(room_id))?;
                if !room.try_reserve_slot() {
                    return Ok(serde_json::json!(false));
                }
                self.seats.insert(
                    session_id.to_string(),
                    Seat {
                        room_id: room.room_id.clone(),
                        name: room.name.clone(),
                        session_id: session_id.to_string(),
                        token: token.to_string(),
                        options: args
                            .get(2)
                            .map(json_to_value)
                            .unwrap_or(Value::Map(Vec::new())),
                        auth: args
                            .get(3)
                            .map(json_to_value)
                            .unwrap_or(Value::Map(Vec::new())),
                        created_at: Instant::now(),
                        reconnectable: false,
                    },
                );
                if let Err(error) = self.persist_room_listing(&room).await {
                    self.seats.remove(session_id);
                    room.release_reservation();
                    return Err(error);
                }
                Ok(serde_json::json!(true))
            }
            "_agoraeusCheckReconnectionToken" | "checkReconnectionToken" => {
                let token = args.first().and_then(|value| value.as_str());
                let session_id = token.and_then(|token| {
                    self.seats
                        .iter()
                        .find(|entry| entry.room_id == room_id && entry.token == token)
                        .map(|entry| entry.session_id.clone())
                });
                Ok(session_id
                    .map(serde_json::Value::String)
                    .unwrap_or(serde_json::Value::Null))
            }
            "_agoraeusRoomInfo" => {
                let room = self
                    .room(room_id)
                    .ok_or_else(|| MatchMakeError::invalid_room(room_id))?;
                serde_json::to_value(self.listing_for(&room)).map_err(MatchMakeError::backend)
            }
            "_reserveSeat" => {
                let session_id = args.first().and_then(|value| value.as_str());
                let Some(session_id) = session_id else {
                    return Err(MatchMakeError::backend("invalid reserve args"));
                };
                let room = self
                    .room(room_id)
                    .ok_or_else(|| MatchMakeError::invalid_room(room_id))?;
                if !room.try_reserve_slot() {
                    return Ok(serde_json::json!(false));
                }
                self.seats.insert(
                    session_id.to_string(),
                    Seat {
                        room_id: room.room_id.clone(),
                        name: room.name.clone(),
                        session_id: session_id.to_string(),
                        token: Uuid::new_v4().to_string(),
                        options: args
                            .get(1)
                            .map(json_to_value)
                            .unwrap_or(Value::Map(Vec::new())),
                        auth: args
                            .get(2)
                            .map(json_to_value)
                            .unwrap_or(Value::Map(Vec::new())),
                        created_at: Instant::now(),
                        reconnectable: false,
                    },
                );
                if let Err(error) = self.persist_room_listing(&room).await {
                    self.seats.remove(session_id);
                    room.release_reservation();
                    return Err(error);
                }
                Ok(serde_json::json!(true))
            }
            other => Err(MatchMakeError::new(
                agoraeus_protocol::error_code::MATCHMAKE_UNHANDLED,
                format!("unknown remote method '{other}'"),
            )),
        }
    }
}

fn unix_millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis() as u64)
        .unwrap_or_default()
}

#[cfg(feature = "redis")]
fn value_to_json(value: &Value) -> serde_json::Value {
    use serde_json::Value as Json;
    match value {
        Value::Nil => Json::Null,
        Value::Bool(value) => Json::Bool(*value),
        Value::Int(value) => Json::from(*value),
        Value::UInt(value) => Json::from(*value),
        Value::Float(value) => Json::from(*value),
        Value::Str(value) => Json::String(value.clone()),
        Value::Bin(value) => Json::Array(
            value
                .iter()
                .map(|byte| Json::from(*byte))
                .collect::<Vec<_>>(),
        ),
        Value::Array(values) => Json::Array(values.iter().map(value_to_json).collect()),
        Value::Map(entries) => Json::Object(
            entries
                .iter()
                .map(|(key, value)| {
                    let key = key
                        .as_str()
                        .map(str::to_string)
                        .unwrap_or_else(|| format!("{key:?}"));
                    (key, value_to_json(value))
                })
                .collect(),
        ),
    }
}

#[cfg(feature = "redis")]
fn json_to_value(value: &serde_json::Value) -> Value {
    use serde_json::Value as Json;
    match value {
        Json::Null => Value::Nil,
        Json::Bool(value) => Value::Bool(*value),
        Json::Number(value) => {
            if let Some(value) = value.as_i64() {
                Value::Int(value)
            } else if let Some(value) = value.as_u64() {
                Value::UInt(value)
            } else {
                Value::Float(value.as_f64().unwrap_or_default())
            }
        }
        Json::String(value) => Value::Str(value.clone()),
        Json::Array(values) => Value::Array(values.iter().map(json_to_value).collect()),
        Json::Object(entries) => Value::Map(
            entries
                .iter()
                .map(|(key, value)| (Value::Str(key.clone()), json_to_value(value)))
                .collect(),
        ),
    }
}
