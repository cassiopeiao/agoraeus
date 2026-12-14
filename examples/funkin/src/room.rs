//! Core lobby/game room extracted from Funkin-Online-Server.
//!
//! Deliberately excludes Express/Prisma/JWT/Discord/email integrations. The
//! room keeps the original message names, schema field names and gameplay
//! state transitions so an 0.18 client can drive it.

use std::collections::HashMap;
use std::time::{Duration, Instant};

use agoraeus::core::{Client, JoinError, MessageType, Room, RoomContext, Value, async_trait};
use agoraeus::schema::Schema;
use serde_json::json;

use crate::schema::{Person, Player, RoomState};

const PROTOCOL_VERSION: i64 = 11;
const MAX_CLIENTS: usize = 8;

#[derive(Clone)]
struct Profile {
    name: String,
    hue: f64,
    last_ping_sent: Instant,
    ping_ms: f64,
}

pub struct GameRoom {
    state: RoomState,
    context: Option<RoomContext>,
    profiles: HashMap<String, Profile>,
    chart_hash: String,
    max_clients: usize,
    last_ping: Instant,
    pending_check_chart: HashMap<u64, String>,
    next_check_chart_id: u64,
}

impl GameRoom {
    pub fn new() -> Self {
        Self {
            state: RoomState::new(),
            context: None,
            profiles: HashMap::new(),
            chart_hash: String::new(),
            max_clients: MAX_CLIENTS,
            last_ping: Instant::now(),
            pending_check_chart: HashMap::new(),
            next_check_chart_id: 1000,
        }
    }

    fn context(&self) -> &RoomContext {
        self.context.as_ref().expect("room context is injected")
    }

    fn is_host(&self, client: &Client) -> bool {
        self.state.host.as_deref() == Some(client.session_id.as_str())
    }

    fn player_name(&self, session_id: &str) -> String {
        self.profiles
            .get(session_id)
            .map(|profile| profile.name.clone())
            .or_else(|| {
                self.state
                    .players
                    .get(session_id)
                    .map(|player| player.person.name.clone())
            })
            .unwrap_or_else(|| "Player".to_string())
    }

    fn broadcast_log(&self, text: impl Into<String>) {
        self.context().broadcast("log", log_value(text));
    }

    fn send_alert(&self, client: &Client, text: &str) {
        client.send("alert", &Value::Str(text.to_string()));
    }

    fn update_metadata(&self) {
        let clients = self.state.players.len() + self.state.spectators.len();
        self.context().set_metadata(json!({
            "name": "Funkin Lobby",
            "clients": clients,
            "maxClients": self.max_clients,
            "started": self.state.is_started,
        }));
    }

    fn update_sides(&mut self) {
        let sessions: Vec<String> = self
            .state
            .players
            .iter()
            .map(|(session, _)| session.to_string())
            .collect();
        let mut counts = [0.0f64, 0.0f64];
        for session in sessions {
            if let Some(player) = self.state.players.get_mut(&session) {
                let side = usize::from(player.bf_side);
                player.ox = counts[side];
                counts[side] += 1.0;
            }
        }
    }

    fn all_players_loaded(&self) -> bool {
        !self.state.players.is_empty()
            && self
                .state
                .players
                .iter()
                .all(|(_, player)| player.person.has_loaded)
    }

    fn all_players_ended(&self) -> bool {
        !self.state.players.is_empty()
            && self
                .state
                .players
                .iter()
                .all(|(_, player)| player.has_ended)
    }

    fn all_players_ready(&self) -> bool {
        !self.state.players.is_empty()
            && self
                .state
                .players
                .iter()
                .all(|(_, player)| player.is_ready && player.person.has_song)
    }

    fn start_song(&mut self) {
        if !self.all_players_ready() {
            return;
        }
        let max_per_side = self.max_clients / 2;
        let mut side_counts = [0usize; 2];
        for (_, player) in self.state.players.iter() {
            side_counts[usize::from(player.bf_side)] += 1;
        }
        if side_counts.iter().any(|count| *count > max_per_side) {
            return;
        }
        let sessions: Vec<String> = self
            .state
            .players
            .iter()
            .map(|(session, _)| session.to_string())
            .collect();
        for session in sessions {
            if let Some(player) = self.state.players.get_mut(&session) {
                player.score = 0.0;
                player.misses = 0.0;
                player.sicks = 0.0;
                player.goods = 0.0;
                player.bads = 0.0;
                player.shits = 0.0;
                player.song_points = 0.0;
                player.max_combo = 0.0;
                player.person.has_loaded = false;
                player.has_ended = false;
                player.is_ready = false;
            }
        }
        self.state.is_started = true;
        self.state.health = 1.0;
        self.context().lock();
        self.context()
            .broadcast_after_patch("gameStarted", Value::Str(String::new()));
    }

    fn end_song(&mut self) {
        let sessions: Vec<String> = self
            .state
            .players
            .iter()
            .map(|(session, _)| session.to_string())
            .collect();
        for session in sessions {
            if let Some(player) = self.state.players.get_mut(&session) {
                player.is_ready = false;
                player.botplay = false;
            }
        }
        self.state.is_started = false;
        self.context().unlock();
        self.context()
            .broadcast_after_patch("endSong", Value::Str(String::new()));
    }

    fn restart_lobby(&mut self) {
        self.state.reset_gameplay();
        self.context().unlock();
        self.broadcast_log("The lobby was reset.");
    }

    fn set_skin(&mut self, session: &str, skin: Option<Vec<String>>, skin_url: Option<String>) {
        if let Some(player) = self.state.players.get_mut(session) {
            player.skin = agoraeus::schema::ArraySchema::new();
            if let Some(skin) = skin {
                for value in skin {
                    player.skin.push(value);
                }
            }
            player.skin_url = skin_url;
        }
    }

    fn update_arrow_colors(&mut self, session: &str, layers: &[Value]) {
        let Some(player) = self.state.players.get_mut(session) else {
            return;
        };
        for (layer_index, layer) in layers.iter().enumerate() {
            let Value::Map(entries) = layer else {
                continue;
            };
            for (key, value) in entries {
                let Some(mania) = key.as_str() else {
                    continue;
                };
                let colors = flatten_colors(value);
                if layer_index == 0 {
                    player.set_arrow_colors(mania, colors);
                } else {
                    player.set_arrow_colors_pixel(mania, colors);
                }
            }
        }
    }

    fn remove_session(&mut self, session: &str) {
        self.profiles.remove(session);
        self.state.players.delete(session);
        self.state.spectators.delete(session);
        if self.state.host.as_deref() == Some(session) {
            self.state.host = self
                .state
                .players
                .iter()
                .map(|(session, _)| session.to_string())
                .next()
                .or_else(|| {
                    self.state
                        .spectators
                        .iter()
                        .map(|(session, _)| session.to_string())
                        .next()
                });
        }
        self.update_sides();
        self.update_metadata();
    }
}

#[async_trait]
impl Room for GameRoom {
    fn state(&mut self) -> &mut dyn Schema {
        &mut self.state
    }

    fn set_context(&mut self, context: RoomContext) {
        self.context = Some(context);
    }

    async fn on_create(&mut self, _options: &Value) {
        self.state.health = 1.0;
        self.context().set_max_clients(self.max_clients);
        self.context().set_auto_dispose(true);
        self.context().set_interval(Duration::from_secs(5), 1);
        self.update_metadata();
        tracing::info!(room_id = %self.context().room_id(), "funkin lobby created");
    }

    async fn on_auth(
        &mut self,
        _client: &Client,
        options: &Value,
        _auth: &Value,
    ) -> Result<Value, JoinError> {
        let name = options
            .get("name")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim();
        if name.len() < 3 {
            return Err(JoinError {
                code: 5000,
                message: "Too short name!".to_string(),
            });
        }
        if name.chars().count() > 14 {
            return Err(JoinError {
                code: 5001,
                message: "Too long name!".to_string(),
            });
        }
        if let Some(protocol) = options.get("protocol").and_then(Value::as_i64)
            && protocol != PROTOCOL_VERSION
        {
            return Err(JoinError {
                code: 5003,
                message: format!(
                    "This client version is not supported on this server! Protocol: {protocol}, latest: {PROTOCOL_VERSION}"
                ),
            });
        }
        Ok(Value::Bool(true))
    }

    async fn on_join(
        &mut self,
        client: &Client,
        options: &Value,
        _auth: &Value,
    ) -> Result<(), JoinError> {
        let name = options
            .get("name")
            .and_then(Value::as_str)
            .unwrap_or("Player")
            .trim()
            .to_string();
        let hue = options.get("hue").and_then(Value::as_f64).unwrap_or(250.0);

        if self.state.is_started {
            self.state
                .spectators
                .set(client.session_id.clone(), Person::new(&name));
        } else {
            let mut player = Player::new(&name);
            player.points = options.get("points").and_then(Value::as_f64).unwrap_or(0.0);
            player.skin_url = options
                .get("skinURL")
                .and_then(Value::as_str)
                .map(str::to_string);
            player.note_skin = options
                .get("noteSkin")
                .and_then(Value::as_str)
                .map(str::to_string);
            player.note_skin_mod = options
                .get("noteSkinMod")
                .and_then(Value::as_str)
                .map(str::to_string);
            player.note_skin_url = options
                .get("noteSkinURL")
                .and_then(Value::as_str)
                .map(str::to_string);

            if let Some(skin) = options.get("skin").and_then(Value::as_array) {
                for value in skin.iter().filter_map(Value::as_str) {
                    player.skin.push(value.to_string());
                }
            }

            let mut side_count = [0usize, 0usize];
            for (_, existing) in self.state.players.iter() {
                side_count[usize::from(existing.bf_side)] += 1;
            }
            player.bf_side = side_count[0] > side_count[1];

            if let Some(Value::Map(entries)) = options.get("gameplaySettings") {
                for (key, value) in entries {
                    if let Some(key) = key.as_str() {
                        player.gameplay_settings.set(key, value_to_string(value));
                    }
                }
            }
            if let Some(layers) = options.get("arrowRGB").and_then(Value::as_array) {
                for (layer_index, layer) in layers.iter().enumerate() {
                    let Value::Map(entries) = layer else {
                        continue;
                    };
                    for (key, value) in entries {
                        let Some(mania) = key.as_str() else {
                            continue;
                        };
                        let colors = flatten_colors(value);
                        if layer_index == 0 {
                            player.set_arrow_colors(mania, colors);
                        } else {
                            player.set_arrow_colors_pixel(mania, colors);
                        }
                    }
                }
            }

            self.state.players.set(client.session_id.clone(), player);
            self.update_sides();
        }

        if self.state.host.is_none() {
            self.state.host = Some(client.session_id.clone());
        }
        self.profiles.insert(
            client.session_id.clone(),
            Profile {
                name: name.clone(),
                hue,
                last_ping_sent: Instant::now(),
                ping_ms: 0.0,
            },
        );
        self.update_metadata();

        self.context()
            .broadcast_after_patch("log", log_value(format!("{name} has joined the room!")));
        self.context().send_to(client, "checkChart", None, true);

        // The original sends `checkChart` once after the join patch and again
        // one second later, so a client that installs its room handlers after
        // the first message does not miss the chart check.
        let timer_id = self.next_check_chart_id;
        self.next_check_chart_id += 1;
        self.pending_check_chart
            .insert(timer_id, client.session_id.clone());
        self.context().set_timeout(Duration::from_secs(1), timer_id);
        Ok(())
    }

    async fn on_leave(&mut self, client: &Client, code: Option<u16>) {
        let name = self.player_name(&client.session_id);
        self.remove_session(&client.session_id);
        if self.state.host.is_none() && self.state.players.is_empty() {
            self.state.reset_gameplay();
        }
        if !self.profiles.is_empty() {
            let suffix = match code {
                Some(4000) => "left",
                Some(_other) => "disconnected",
                None => "lost connection",
            };
            self.broadcast_log(format!("{name} {suffix} the room."));
        }
    }

    fn allow_reconnection(&self, _client: &Client, consented: bool) -> Option<Duration> {
        if consented {
            None
        } else {
            Some(Duration::from_secs(20))
        }
    }

    async fn on_dispose(&mut self) {
        self.profiles.clear();
        tracing::info!(room_id = %self.context().room_id(), "funkin lobby disposed");
    }

    async fn on_timer(&mut self, id: u64) {
        if let Some(session) = self.pending_check_chart.remove(&id) {
            self.context()
                .send_to_session(session, "checkChart", None, true);
            return;
        }
        if id != 1 {
            return;
        }
        self.last_ping = Instant::now();
        let sessions: Vec<String> = self.profiles.keys().cloned().collect();
        for session in sessions {
            if let Some(profile) = self.profiles.get_mut(&session) {
                profile.last_ping_sent = self.last_ping;
            }
        }
        self.context().broadcast_empty("ping");
    }

    #[allow(clippy::collapsible_if)]
    fn on_message_sync(
        &mut self,
        client: &Client,
        message_type: &MessageType,
        data: &Value,
    ) -> bool {
        let MessageType::String(command) = message_type else {
            return true;
        };
        let session = client.session_id.clone();

        match command.as_str() {
            "togglePrivate" => {
                self.state.is_private = !self.state.is_private;
                self.context().set_private(self.state.is_private);
                self.broadcast_log(format!(
                    "Room is now {}.",
                    if self.state.is_private {
                        "private"
                    } else {
                        "public"
                    }
                ));
            }
            "toggleNetworkOnly" => {
                self.state.network_only = !self.state.network_only;
                self.broadcast_log(format!(
                    "Network-only is now {}.",
                    if self.state.network_only { "on" } else { "off" }
                ));
            }
            "startGame" => {
                let Some(player) = self.state.players.get_mut(&session) else {
                    return true;
                };
                if player.person.has_song {
                    player.is_ready = !player.is_ready;
                }
                if self.all_players_ready() {
                    self.start_song();
                }
            }
            "addScore" => {
                if let Some(score) = data.as_f64() {
                    if self.state.is_started {
                        if let Some(player) = self.state.players.get_mut(&session) {
                            player.score += score;
                        }
                    }
                }
            }
            "addMiss" => {
                if self.state.is_started {
                    if let Some(player) = self.state.players.get_mut(&session) {
                        player.misses += 1.0;
                    }
                }
            }
            "addHitJudge" => {
                let Some(judge) = data.as_str() else {
                    return true;
                };
                if !self.state.is_started {
                    return true;
                }
                if let Some(player) = self.state.players.get_mut(&session) {
                    match judge {
                        "sick" => player.sicks += 1.0,
                        "good" => player.goods += 1.0,
                        "bad" => player.bads += 1.0,
                        "shit" => player.shits += 1.0,
                        _ => {}
                    }
                }
            }
            "setSong" => {
                if !self.is_host(client) && !self.state.all_players_choose {
                    self.send_alert(client, "You don't have permission to change the song.");
                    return true;
                }
                let Some(values) = data.as_array() else {
                    return true;
                };
                if values.len() < 7 {
                    return true;
                }
                self.state.folder = value_string(&values[0]);
                self.state.song = value_string(&values[1]);
                self.state.diff = values[2].as_f64().unwrap_or(1.0);
                self.chart_hash = value_string(&values[3]);
                self.state.mod_dir = value_string(&values[4]);
                self.state.mod_url = value_string(&values[5]);
                self.state.diff_list = agoraeus::schema::ArraySchema::new();
                if let Value::Array(diffs) = &values[6] {
                    for diff in diffs {
                        self.state.diff_list.push(value_string(diff));
                    }
                }
                let sessions: Vec<String> = self
                    .state
                    .players
                    .iter()
                    .map(|(session, _)| session.to_string())
                    .collect();
                for player_session in sessions {
                    if let Some(player) = self.state.players.get_mut(&player_session) {
                        player.is_ready = false;
                        player.person.has_song = player_session == session;
                    }
                }
                let name = self.player_name(&session);
                self.broadcast_log(format!("{name} picked song \"{}\".", self.state.song));
                self.context()
                    .broadcast_after_patch("checkChart", Value::Str(String::new()));
            }
            "setStage" => {
                if !self.is_host(client) && !self.state.all_players_choose {
                    self.send_alert(client, "You don't have permission to change the stage.");
                    return true;
                }
                let Some(values) = data.as_array() else {
                    return true;
                };
                if values.len() < 3 {
                    return true;
                }
                self.state.stage_name = value_string(&values[0]);
                self.state.stage_mod = value_string(&values[1]);
                self.state.stage_url = value_string(&values[2]);
                let sessions: Vec<String> = self
                    .state
                    .players
                    .iter()
                    .map(|(session, _)| session.to_string())
                    .collect();
                for player_session in sessions {
                    if let Some(player) = self.state.players.get_mut(&player_session) {
                        player.is_ready = false;
                    }
                }
                let name = self.player_name(&session);
                self.broadcast_log(format!(
                    "{name} picked stage \"{}\".",
                    self.state.stage_name
                ));
                self.context()
                    .broadcast_after_patch("checkStage", Value::Str(String::new()));
            }
            "verifyChart" => {
                if let Some(hash) = data.as_str() {
                    if let Some(player) = self.state.players.get_mut(&session) {
                        player.person.has_song = self.chart_hash == hash;
                    }
                }
            }
            "strumPlay" | "charPlay" => {
                if !self.state.players.get(&session).is_some() {
                    return true;
                }
                self.context().broadcast_except(
                    session.clone(),
                    command.clone(),
                    Value::Array(vec![Value::Str(session.clone()), data.clone()]),
                );
            }
            "noteHit" | "noteMiss" => {
                if !self.state.players.get(&session).is_some() {
                    return true;
                }
                let bf_side = self
                    .state
                    .players
                    .get(&session)
                    .map(|player| player.bf_side)
                    .unwrap_or(false);
                self.context().broadcast_except(
                    session.clone(),
                    command.clone(),
                    Value::Array(vec![Value::Str(session.clone()), data.clone()]),
                );
                let delta = if command == "noteHit" { 0.023 } else { 0.0475 };
                if bf_side {
                    self.state.health += delta;
                } else {
                    self.state.health -= delta;
                }
                self.state.health = self.state.health.clamp(0.0, 2.0);
            }
            "noteHold" => {
                if let Some(hold) = data.as_bool() {
                    if let Some(player) = self.state.players.get_mut(&session) {
                        player.note_hold = hold;
                    }
                }
            }
            "playerReady" => {
                let Some(player) = self.state.players.get_mut(&session) else {
                    return true;
                };
                if player.person.has_loaded {
                    return true;
                }
                player.person.has_loaded = true;
                let name = player.person.name.clone();
                self.broadcast_log(format!("{name} is ready!"));
                if self.all_players_loaded() {
                    self.context()
                        .broadcast_after_patch("startSong", Value::Str(String::new()));
                }
            }
            "playerEnded" => {
                if let Some(player) = self.state.players.get_mut(&session) {
                    player.has_ended = true;
                }
                if self.all_players_ended() {
                    self.end_song();
                }
            }
            "setGameplaySetting" => {
                let Some(values) = data.as_array() else {
                    return true;
                };
                if values.len() < 2 {
                    return true;
                }
                let key = value_string(&values[0]);
                let value = value_to_string(&values[1]);
                if let Some(player) = self.state.players.get_mut(&session) {
                    player.gameplay_settings.set(key.clone(), value.clone());
                }
                if self.is_host(client) {
                    self.state.gameplay_settings.set(key, value);
                }
            }
            "setSkin" => {
                if self.state.disable_skins {
                    return true;
                }
                if let Some(values) = data.as_array() {
                    let skin = values.first().and_then(Value::as_array).map(|values| {
                        values
                            .iter()
                            .filter_map(Value::as_str)
                            .map(str::to_string)
                            .collect()
                    });
                    let skin_url = values.get(1).and_then(Value::as_str).map(str::to_string);
                    self.set_skin(&session, skin, skin_url);
                }
            }
            "updateArrColors" => {
                if let Some(layers) = data.as_array() {
                    self.update_arrow_colors(&session, layers);
                }
            }
            "updateNoteSkinData" => {
                let Some(values) = data.as_array() else {
                    return true;
                };
                if values.len() < 3 {
                    return true;
                }
                if let Some(player) = self.state.players.get_mut(&session) {
                    player.note_skin = values[0].as_str().map(str::to_string);
                    player.note_skin_mod = values[1].as_str().map(str::to_string);
                    player.note_skin_url = values[2].as_str().map(str::to_string);
                }
            }
            "status" => {
                let Some(status) = data.as_str() else {
                    return true;
                };
                if status.chars().count() >= 30 {
                    return true;
                }
                if let Some(player) = self.state.players.get_mut(&session) {
                    player.person.status = status.to_string();
                } else if let Some(spectator) = self.state.spectators.get_mut(&session) {
                    spectator.status = status.to_string();
                }
            }
            "botplay" => {
                if let Some(player) = self.state.players.get_mut(&session) {
                    player.botplay = true;
                }
            }
            "updateSongFP" => {
                if let Some(points) = data.as_f64() {
                    if let Some(player) = self.state.players.get_mut(&session) {
                        player.song_points = points;
                    }
                }
            }
            "updateMaxCombo" => {
                if let Some(combo) = data.as_f64() {
                    if let Some(player) = self.state.players.get_mut(&session) {
                        player.max_combo = combo;
                    }
                }
            }
            "updateFP" => {
                if let Some(points) = data.as_f64() {
                    if let Some(player) = self.state.players.get_mut(&session) {
                        player.points = points;
                    }
                    if self.is_host(client) {
                        self.update_metadata();
                    }
                }
            }
            "swapSides" => {
                if let Some(player) = self.state.players.get_mut(&session) {
                    player.bf_side = !player.bf_side;
                    player.is_ready = false;
                }
                self.update_sides();
            }
            "anarchyMode" => {
                if self.is_host(client) {
                    self.state.anarchy_mode = !self.state.anarchy_mode;
                } else {
                    self.send_alert(client, "Only the host can change this.");
                }
            }
            "togglePlayersCanChoose" => {
                if self.is_host(client) {
                    self.state.all_players_choose = !self.state.all_players_choose;
                } else {
                    self.send_alert(client, "Only the host can change this.");
                }
            }
            "teamMode" => {
                if self.is_host(client) {
                    self.state.team_mode = !self.state.team_mode;
                } else {
                    self.send_alert(client, "Only the host can change this.");
                }
            }
            "royalMode" => {
                if self.is_host(client) {
                    self.state.royal_mode = !self.state.royal_mode;
                } else {
                    self.send_alert(client, "Only the host can change this.");
                }
            }
            "royalModeDadSide" => {
                if self.is_host(client) {
                    self.state.royal_mode_dad_side = !self.state.royal_mode_dad_side;
                } else {
                    self.send_alert(client, "Only the host can change this.");
                }
            }
            "toggleGF" => {
                if self.is_host(client) {
                    self.state.hide_gf = !self.state.hide_gf;
                } else {
                    self.send_alert(client, "Only the host can change this.");
                }
            }
            "toggleSkins" => {
                if !self.is_host(client) {
                    self.send_alert(client, "Only the host can change this.");
                    return true;
                }
                self.state.disable_skins = !self.state.disable_skins;
                if self.state.disable_skins {
                    let sessions: Vec<String> = self
                        .state
                        .players
                        .iter()
                        .map(|(session, _)| session.to_string())
                        .collect();
                    for session in sessions {
                        self.set_skin(&session, None, None);
                    }
                } else {
                    self.context()
                        .broadcast_after_patch("requestSkin", Value::Nil);
                }
            }
            "nextWinCondition" => {
                if self.is_host(client) {
                    self.state.win_condition = (self.state.win_condition + 1.0) % 5.0;
                } else {
                    self.send_alert(client, "Only the host can change this.");
                }
            }
            "pong" => {
                if let Some(profile) = self.profiles.get_mut(&session) {
                    profile.ping_ms = profile.last_ping_sent.elapsed().as_secs_f64() * 1000.0;
                    let ping = profile.ping_ms;
                    if let Some(player) = self.state.players.get_mut(&session) {
                        player.person.ping = ping.trunc();
                    }
                }
            }
            "requestEndSong" => {
                if self.is_host(client) && self.state.is_started {
                    self.end_song();
                }
            }
            "chat" => {
                let Some(text) = data.as_str() else {
                    return true;
                };
                if text.chars().count() >= 300 {
                    return true;
                }
                let name = self.player_name(&session);
                let hue = self
                    .profiles
                    .get(&session)
                    .map(|profile| profile.hue)
                    .unwrap_or(250.0);
                self.context().broadcast_after_patch(
                    "log",
                    log_value_with_hue(format!("{name}: {text}"), hue),
                );
            }
            "resize_lobby" => {
                if !self.is_host(client) {
                    self.send_alert(client, "Only the host can resize the lobby.");
                    return true;
                }
                let Some(size) = data.as_i64() else {
                    return true;
                };
                self.max_clients = (size.clamp(1, MAX_CLIENTS as i64)) as usize;
                self.context().set_max_clients(self.max_clients);
                self.update_metadata();
                self.broadcast_log(format!(
                    "The lobby size has been changed to {}.",
                    self.max_clients
                ));
            }
            "custom" => {
                self.context().broadcast_except(
                    session.clone(),
                    "custom",
                    Value::Array(vec![Value::Str(session), data.clone()]),
                );
            }
            "customTo" => {
                let Some(values) = data.as_array() else {
                    return true;
                };
                if values.len() < 2 {
                    return true;
                }
                let Some(target) = values[0].as_str() else {
                    return true;
                };
                self.context()
                    .send_to_session(target, "custom", Some(values[1].clone()), false);
            }
            "command" => {
                let Some(values) = data.as_array() else {
                    return true;
                };
                let Some(name) = values.first().and_then(Value::as_str) else {
                    return true;
                };
                match name {
                    "roll" => {
                        let value = (Instant::now().elapsed().as_nanos() % 6) + 1;
                        self.broadcast_log(format!("> roll: {value}"));
                    }
                    "end" | "skip" => {
                        if self.is_host(client) {
                            self.end_song();
                        }
                    }
                    "reset" => {
                        if self.is_host(client) {
                            self.restart_lobby();
                        }
                    }
                    _ => self.send_alert(client, "Unknown command."),
                }
            }
            _ => return false,
        }
        true
    }

    fn max_clients(&self) -> usize {
        self.max_clients
    }

    fn patch_rate_ms(&self) -> u64 {
        50
    }
}

fn value_string(value: &Value) -> String {
    value.as_str().unwrap_or("").to_string()
}

fn value_to_string(value: &Value) -> String {
    match value {
        Value::Nil => String::new(),
        Value::Bool(value) => value.to_string(),
        Value::Int(value) => value.to_string(),
        Value::UInt(value) => value.to_string(),
        Value::Float(value) => value.to_string(),
        Value::Str(value) => value.clone(),
        Value::Bin(_) => "<bytes>".to_string(),
        Value::Array(_) | Value::Map(_) => "<json>".to_string(),
    }
}

fn flatten_colors(value: &Value) -> Vec<f64> {
    match value {
        Value::Array(values) => {
            let mut output = Vec::new();
            for value in values {
                output.extend(flatten_colors(value));
            }
            output
        }
        other => other.as_f64().into_iter().collect(),
    }
}

fn log_value(text: impl Into<String>) -> Value {
    log_value_with_hue(text.into(), 250.0)
}

fn log_value_with_hue(text: String, hue: f64) -> Value {
    Value::Map(vec![
        (Value::Str("content".to_string()), Value::Str(text)),
        (Value::Str("hue".to_string()), Value::Float(hue)),
        (
            Value::Str("color".to_string()),
            Value::Str("#ffffff".to_string()),
        ),
    ])
}
