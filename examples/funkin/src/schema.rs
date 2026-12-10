//! Wire-compatible subset of Funkin-Online-Server's room schema.
//!
//! Field names are the names the original Colyseus 0.17 client expects. The
//! example targets the 0.18 wire format, while the schema shape follows the
//! upstream `RoomState`, `Person`, `Player` and `ColorArray` definitions.

use agoraeus::schema::{ArraySchema, MapSchema, Schema};

#[derive(Schema, Clone)]
pub struct Person {
    pub name: String,
    pub ping: f64,
    #[agoraeus(name = "hasSong")]
    pub has_song: bool,
    #[agoraeus(name = "hasLoaded")]
    pub has_loaded: bool,
    pub verified: bool,
    pub status: String,
}

#[derive(Schema, Clone)]
pub struct ColorArray {
    pub value: ArraySchema<f64>,
}

#[derive(Schema, Clone)]
#[agoraeus(extends = Person)]
pub struct Player {
    #[agoraeus(parent)]
    pub person: Person,
    pub ox: f64,
    pub score: f64,
    pub misses: f64,
    pub sicks: f64,
    pub goods: f64,
    pub bads: f64,
    pub shits: f64,
    #[agoraeus(name = "songPoints")]
    pub song_points: f64,
    #[agoraeus(name = "maxCombo")]
    pub max_combo: f64,
    #[agoraeus(name = "bfSide")]
    pub bf_side: bool,
    #[agoraeus(name = "hasEnded")]
    pub has_ended: bool,
    #[agoraeus(name = "isReady")]
    pub is_ready: bool,
    pub skin: ArraySchema<String>,
    #[agoraeus(name = "skinURL")]
    pub skin_url: Option<String>,
    pub points: f64,
    pub botplay: bool,
    #[agoraeus(name = "noteHold")]
    pub note_hold: bool,
    #[agoraeus(name = "noteSkin")]
    pub note_skin: Option<String>,
    #[agoraeus(name = "noteSkinMod")]
    pub note_skin_mod: Option<String>,
    #[agoraeus(name = "noteSkinURL")]
    pub note_skin_url: Option<String>,
    #[agoraeus(name = "gameplaySettings")]
    pub gameplay_settings: MapSchema<String>,
    #[agoraeus(name = "arrowColors")]
    pub arrow_colors: MapSchema<ColorArray>,
    #[agoraeus(name = "arrowColorsPixel")]
    pub arrow_colors_pixel: MapSchema<ColorArray>,
}

#[derive(Schema)]
pub struct RoomState {
    pub song: String,
    pub folder: String,
    pub diff: f64,
    #[agoraeus(name = "diffList")]
    pub diff_list: ArraySchema<String>,
    #[agoraeus(name = "stageName")]
    pub stage_name: String,
    #[agoraeus(name = "stageMod")]
    pub stage_mod: String,
    #[agoraeus(name = "stageURL")]
    pub stage_url: String,
    #[agoraeus(name = "modDir")]
    pub mod_dir: String,
    #[agoraeus(name = "modURL")]
    pub mod_url: String,
    pub host: Option<String>,
    pub spectators: MapSchema<Person>,
    pub players: MapSchema<Player>,
    #[agoraeus(name = "isPrivate")]
    pub is_private: bool,
    #[agoraeus(name = "networkOnly")]
    pub network_only: bool,
    #[agoraeus(name = "isStarted")]
    pub is_started: bool,
    #[agoraeus(name = "anarchyMode")]
    pub anarchy_mode: bool,
    #[agoraeus(name = "allPlayersChoose")]
    pub all_players_choose: bool,
    pub health: f64,
    #[agoraeus(name = "gameplaySettings")]
    pub gameplay_settings: MapSchema<String>,
    #[agoraeus(name = "hideGF")]
    pub hide_gf: bool,
    #[agoraeus(name = "winCondition")]
    pub win_condition: f64,
    #[agoraeus(name = "teamMode")]
    pub team_mode: bool,
    #[agoraeus(name = "disableSkins")]
    pub disable_skins: bool,
    #[agoraeus(name = "royalMode")]
    pub royal_mode: bool,
    #[agoraeus(name = "royalModeDadSide")]
    pub royal_mode_dad_side: bool,
}

impl Person {
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            ping: 0.0,
            has_song: false,
            has_loaded: false,
            verified: false,
            status: String::new(),
        }
    }
}

impl Player {
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            person: Person::new(name),
            ox: 0.0,
            score: 0.0,
            misses: 0.0,
            sicks: 0.0,
            goods: 0.0,
            bads: 0.0,
            shits: 0.0,
            song_points: 0.0,
            max_combo: 0.0,
            bf_side: false,
            has_ended: false,
            is_ready: false,
            skin: ArraySchema::new(),
            skin_url: None,
            points: 0.0,
            botplay: false,
            note_hold: false,
            note_skin: None,
            note_skin_mod: None,
            note_skin_url: None,
            gameplay_settings: MapSchema::new(),
            arrow_colors: MapSchema::new(),
            arrow_colors_pixel: MapSchema::new(),
        }
    }

    pub fn set_arrow_colors(&mut self, mania: &str, colors: impl IntoIterator<Item = f64>) {
        let mut value = ArraySchema::new();
        for color in colors {
            value.push(color);
        }
        self.arrow_colors.set(mania, ColorArray { value });
    }

    pub fn set_arrow_colors_pixel(&mut self, mania: &str, colors: impl IntoIterator<Item = f64>) {
        let mut value = ArraySchema::new();
        for color in colors {
            value.push(color);
        }
        self.arrow_colors_pixel.set(mania, ColorArray { value });
    }
}

impl RoomState {
    pub fn new() -> Self {
        Self {
            song: String::new(),
            folder: String::new(),
            diff: 1.0,
            diff_list: ArraySchema::new(),
            stage_name: String::new(),
            stage_mod: String::new(),
            stage_url: String::new(),
            mod_dir: String::new(),
            mod_url: String::new(),
            host: None,
            spectators: MapSchema::new(),
            players: MapSchema::new(),
            is_private: false,
            network_only: false,
            is_started: false,
            anarchy_mode: false,
            all_players_choose: false,
            health: 0.0,
            gameplay_settings: MapSchema::new(),
            hide_gf: false,
            win_condition: 0.0,
            team_mode: false,
            disable_skins: false,
            royal_mode: false,
            royal_mode_dad_side: false,
        }
    }

    pub fn reset_gameplay(&mut self) {
        self.is_started = false;
        self.health = 1.0;
        self.song.clear();
        self.folder.clear();
        self.diff = 1.0;
        self.stage_name.clear();
        self.stage_mod.clear();
        self.stage_url.clear();
        self.mod_dir.clear();
        self.mod_url.clear();
        self.diff_list = ArraySchema::new();
        let sessions: Vec<String> = self
            .players
            .iter()
            .map(|(session, _)| session.to_string())
            .collect();
        for session in sessions {
            if let Some(player) = self.players.get_mut(&session) {
                player.person.has_song = false;
                player.person.has_loaded = false;
                player.has_ended = false;
                player.is_ready = false;
                player.score = 0.0;
                player.misses = 0.0;
                player.sicks = 0.0;
                player.goods = 0.0;
                player.bads = 0.0;
                player.shits = 0.0;
                player.song_points = 0.0;
                player.max_combo = 0.0;
                player.points = 0.0;
            }
        }
    }
}

impl Default for RoomState {
    fn default() -> Self {
        Self::new()
    }
}
