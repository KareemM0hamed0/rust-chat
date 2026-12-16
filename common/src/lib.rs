use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ClientMsg {
    Join {
        username: String,
        room: String,
        #[serde(default)]
        password: Option<String>,
    },
    SwitchRoom {
        room: String,
        #[serde(default)]
        password: Option<String>,
    },
    ListRooms,
    Message {
        text: String,
    },
    Typing {
        typing: bool,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChatMessage {
    pub room: String,
    pub username: String,
    pub text: String,
    pub ts: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RoomInfo {
    pub name: String,
    pub users: usize,
    pub has_password: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ServerMsg {
    Welcome {
        username: String,
        room: String,
        rooms: Vec<RoomInfo>,
        users: Vec<String>,
        history: Vec<ChatMessage>,
    },
    Rooms {
        rooms: Vec<RoomInfo>,
    },
    Users {
        room: String,
        users: Vec<String>,
    },
    Message(ChatMessage),
    History {
        room: String,
        messages: Vec<ChatMessage>,
        users: Vec<String>,
    },
    System {
        room: String,
        text: String,
        ts: u64,
    },
    Typing {
        room: String,
        username: String,
        typing: bool,
    },
    Error {
        text: String,
    },
}

pub fn now_ts() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

/// Format a unix timestamp as HH:MM in UTC (client shows it as-is;
/// good enough for a lightweight app, documented in README).
pub fn fmt_time(ts: u64) -> String {
    let s = ts % 86_400;
    format!("{:02}:{:02}", s / 3600, (s % 3600) / 60)
}
