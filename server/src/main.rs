use chat_common::{now_ts, ChatMessage, ClientMsg, RoomInfo, ServerMsg};
use futures_util::{SinkExt, StreamExt};
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, Mutex};
use tokio_tungstenite::tungstenite::Message;

const MAX_HISTORY: usize = 200;
const RATE_LIMIT: usize = 20; // messages
const RATE_WINDOW_SECS: u64 = 10;

#[derive(Default, serde::Serialize, serde::Deserialize)]
struct Persisted {
    rooms: HashMap<String, PersistedRoom>,
}
#[derive(Default, serde::Serialize, serde::Deserialize)]
struct PersistedRoom {
    password: Option<String>,
    history: Vec<ChatMessage>,
}

struct Room {
    password: Option<String>,
    history: VecDeque<ChatMessage>,
    members: HashSet<u64>,
}

struct Client {
    username: String,
    room: String,
    tx: mpsc::UnboundedSender<String>,
}

struct State {
    rooms: HashMap<String, Room>,
    clients: HashMap<u64, Client>,
    next_id: u64,
    data_path: String,
}

impl State {
    fn room_infos(&self) -> Vec<RoomInfo> {
        let mut v: Vec<_> = self
            .rooms
            .iter()
            .map(|(name, r)| RoomInfo {
                name: name.clone(),
                users: r.members.len(),
                has_password: r.password.is_some(),
            })
            .collect();
        v.sort_by(|a, b| a.name.cmp(&b.name));
        v
    }
    fn users_in(&self, room: &str) -> Vec<String> {
        let mut v: Vec<_> = self
            .clients
            .values()
            .filter(|c| c.room == room)
            .map(|c| c.username.clone())
            .collect();
        v.sort();
        v.dedup();
        v
    }
    fn send_to(&self, id: u64, msg: &ServerMsg) {
        if let Some(c) = self.clients.get(&id) {
            let _ = c.tx.send(serde_json::to_string(msg).unwrap());
        }
    }
    fn broadcast_room(&self, room: &str, msg: &ServerMsg, except: Option<u64>) {
        let text = serde_json::to_string(msg).unwrap();
        for (id, c) in &self.clients {
            if c.room == room && Some(*id) != except {
                let _ = c.tx.send(text.clone());
            }
        }
    }
    fn broadcast_all(&self, msg: &ServerMsg) {
        let text = serde_json::to_string(msg).unwrap();
        for c in self.clients.values() {
            let _ = c.tx.send(text.clone());
        }
    }
    fn persist(&self) {
        let p = Persisted {
            rooms: self
                .rooms
                .iter()
                .map(|(n, r)| {
                    (
                        n.clone(),
                        PersistedRoom {
                            password: r.password.clone(),
                            history: r.history.iter().cloned().collect(),
                        },
                    )
                })
                .collect(),
        };
        if let Ok(json) = serde_json::to_string(&p) {
            let tmp = format!("{}.tmp", self.data_path);
            if std::fs::write(&tmp, json).is_ok() {
                let _ = std::fs::rename(&tmp, &self.data_path);
            }
        }
    }
    fn load(data_path: &str) -> State {
        let mut rooms = HashMap::new();
        if let Ok(text) = std::fs::read_to_string(data_path) {
            if let Ok(p) = serde_json::from_str::<Persisted>(&text) {
                for (name, pr) in p.rooms {
                    rooms.insert(
                        name,
                        Room {
                            password: pr.password,
                            history: pr.history.into(),
                            members: HashSet::new(),
                        },
                    );
                }
            }
        }
        rooms.entry("general".to_string()).or_insert(Room {
            password: None,
            history: VecDeque::new(),
            members: HashSet::new(),
        });
        State {
            rooms,
            clients: HashMap::new(),
            next_id: 1,
            data_path: data_path.to_string(),
        }
    }
}

fn clean(s: &str, max: usize) -> String {
    s.trim().chars().take(max).collect()
}

async fn handle_conn(stream: TcpStream, state: Arc<Mutex<State>>) {
    let ws = match tokio_tungstenite::accept_async(stream).await {
        Ok(w) => w,
        Err(_) => return,
    };
    let (mut sink, mut source) = ws.split();
    let (tx, mut rx) = mpsc::unbounded_channel::<String>();
    let writer = tokio::spawn(async move {
        while let Some(text) = rx.recv().await {
            if sink.send(Message::Text(text.into())).await.is_err() {
                break;
            }
        }
    });

    let id = {
        let mut st = state.lock().await;
        let id = st.next_id;
        st.next_id += 1;
        id
    };
    let mut joined = false;
    let mut msg_times: VecDeque<u64> = VecDeque::new();

    while let Some(Ok(msg)) = source.next().await {
        let text = match msg {
            Message::Text(t) => t.to_string(),
            Message::Close(_) => break,
            _ => continue,
        };
        let parsed: Result<ClientMsg, _> = serde_json::from_str(&text);
        let cmsg = match parsed {
            Ok(m) => m,
            Err(_) => continue,
        };
        let mut st = state.lock().await;
        match cmsg {
            ClientMsg::Join {
                username,
                room,
                password,
            } => {
                let username = clean(&username, 32);
                let room = clean(&room, 48);
                if username.is_empty() || room.is_empty() {
                    let _ = tx.send(
                        serde_json::to_string(&ServerMsg::Error {
                            text: "الاسم واسم الغرفة مطلوبين".into(),
                        })
                        .unwrap(),
                    );
                    continue;
                }
                let entry = st.rooms.entry(room.clone()).or_insert(Room {
                    password: password.clone().filter(|p| !p.is_empty()),
                    history: VecDeque::new(),
                    members: HashSet::new(),
                });
                if let Some(pw) = &entry.password {
                    if password.as_deref() != Some(pw.as_str()) {
                        let _ = tx.send(
                            serde_json::to_string(&ServerMsg::Error {
                                text: "كلمة مرور الغرفة غلط".into(),
                            })
                            .unwrap(),
                        );
                        continue;
                    }
                }
                entry.members.insert(id);
                st.clients.insert(
                    id,
                    Client {
                        username: username.clone(),
                        room: room.clone(),
                        tx: tx.clone(),
                    },
                );
                joined = true;
                let welcome = ServerMsg::Welcome {
                    username: username.clone(),
                    room: room.clone(),
                    rooms: st.room_infos(),
                    users: st.users_in(&room),
                    history: st.rooms[&room].history.iter().cloned().collect(),
                };
                st.send_to(id, &welcome);
                st.broadcast_room(
                    &room,
                    &ServerMsg::System {
                        room: room.clone(),
                        text: format!("{username} انضم إلى الغرفة"),
                        ts: now_ts(),
                    },
                    Some(id),
                );
                let users = ServerMsg::Users {
                    room: room.clone(),
                    users: st.users_in(&room),
                };
                st.broadcast_room(&room, &users, None);
                let rooms = ServerMsg::Rooms {
                    rooms: st.room_infos(),
                };
                st.broadcast_all(&rooms);
                st.persist();
                println!("[join] {username} -> #{room}");
            }
            ClientMsg::SwitchRoom { room, password } => {
                if !joined {
                    continue;
                }
                let room = clean(&room, 48);
                if room.is_empty() {
                    continue;
                }
                let entry = st.rooms.entry(room.clone()).or_insert(Room {
                    password: password.clone().filter(|p| !p.is_empty()),
                    history: VecDeque::new(),
                    members: HashSet::new(),
                });
                if let Some(pw) = &entry.password {
                    if password.as_deref() != Some(pw.as_str()) {
                        st.send_to(
                            id,
                            &ServerMsg::Error {
                                text: "كلمة مرور الغرفة غلط".into(),
                            },
                        );
                        continue;
                    }
                }
                let (username, old_room) = {
                    let c = &st.clients[&id];
                    (c.username.clone(), c.room.clone())
                };
                if let Some(r) = st.rooms.get_mut(&old_room) {
                    r.members.remove(&id);
                }
                st.broadcast_room(
                    &old_room,
                    &ServerMsg::System {
                        room: old_room.clone(),
                        text: format!("{username} غادر الغرفة"),
                        ts: now_ts(),
                    },
                    Some(id),
                );
                if let Some(r) = st.rooms.get_mut(&room) {
                    r.members.insert(id);
                }
                if let Some(c) = st.clients.get_mut(&id) {
                    c.room = room.clone();
                }
                let hist = ServerMsg::History {
                    room: room.clone(),
                    messages: st.rooms[&room].history.iter().cloned().collect(),
                    users: st.users_in(&room),
                };
                st.send_to(id, &hist);
                st.broadcast_room(
                    &room,
                    &ServerMsg::System {
                        room: room.clone(),
                        text: format!("{username} انضم إلى الغرفة"),
                        ts: now_ts(),
                    },
                    Some(id),
                );
                for rname in [old_room, room] {
                    let users = ServerMsg::Users {
                        room: rname.clone(),
                        users: st.users_in(&rname),
                    };
                    st.broadcast_room(&rname, &users, None);
                }
                let rooms = ServerMsg::Rooms {
                    rooms: st.room_infos(),
                };
                st.broadcast_all(&rooms);
                st.persist();
            }
            ClientMsg::ListRooms => {
                let rooms = ServerMsg::Rooms {
                    rooms: st.room_infos(),
                };
                if joined {
                    st.send_to(id, &rooms);
                } else {
                    let _ = tx.send(serde_json::to_string(&rooms).unwrap());
                }
            }
            ClientMsg::Message { text } => {
                if !joined {
                    continue;
                }
                let text = clean(&text, 2000);
                if text.is_empty() {
                    continue;
                }
                let now = now_ts();
                while msg_times
                    .front()
                    .map(|t| now.saturating_sub(*t) >= RATE_WINDOW_SECS)
                    .unwrap_or(false)
                {
                    msg_times.pop_front();
                }
                if msg_times.len() >= RATE_LIMIT {
                    st.send_to(
                        id,
                        &ServerMsg::Error {
                            text: "بتبعت بسرعة زيادة، استنى شوية".into(),
                        },
                    );
                    continue;
                }
                msg_times.push_back(now);
                let (username, room) = {
                    let c = &st.clients[&id];
                    (c.username.clone(), c.room.clone())
                };
                let cm = ChatMessage {
                    room: room.clone(),
                    username,
                    text,
                    ts: now,
                };
                if let Some(r) = st.rooms.get_mut(&room) {
                    r.history.push_back(cm.clone());
                    while r.history.len() > MAX_HISTORY {
                        r.history.pop_front();
                    }
                }
                st.broadcast_room(&room, &ServerMsg::Message(cm), None);
                st.persist();
            }
            ClientMsg::Typing { typing } => {
                if !joined {
                    continue;
                }
                let (username, room) = {
                    let c = &st.clients[&id];
                    (c.username.clone(), c.room.clone())
                };
                st.broadcast_room(
                    &room.clone(),
                    &ServerMsg::Typing {
                        room,
                        username,
                        typing,
                    },
                    Some(id),
                );
            }
        }
    }

    // disconnect cleanup
    {
        let mut st = state.lock().await;
        if let Some(c) = st.clients.remove(&id) {
            if let Some(r) = st.rooms.get_mut(&c.room) {
                r.members.remove(&id);
            }
            st.broadcast_room(
                &c.room,
                &ServerMsg::System {
                    room: c.room.clone(),
                    text: format!("{} غادر الغرفة", c.username),
                    ts: now_ts(),
                },
                None,
            );
            let users = ServerMsg::Users {
                room: c.room.clone(),
                users: st.users_in(&c.room),
            };
            st.broadcast_room(&c.room, &users, None);
            let rooms = ServerMsg::Rooms {
                rooms: st.room_infos(),
            };
            st.broadcast_all(&rooms);
            println!("[leave] {} <- #{}", c.username, c.room);
        }
    }
    writer.abort();
}

#[tokio::main]
async fn main() {
    let args: Vec<String> = std::env::args().collect();
    let port: u16 = args
        .iter()
        .position(|a| a == "--port")
        .and_then(|i| args.get(i + 1))
        .and_then(|s| s.parse().ok())
        .unwrap_or(9001);
    let data_path = args
        .iter()
        .position(|a| a == "--data")
        .and_then(|i| args.get(i + 1).cloned())
        .unwrap_or_else(|| "chat-history.json".to_string());
    let addr = format!("0.0.0.0:{port}");
    let listener = TcpListener::bind(&addr).await.expect("bind failed");
    println!("Rust Chat server listening on ws://{addr}  (history: {data_path})");
    let state = Arc::new(Mutex::new(State::load(&data_path)));
    loop {
        match listener.accept().await {
            Ok((stream, peer)) => {
                println!("[conn] {peer}");
                let st = state.clone();
                tokio::spawn(handle_conn(stream, st));
            }
            Err(e) => eprintln!("accept error: {e}"),
        }
    }
}
