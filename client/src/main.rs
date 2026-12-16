#![cfg_attr(all(not(debug_assertions), target_os = "windows"), windows_subsystem = "windows")]

use chat_common::{fmt_time, ChatMessage, ClientMsg, RoomInfo, ServerMsg};
use eframe::egui;
use std::collections::HashSet;
use std::sync::mpsc::{channel, Receiver, Sender};
use std::time::{Duration, Instant};

enum NetEvent {
    Connected,
    Msg(ServerMsg),
    Error(String),
    Disconnected,
}

struct App {
    // connect form
    server: String,
    username: String,
    room_input: String,
    password_input: String,
    // connection
    connected: bool,
    connecting: bool,
    status: String,
    out_tx: Option<Sender<ClientMsg>>,
    in_rx: Option<Receiver<NetEvent>>,
    // chat state
    my_name: String,
    current_room: String,
    rooms: Vec<RoomInfo>,
    users: Vec<String>,
    messages: Vec<ChatMessage>,
    system_lines: Vec<String>,
    typing_users: HashSet<String>,
    composer: String,
    last_typing_sent: Option<Instant>,
    new_room: String,
    new_room_password: String,
}

impl Default for App {
    fn default() -> Self {
        App {
            server: "ws://127.0.0.1:9001".into(),
            username: String::new(),
            room_input: "general".into(),
            password_input: String::new(),
            connected: false,
            connecting: false,
            status: String::new(),
            out_tx: None,
            in_rx: None,
            my_name: String::new(),
            current_room: String::new(),
            rooms: Vec::new(),
            users: Vec::new(),
            messages: Vec::new(),
            system_lines: Vec::new(),
            typing_users: HashSet::new(),
            composer: String::new(),
            last_typing_sent: None,
            new_room: String::new(),
            new_room_password: String::new(),
        }
    }
}

fn spawn_net(
    server: String,
    username: String,
    room: String,
    password: Option<String>,
    ctx: egui::Context,
) -> (Sender<ClientMsg>, Receiver<NetEvent>) {
    let (out_tx, out_rx) = channel::<ClientMsg>();
    let (in_tx, in_rx) = channel::<NetEvent>();
    std::thread::spawn(move || {
        let url = if server.starts_with("ws://") || server.starts_with("wss://") {
            server.clone()
        } else {
            format!("ws://{server}")
        };
        // plain ws:// only (documented): open TCP ourselves so we can set
        // a short read timeout and also flush outgoing messages.
        let host_port = url
            .trim_start_matches("ws://")
            .trim_start_matches("wss://")
            .split('/')
            .next()
            .unwrap_or("127.0.0.1:9001")
            .to_string();
        let tcp = match std::net::TcpStream::connect(&host_port) {
            Ok(t) => t,
            Err(e) => {
                let _ = in_tx.send(NetEvent::Error(format!("فشل الاتصال: {e}")));
                ctx.request_repaint();
                return;
            }
        };
        let _ = tcp.set_read_timeout(Some(Duration::from_millis(50)));
        let _ = tcp.set_nodelay(true);
        let mut socket = match tungstenite::client(&url, tcp) {
            Ok((s, _)) => s,
            Err(e) => {
                let _ = in_tx.send(NetEvent::Error(format!("فشل الاتصال: {e}")));
                ctx.request_repaint();
                return;
            }
        };
        let _ = in_tx.send(NetEvent::Connected);
        let join = ClientMsg::Join {
            username,
            room,
            password,
        };
        if socket
            .send(tungstenite::Message::Text(
                serde_json::to_string(&join).unwrap().into(),
            ))
            .is_err()
        {
            let _ = in_tx.send(NetEvent::Disconnected);
            ctx.request_repaint();
            return;
        }
        loop {
            // outgoing
            loop {
                match out_rx.try_recv() {
                    Ok(m) => {
                        let text = serde_json::to_string(&m).unwrap();
                        if socket
                            .send(tungstenite::Message::Text(text.into()))
                            .is_err()
                        {
                            let _ = in_tx.send(NetEvent::Disconnected);
                            ctx.request_repaint();
                            return;
                        }
                    }
                    Err(std::sync::mpsc::TryRecvError::Empty) => break,
                    Err(std::sync::mpsc::TryRecvError::Disconnected) => return,
                }
            }
            // incoming
            match socket.read() {
                Ok(tungstenite::Message::Text(t)) => {
                    if let Ok(m) = serde_json::from_str::<ServerMsg>(&t) {
                        let _ = in_tx.send(NetEvent::Msg(m));
                        ctx.request_repaint();
                    }
                }
                Ok(tungstenite::Message::Close(_)) => {
                    let _ = in_tx.send(NetEvent::Disconnected);
                    ctx.request_repaint();
                    return;
                }
                Ok(tungstenite::Message::Ping(p)) => {
                    let _ = socket.send(tungstenite::Message::Pong(p));
                }
                Ok(_) => {}
                Err(tungstenite::Error::Io(e))
                    if e.kind() == std::io::ErrorKind::WouldBlock
                        || e.kind() == std::io::ErrorKind::TimedOut => {}
                Err(_) => {
                    let _ = in_tx.send(NetEvent::Disconnected);
                    ctx.request_repaint();
                    return;
                }
            }
        }
    });
    (out_tx, in_rx)
}

impl App {
    fn send(&self, m: ClientMsg) {
        if let Some(tx) = &self.out_tx {
            let _ = tx.send(m);
        }
    }
    fn poll_net(&mut self) {
        let mut events = Vec::new();
        if let Some(rx) = &self.in_rx {
            while let Ok(e) = rx.try_recv() {
                events.push(e);
            }
        }
        for e in events {
            match e {
                NetEvent::Connected => {
                    self.status = "متصل، جارٍ الدخول…".into();
                }
                NetEvent::Error(t) => {
                    self.status = t;
                    self.connecting = false;
                    self.connected = false;
                }
                NetEvent::Disconnected => {
                    self.status = "انقطع الاتصال بالسيرفر".into();
                    self.connecting = false;
                    self.connected = false;
                }
                NetEvent::Msg(m) => match m {
                    ServerMsg::Welcome {
                        username,
                        room,
                        rooms,
                        users,
                        history,
                    } => {
                        self.my_name = username;
                        self.current_room = room;
                        self.rooms = rooms;
                        self.users = users;
                        self.messages = history;
                        self.connected = true;
                        self.connecting = false;
                        self.status.clear();
                    }
                    ServerMsg::Rooms { rooms } => self.rooms = rooms,
                    ServerMsg::Users { room, users } => {
                        if room == self.current_room {
                            self.users = users;
                        }
                    }
                    ServerMsg::Message(cm) => {
                        if cm.room == self.current_room {
                            self.typing_users.remove(&cm.username);
                            self.messages.push(cm);
                        }
                    }
                    ServerMsg::History {
                        room,
                        messages,
                        users,
                    } => {
                        self.current_room = room;
                        self.messages = messages;
                        self.users = users;
                        self.typing_users.clear();
                    }
                    ServerMsg::System { room, text, ts } => {
                        if room == self.current_room {
                            self.system_lines
                                .push(format!("[{}] {}", fmt_time(ts), text));
                            if self.system_lines.len() > 50 {
                                self.system_lines.remove(0);
                            }
                        }
                    }
                    ServerMsg::Typing {
                        room,
                        username,
                        typing,
                    } => {
                        if room == self.current_room && username != self.my_name {
                            if typing {
                                self.typing_users.insert(username);
                            } else {
                                self.typing_users.remove(&username);
                            }
                        }
                    }
                    ServerMsg::Error { text } => {
                        self.status = text;
                        if !self.connected {
                            self.connecting = false;
                        }
                    }
                },
            }
        }
    }
}

impl eframe::App for App {
    fn update(&mut self, ctx: &egui::Context, _frame: &mut eframe::Frame) {
        self.poll_net();

        if !self.connected {
            egui::CentralPanel::default().show(ctx, |ui| {
                ui.vertical_centered(|ui| {
                    ui.add_space(60.0);
                    ui.heading("💬 Rust Chat");
                    ui.label("شات خفيف وسريع — عميل أصلي بـRust وegui");
                    ui.add_space(20.0);
                    egui::Grid::new("connect").num_columns(2).show(ui, |ui| {
                        ui.label("السيرفر:");
                        ui.text_edit_singleline(&mut self.server);
                        ui.end_row();
                        ui.label("اسمك:");
                        ui.text_edit_singleline(&mut self.username);
                        ui.end_row();
                        ui.label("الغرفة:");
                        ui.text_edit_singleline(&mut self.room_input);
                        ui.end_row();
                        ui.label("كلمة مرور الغرفة (اختياري):");
                        ui.add(
                            egui::TextEdit::singleline(&mut self.password_input)
                                .password(true),
                        );
                        ui.end_row();
                    });
                    ui.add_space(12.0);
                    let can = !self.username.trim().is_empty() && !self.connecting;
                    if ui
                        .add_enabled(can, egui::Button::new("اتصال ودخول"))
                        .clicked()
                    {
                        self.connecting = true;
                        self.status = "جارٍ الاتصال…".into();
                        let pw = if self.password_input.is_empty() {
                            None
                        } else {
                            Some(self.password_input.clone())
                        };
                        let (tx, rx) = spawn_net(
                            self.server.trim().to_string(),
                            self.username.trim().to_string(),
                            self.room_input.trim().to_string(),
                            pw,
                            ctx.clone(),
                        );
                        self.out_tx = Some(tx);
                        self.in_rx = Some(rx);
                    }
                    if !self.status.is_empty() {
                        ui.add_space(8.0);
                        ui.colored_label(egui::Color32::from_rgb(240, 180, 80), &self.status);
                    }
                });
            });
            return;
        }

        // sidebar: rooms + users
        egui::SidePanel::left("sidebar")
            .default_width(210.0)
            .show(ctx, |ui| {
                ui.heading("الغرف");
                let rooms = self.rooms.clone();
                for r in &rooms {
                    let label = format!(
                        "#{} ({}){}",
                        r.name,
                        r.users,
                        if r.has_password { " 🔒" } else { "" }
                    );
                    let selected = r.name == self.current_room;
                    if ui.selectable_label(selected, label).clicked() && !selected {
                        let pw = if self.new_room_password.is_empty() {
                            None
                        } else {
                            Some(self.new_room_password.clone())
                        };
                        self.send(ClientMsg::SwitchRoom {
                            room: r.name.clone(),
                            password: pw,
                        });
                    }
                }
                ui.separator();
                ui.label("غرفة جديدة / دخول بكلمة مرور:");
                ui.text_edit_singleline(&mut self.new_room);
                ui.add(
                    egui::TextEdit::singleline(&mut self.new_room_password)
                        .password(true)
                        .hint_text("كلمة المرور (اختياري)"),
                );
                if ui.button("إنشاء / دخول").clicked() && !self.new_room.trim().is_empty() {
                    let pw = if self.new_room_password.is_empty() {
                        None
                    } else {
                        Some(self.new_room_password.clone())
                    };
                    self.send(ClientMsg::SwitchRoom {
                        room: self.new_room.trim().to_string(),
                        password: pw,
                    });
                    self.new_room.clear();
                }
                ui.separator();
                ui.heading(format!("المتصلون ({})", self.users.len()));
                for u in &self.users {
                    ui.label(format!("🟢 {u}"));
                }
                ui.separator();
                ui.label(format!("أنت: {}", self.my_name));
                if ui.button("قطع الاتصال").clicked() {
                    self.out_tx = None;
                    self.in_rx = None;
                    self.connected = false;
                    self.status = "تم قطع الاتصال".into();
                }
            });

        // composer at bottom
        egui::TopBottomPanel::bottom("composer").show(ctx, |ui| {
            if !self.typing_users.is_empty() {
                let names: Vec<_> = self.typing_users.iter().cloned().collect();
                ui.weak(format!("{} يكتب الآن…", names.join("، ")));
            }
            if !self.status.is_empty() {
                ui.colored_label(egui::Color32::from_rgb(240, 180, 80), &self.status);
            }
            ui.horizontal(|ui| {
                let edit = ui.add(
                    egui::TextEdit::singleline(&mut self.composer)
                        .hint_text("اكتب رسالتك…")
                        .desired_width(ui.available_width() - 90.0),
                );
                // typing indicator (throttled)
                if edit.changed() && !self.composer.is_empty() {
                    let due = self
                        .last_typing_sent
                        .map(|t| t.elapsed() > Duration::from_secs(2))
                        .unwrap_or(true);
                    if due {
                        self.send(ClientMsg::Typing { typing: true });
                        self.last_typing_sent = Some(Instant::now());
                    }
                }
                let enter = edit.lost_focus() && ui.input(|i| i.key_pressed(egui::Key::Enter));
                if (ui.button("إرسال").clicked() || enter) && !self.composer.trim().is_empty() {
                    let text = self.composer.trim().to_string();
                    self.send(ClientMsg::Message { text });
                    self.send(ClientMsg::Typing { typing: false });
                    self.composer.clear();
                    edit.request_focus();
                }
            });
        });

        // messages (virtualized rows)
        egui::CentralPanel::default().show(ctx, |ui| {
            ui.heading(format!("#{}", self.current_room));
            ui.separator();
            let row_h = 34.0;
            let total = self.messages.len();
            egui::ScrollArea::vertical()
                .stick_to_bottom(true)
                .auto_shrink([false, false])
                .show_rows(ui, row_h, total, |ui, range| {
                    for i in range {
                        let m = &self.messages[i];
                        ui.horizontal_wrapped(|ui| {
                            ui.weak(fmt_time(m.ts));
                            let color = if m.username == self.my_name {
                                egui::Color32::from_rgb(120, 220, 140)
                            } else {
                                egui::Color32::from_rgb(140, 180, 255)
                            };
                            ui.colored_label(color, format!("{}:", m.username));
                            ui.label(&m.text);
                        });
                    }
                });
            if !self.system_lines.is_empty() {
                ui.separator();
                for line in self.system_lines.iter().rev().take(3) {
                    ui.weak(line);
                }
            }
        });
    }
}

fn load_arabic_font(ctx: &egui::Context) {
    // Best-effort: use a system Arabic font if present so Arabic renders.
    // Full RTL shaping/bidi in egui is limited — documented in README.
    let candidates = [
        "/usr/share/fonts/truetype/noto/NotoSansArabic-Regular.ttf",
        "/usr/share/fonts/truetype/noto/NotoNaskhArabic-Regular.ttf",
        "C:\\Windows\\Fonts\\arial.ttf",
        "/System/Library/Fonts/Supplemental/Arial Unicode.ttf",
    ];
    for path in candidates {
        if let Ok(bytes) = std::fs::read(path) {
            let mut fonts = egui::FontDefinitions::default();
            fonts.font_data.insert(
                "arabic".to_owned(),
                std::sync::Arc::new(egui::FontData::from_owned(bytes)),
            );
            for family in [egui::FontFamily::Proportional, egui::FontFamily::Monospace] {
                fonts
                    .families
                    .entry(family)
                    .or_default()
                    .push("arabic".to_owned());
            }
            ctx.set_fonts(fonts);
            break;
        }
    }
}

fn main() -> eframe::Result<()> {
    let options = eframe::NativeOptions {
        viewport: egui::ViewportBuilder::default()
            .with_inner_size([980.0, 640.0])
            .with_title("Rust Chat"),
        ..Default::default()
    };
    eframe::run_native(
        "Rust Chat",
        options,
        Box::new(|cc| {
            load_arabic_font(&cc.egui_ctx);
            cc.egui_ctx.set_visuals(egui::Visuals::dark());
            Ok(Box::new(App::default()))
        }),
    )
}
