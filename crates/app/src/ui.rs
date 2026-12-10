use std::{
    collections::{BTreeSet, VecDeque},
    path::PathBuf,
    sync::{Arc, mpsc},
    time::{Duration, Instant},
};

use eframe::egui::{self, Color32, CornerRadius, Margin, RichText, Stroke, Vec2};
use p2ps_proto::{Invite, MAX_RECEIVERS, Ticket};

use crate::{Capacity, Event, Progress, transfer::clear_staging};

const SPEED_WINDOW: Duration = Duration::from_secs(2);

#[derive(Clone, Copy, PartialEq)]
enum Role {
    Send,
    Receive,
}

#[derive(Default)]
struct Peer {
    name: String,
    connecting: bool,
    progress: Option<Progress>,
    samples: VecDeque<(Instant, u64)>,
    done: bool,
    failed: Option<String>,
}

impl Peer {
    fn finished(&self) -> bool {
        self.done || self.failed.is_some()
    }

    fn speed(&self) -> Option<f64> {
        let (t0, d0) = self.samples.front()?;
        let (t1, d1) = self.samples.back()?;
        let dt = (*t1 - *t0).as_secs_f64();
        (dt > 0.2).then(|| (d1 - d0) as f64 / dt)
    }
}

struct Job {
    role: Role,
    rx: mpsc::Receiver<Event>,
    task: tokio::task::JoinHandle<()>,
    finish: Arc<tokio::sync::Notify>,
    receivers: u8,
    preparing: Option<(u64, u64)>,
    code: Option<String>,
    waiting: bool,
    peers: Vec<Peer>,
    done: Option<Vec<PathBuf>>,
    failed: Option<String>,
}

impl Job {
    fn new(
        role: Role,
        receivers: u8,
        rx: mpsc::Receiver<Event>,
        task: tokio::task::JoinHandle<()>,
        finish: Arc<tokio::sync::Notify>,
    ) -> Self {
        Self {
            role,
            rx,
            task,
            finish,
            receivers,
            preparing: None,
            code: None,
            waiting: false,
            peers: Vec::new(),
            done: None,
            failed: None,
        }
    }

    fn finished(&self) -> bool {
        self.done.is_some() || self.failed.is_some()
    }

    fn peer(&mut self, i: usize) -> &mut Peer {
        if self.peers.len() <= i {
            self.peers.resize_with(i + 1, Peer::default);
        }
        &mut self.peers[i]
    }

    fn apply(&mut self, e: Event, source: &mut Option<String>) {
        match e {
            Event::Preparing { done, total } => self.preparing = Some((done, total)),
            Event::Source(s) => *source = Some(s),
            Event::Code(c) => self.code = Some(c),
            Event::Waiting => self.waiting = true,
            Event::Paired { peer, name } => self.peer(peer).name = name,
            Event::Connecting(i) => self.peer(i).connecting = true,
            Event::Transfer(i, p) => {
                let peer = self.peer(i);
                let now = Instant::now();
                peer.samples.push_back((now, p.done));
                while peer
                    .samples
                    .front()
                    .is_some_and(|(t, _)| now - *t > SPEED_WINDOW)
                {
                    peer.samples.pop_front();
                }
                peer.progress = Some(p);
            }
            Event::PeerDone(i) => self.peer(i).done = true,
            Event::PeerFailed(i, f) => self.peer(i).failed = Some(f),
            Event::Done(paths) => self.done = Some(paths),
            Event::Failed(f) => self.failed = Some(f),
        }
    }
}

enum Screen {
    Home {
        invite: String,
        code: String,
        error: Option<String>,
    },
    Job(Job),
    Settings,
}

impl Screen {
    fn home() -> Self {
        Self::Home {
            invite: String::new(),
            code: String::new(),
            error: None,
        }
    }
}

/// Nothing is written to disk except received files; resume data is removed on exit.
pub struct App {
    rt: Option<tokio::runtime::Runtime>,
    invite: Option<Invite>,
    download_dir: PathBuf,
    used_dirs: BTreeSet<PathBuf>,
    capacity: Capacity,
    screen: Screen,
    source: Option<String>,
    hint: Option<&'static str>,
}

impl App {
    pub fn new(ctx: &egui::Context) -> anyhow::Result<Self> {
        apply_theme(ctx);
        let download_dir = directories::UserDirs::new()
            .and_then(|d| d.download_dir().map(PathBuf::from))
            .unwrap_or_else(|| PathBuf::from("."));
        clear_staging(&download_dir);
        Ok(Self {
            rt: Some(tokio::runtime::Runtime::new()?),
            invite: None,
            download_dir,
            used_dirs: BTreeSet::new(),
            capacity: Capacity::default(),
            screen: Screen::home(),
            source: None,
            hint: crate::net::rmem_hint(),
        })
    }

    fn start(
        &mut self,
        ctx: &egui::Context,
        role: Role,
        receivers: u8,
        run: impl FnOnce(mpsc::Sender<Event>, Arc<tokio::sync::Notify>) -> tokio::task::JoinHandle<()>,
    ) {
        let (tx, rx_inner) = mpsc::channel();
        let (ui_tx, rx) = mpsc::channel();
        let ctx = ctx.clone();
        std::thread::spawn(move || {
            for e in rx_inner {
                if ui_tx.send(e).is_err() {
                    break;
                }
                ctx.request_repaint();
            }
        });
        let finish = Arc::new(tokio::sync::Notify::new());
        let task = run(tx, finish.clone());
        self.screen = Screen::Job(Job::new(role, receivers, rx, task, finish));
    }

    fn handle(&self) -> tokio::runtime::Handle {
        self.rt
            .as_ref()
            .expect("runtime lives until drop")
            .handle()
            .clone()
    }

    fn start_send(&mut self, ctx: &egui::Context, inputs: Vec<PathBuf>) {
        let Some(invite) = self.invite.clone() else {
            return;
        };
        let (rt, capacity) = (self.handle(), self.capacity);
        self.start(ctx, Role::Send, capacity.receivers, move |tx, finish| {
            rt.spawn(crate::send(invite, inputs, capacity, finish, tx))
        });
    }

    fn start_receive(&mut self, ctx: &egui::Context, ticket: Ticket) {
        let dest = self.download_dir.clone();
        self.used_dirs.insert(dest.clone());
        let rt = self.handle();
        self.start(ctx, Role::Receive, 1, move |tx, _| {
            rt.spawn(crate::receive(ticket, dest, tx))
        });
    }

    fn home_error(&mut self, e: &str) {
        if let Screen::Home { error, .. } = &mut self.screen {
            *error = Some(e.to_string());
        }
    }
}

impl Drop for App {
    fn drop(&mut self) {
        if let Screen::Job(job) = &self.screen {
            job.task.abort();
        }
        if let Some(rt) = self.rt.take() {
            rt.shutdown_timeout(Duration::from_secs(2));
        }
        for dir in &self.used_dirs {
            clear_staging(dir);
        }
    }
}

impl eframe::App for App {
    fn ui(&mut self, ui: &mut egui::Ui, _frame: &mut eframe::Frame) {
        let ctx = ui.ctx().clone();
        if let Screen::Job(job) = &mut self.screen {
            while let Ok(e) = job.rx.try_recv() {
                job.apply(e, &mut self.source);
            }
            if !job.finished() {
                ctx.request_repaint_after(Duration::from_millis(250));
            }
        }
        let mut next = Action::None;
        egui::Panel::top("bar")
            .resizable(false)
            .show_separator_line(false)
            .frame(
                egui::Frame::new()
                    .fill(BAR)
                    .inner_margin(Margin::symmetric(12, 6)),
            )
            .show(ui, |ui| next = title_bar(ui, &self.screen));
        egui::CentralPanel::default()
            .frame(egui::Frame::new().fill(BG).inner_margin(Margin::same(12)))
            .show(ui, |ui| {
                let body = egui::ScrollArea::vertical()
                    .auto_shrink([false, false])
                    .show(ui, |ui| {
                        page(ui, |ui| match &mut self.screen {
                            Screen::Home {
                                invite,
                                code,
                                error,
                            } => home(
                                ui,
                                self.invite.is_some(),
                                invite,
                                code,
                                &mut self.capacity,
                                error.as_deref(),
                                self.hint,
                            ),
                            Screen::Job(job) => job_view(ui, job),
                            Screen::Settings => settings(
                                ui,
                                self.invite.as_ref(),
                                &self.download_dir,
                                self.source.as_deref(),
                            ),
                        })
                    })
                    .inner;
                if !matches!(body, Action::None) {
                    next = body;
                }
            });
        self.act(&ctx, next);
    }
}

impl App {
    fn act(&mut self, ctx: &egui::Context, action: Action) {
        match action {
            Action::None => {}
            Action::UseInvite(s) => match Invite::decode(&s) {
                Some(i) => {
                    self.invite = Some(i);
                    self.screen = Screen::home();
                }
                None => self.home_error("Davet geçersiz."),
            },
            Action::ForgetInvite => self.invite = None,
            Action::PickFiles => {
                if let Some(files) = rfd::FileDialog::new().pick_files() {
                    self.start_send(ctx, files);
                }
            }
            Action::PickFolders => {
                if let Some(dirs) = rfd::FileDialog::new().pick_folders() {
                    self.start_send(ctx, dirs);
                }
            }
            Action::Begin(code) => match Ticket::decode(&code) {
                Some(t) => self.start_receive(ctx, t),
                None => self.home_error("Oda kodu geçersiz."),
            },
            Action::Cancel => {
                if let Screen::Job(job) = &self.screen {
                    job.task.abort();
                }
                self.screen = Screen::home();
            }
            Action::Finish => {
                if let Screen::Job(job) = &self.screen {
                    job.finish.notify_one();
                }
            }
            Action::Home => self.screen = Screen::home(),
            Action::OpenSettings => self.screen = Screen::Settings,
            Action::PickDownloadDir => {
                if let Some(dir) = rfd::FileDialog::new()
                    .set_directory(&self.download_dir)
                    .pick_folder()
                {
                    self.download_dir = dir;
                }
            }
        }
    }
}

enum Action {
    None,
    UseInvite(String),
    ForgetInvite,
    PickFiles,
    PickFolders,
    Begin(String),
    Cancel,
    Finish,
    Home,
    OpenSettings,
    PickDownloadDir,
}

const BG: Color32 = Color32::from_rgb(0x28, 0x2c, 0x33);
const BAR: Color32 = Color32::from_rgb(0x2f, 0x34, 0x3e);
const FIELD: Color32 = Color32::from_rgb(0x22, 0x25, 0x2b);
const BORDER: Color32 = Color32::from_rgb(0x3b, 0x41, 0x4d);
const TEXT: Color32 = Color32::from_rgb(0xdc, 0xe0, 0xe5);
const MUTED: Color32 = Color32::from_rgb(0x8b, 0x91, 0x9e);
const ACCENT: Color32 = Color32::from_rgb(0x74, 0xad, 0xe8);
const SUCCESS: Color32 = Color32::from_rgb(0xa1, 0xc1, 0x81);
const DANGER: Color32 = Color32::from_rgb(0xd0, 0x72, 0x77);
const RADIUS: CornerRadius = CornerRadius::same(4);
const ROW: f32 = 26.0;
const MAX_WIDTH: f32 = 520.0;

fn apply_theme(ctx: &egui::Context) {
    ctx.set_theme(egui::Theme::Dark);
    ctx.all_styles_mut(|style| {
        let v = &mut style.visuals;
        v.dark_mode = true;
        v.override_text_color = Some(TEXT);
        v.panel_fill = BG;
        v.window_fill = BAR;
        v.extreme_bg_color = FIELD;
        v.faint_bg_color = BAR;
        v.hyperlink_color = ACCENT;
        v.error_fg_color = DANGER;
        v.selection.bg_fill = ACCENT.gamma_multiply(0.35);
        v.selection.stroke = Stroke::new(1.0, ACCENT);
        v.text_cursor.stroke = Stroke::new(1.5, ACCENT);
        for (w, fill, stroke) in [
            (&mut v.widgets.noninteractive, BG, BORDER),
            (&mut v.widgets.inactive, BAR, BORDER),
            (
                &mut v.widgets.hovered,
                Color32::from_rgb(0x36, 0x3c, 0x47),
                BORDER,
            ),
            (
                &mut v.widgets.active,
                Color32::from_rgb(0x3e, 0x45, 0x51),
                ACCENT,
            ),
            (&mut v.widgets.open, BAR, BORDER),
        ] {
            w.corner_radius = RADIUS;
            w.bg_fill = fill;
            w.weak_bg_fill = fill;
            w.bg_stroke = Stroke::new(1.0, stroke);
            w.fg_stroke = Stroke::new(1.0, TEXT);
            w.expansion = 0.0;
        }
        style.interaction.selectable_labels = false;
        let s = &mut style.spacing;
        s.item_spacing = Vec2::new(8.0, 6.0);
        s.button_padding = Vec2::new(10.0, 4.0);
        s.interact_size.y = ROW;
        use egui::{FontFamily, FontId, TextStyle};
        style.text_styles = [
            (
                TextStyle::Heading,
                FontId::new(14.0, FontFamily::Proportional),
            ),
            (TextStyle::Body, FontId::new(13.0, FontFamily::Proportional)),
            (
                TextStyle::Button,
                FontId::new(13.0, FontFamily::Proportional),
            ),
            (
                TextStyle::Small,
                FontId::new(11.5, FontFamily::Proportional),
            ),
            (
                TextStyle::Monospace,
                FontId::new(12.5, FontFamily::Monospace),
            ),
        ]
        .into();
    });
}

fn page<R>(ui: &mut egui::Ui, body: impl FnOnce(&mut egui::Ui) -> R) -> R {
    let width = ui.available_width().min(MAX_WIDTH);
    let side = (ui.available_width() - width) / 2.0;
    ui.horizontal_top(|ui| {
        ui.add_space(side);
        ui.vertical(|ui| {
            ui.set_width(width);
            body(ui)
        })
        .inner
    })
    .inner
}

fn title_bar(ui: &mut egui::Ui, screen: &Screen) -> Action {
    let mut action = Action::None;
    ui.horizontal(|ui| {
        ui.label(RichText::new("p2ps").strong());
        let title = match screen {
            Screen::Settings => Some("Ayarlar"),
            Screen::Job(job) if job.role == Role::Send => Some("Gönder"),
            Screen::Job(_) => Some("Al"),
            Screen::Home { .. } => None,
        };
        if let Some(t) = title {
            ui.label(RichText::new(format!("/  {t}")).color(MUTED));
        }
        let (label, target) = match screen {
            Screen::Home { .. } => ("Ayarlar", Action::OpenSettings),
            Screen::Settings => ("Kapat", Action::Home),
            Screen::Job(_) => return,
        };
        ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
            if ghost(ui, label).clicked() {
                action = target;
            }
        });
    });
    action
}

fn section(ui: &mut egui::Ui, title: &str) {
    ui.label(RichText::new(title).small().strong().color(MUTED));
}

fn divider(ui: &mut egui::Ui) {
    ui.add_space(6.0);
    ui.separator();
    ui.add_space(6.0);
}

fn primary(ui: &mut egui::Ui, text: &str) -> egui::Response {
    ui.add(
        egui::Button::new(RichText::new(text).color(BG).strong())
            .fill(ACCENT)
            .stroke(Stroke::NONE)
            .min_size(Vec2::new(0.0, ROW)),
    )
}

fn button(ui: &mut egui::Ui, text: &str) -> egui::Response {
    ui.add(egui::Button::new(text).min_size(Vec2::new(0.0, ROW)))
}

fn ghost(ui: &mut egui::Ui, text: &str) -> egui::Response {
    ui.add(egui::Button::new(RichText::new(text).color(MUTED)).frame(false))
}

/// A text field filling the row, followed by one action button on its right.
fn field_row(
    ui: &mut egui::Ui,
    value: &mut String,
    hint: &str,
    mono: bool,
    label: &str,
    enabled: bool,
) -> (egui::Response, bool) {
    ui.horizontal(|ui| {
        let galley = ui.fonts_mut(|f| {
            f.layout_no_wrap(
                label.to_string(),
                egui::TextStyle::Button.resolve(ui.style()),
                TEXT,
            )
        });
        let btn = galley.size().x + ui.spacing().button_padding.x * 2.0;
        let width = ui.available_width() - btn - ui.spacing().item_spacing.x;
        let mut edit = egui::TextEdit::singleline(value)
            .hint_text(RichText::new(hint).color(MUTED))
            .margin(Margin::symmetric(8, 5));
        if mono {
            edit = edit.font(egui::TextStyle::Monospace);
        }
        let field = ui.add_sized([width, ROW], edit);
        let clicked = ui
            .add_enabled_ui(enabled, |ui| primary(ui, label))
            .inner
            .clicked();
        (field, clicked)
    })
    .inner
}

fn colored(ui: &mut egui::Ui, text: &str, color: Color32) {
    ui.label(RichText::new(text).color(color));
}

fn home(
    ui: &mut egui::Ui,
    has_invite: bool,
    invite: &mut String,
    code: &mut String,
    capacity: &mut Capacity,
    error: Option<&str>,
    hint: Option<&str>,
) -> Action {
    let mut action = Action::None;
    section(ui, "Al");
    let ready = !code.trim().is_empty();
    let (field, start) = field_row(ui, code, "Oda kodunu yapıştır", true, "Katıl", ready);
    let enter = field.lost_focus() && ui.input(|i| i.key_pressed(egui::Key::Enter));
    if ready && (start || enter) {
        action = Action::Begin(code.trim().to_string());
    }
    divider(ui);
    section(ui, "Gönder");
    if has_invite {
        ui.horizontal(|ui| {
            if primary(ui, "Dosya seç…").clicked() {
                action = Action::PickFiles;
            }
            if button(ui, "Klasör seç…").clicked() {
                action = Action::PickFolders;
            }
        });
        ui.horizontal(|ui| {
            ui.label(RichText::new("Alıcı").color(MUTED));
            ui.add(egui::DragValue::new(&mut capacity.receivers).range(1..=MAX_RECEIVERS));
            ui.add_space(8.0);
            ui.label(RichText::new("IP başına").color(MUTED));
            ui.add(egui::DragValue::new(&mut capacity.per_ip).range(1..=capacity.receivers));
        });
        capacity.per_ip = capacity.per_ip.min(capacity.receivers);
    } else {
        ui.label(RichText::new("Göndermek için yöneticinin verdiği daveti yapıştır.").color(MUTED));
        if field_row(
            ui,
            invite,
            "p2ps1:…",
            true,
            "Kullan",
            !invite.trim().is_empty(),
        )
        .1
        {
            action = Action::UseInvite(invite.trim().to_string());
        }
    }
    if let Some(e) = error {
        colored(ui, e, DANGER);
    }
    if let Some(h) = hint {
        divider(ui);
        ui.label(RichText::new(h).small().color(MUTED));
    }
    action
}
fn human_bytes(n: f64) -> String {
    const UNITS: [&str; 5] = ["B", "KB", "MB", "GB", "TB"];
    let mut v = n;
    let mut i = 0;
    while v >= 1000.0 && i < UNITS.len() - 1 {
        v /= 1000.0;
        i += 1;
    }
    format!("{v:.1} {}", UNITS[i])
}

fn human_duration(secs: f64) -> String {
    let s = secs.round() as u64;
    match s {
        0..60 => format!("{s} sn"),
        60..3600 => format!("{} dk {} sn", s / 60, s % 60),
        _ => format!("{} sa {} dk", s / 3600, (s % 3600) / 60),
    }
}

fn status(ui: &mut egui::Ui, text: &str) {
    ui.horizontal(|ui| {
        ui.add(egui::Spinner::new().size(12.0).color(MUTED));
        ui.label(RichText::new(text).color(MUTED));
    });
}

fn bar(ui: &mut egui::Ui, frac: f32) {
    ui.add(
        egui::ProgressBar::new(frac)
            .fill(ACCENT)
            .desired_height(4.0)
            .corner_radius(CornerRadius::same(2)),
    );
}

fn peer_row(ui: &mut egui::Ui, label: &str, p: &Peer) {
    ui.horizontal(|ui| {
        ui.label(RichText::new(label).color(MUTED));
        if !p.name.is_empty() {
            ui.label(RichText::new(&p.name).strong());
        }
    });
    if let Some(f) = &p.failed {
        colored(ui, f, DANGER);
    } else if p.done {
        colored(ui, "Tamamlandı.", SUCCESS);
    } else if let Some(pr) = p.progress {
        let frac = if pr.total == 0 {
            1.0
        } else {
            pr.done as f32 / pr.total as f32
        };
        bar(ui, frac);
        let mut line = format!(
            "%{:.0} · {} / {}",
            frac * 100.0,
            human_bytes(pr.done as f64),
            human_bytes(pr.total as f64)
        );
        if let Some(speed) = p.speed().filter(|s| *s > 0.0) {
            line += &format!(
                " · {}/s · kalan {}",
                human_bytes(speed),
                human_duration((pr.total - pr.done) as f64 / speed)
            );
        }
        ui.label(RichText::new(line).small().color(MUTED));
    } else if p.connecting {
        status(ui, "Doğrudan bağlantı kuruluyor…");
    }
}

fn room_code(ui: &mut egui::Ui, job: &Job, code: &str) {
    section(ui, "Oda kodu");
    ui.horizontal(|ui| {
        let w = ui.available_width() - 90.0;
        egui::Frame::new()
            .fill(FIELD)
            .stroke(Stroke::new(1.0, BORDER))
            .corner_radius(RADIUS)
            .inner_margin(Margin::symmetric(8, 5))
            .show(ui, |ui| {
                ui.set_width(w);
                ui.add(egui::Label::new(RichText::new(code).monospace().color(TEXT)).truncate());
            });
        if button(ui, "Kopyala").clicked() {
            ui.ctx().copy_text(code.to_string());
        }
    });
    let joined = job.peers.len();
    if job.waiting && joined < job.receivers as usize {
        status(ui, &format!("Alıcı bekleniyor… {joined}/{}", job.receivers));
    }
    divider(ui);
}

fn job_status(ui: &mut egui::Ui, job: &Job) {
    let sending = job.role == Role::Send;
    if let Some(f) = &job.failed {
        colored(ui, f, DANGER);
    } else if let Some(paths) = &job.done {
        colored(ui, if sending { "Gönderildi." } else { "Alındı." }, SUCCESS);
        if !sending {
            egui::ScrollArea::vertical()
                .id_salt("received")
                .max_height(160.0)
                .auto_shrink([false, true])
                .show(ui, |ui| {
                    for p in paths {
                        ui.label(
                            RichText::new(p.display().to_string())
                                .monospace()
                                .color(MUTED),
                        );
                    }
                });
        }
    } else if job.peers.is_empty() && job.code.is_none() {
        match job.preparing {
            Some((done, total)) => {
                let frac = if total == 0 {
                    1.0
                } else {
                    done as f32 / total as f32
                };
                status(ui, &format!("Hazırlanıyor… %{:.0}", frac * 100.0));
                bar(ui, frac);
            }
            None => status(ui, "Sunucuya bağlanılıyor…"),
        }
    }
}

fn job_view(ui: &mut egui::Ui, job: &Job) -> Action {
    let sending = job.role == Role::Send;
    if let Some(code) = job.code.as_ref().filter(|_| !job.finished()) {
        room_code(ui, job, code);
    }
    for (i, p) in job.peers.iter().enumerate() {
        let label = if sending {
            format!("Alıcı {}", i + 1)
        } else {
            "Gönderen".to_string()
        };
        peer_row(ui, &label, p);
    }
    job_status(ui, job);
    divider(ui);
    if job.finished() {
        if primary(ui, "Ana ekran").clicked() {
            return Action::Home;
        }
    } else {
        let idle = !job.peers.is_empty() && job.peers.iter().all(Peer::finished);
        if idle {
            if button(ui, "Bitir").clicked() {
                return Action::Finish;
            }
        } else if button(ui, "İptal").clicked() {
            return Action::Cancel;
        }
    }
    Action::None
}

fn settings(
    ui: &mut egui::Ui,
    invite: Option<&Invite>,
    download_dir: &std::path::Path,
    source: Option<&str>,
) -> Action {
    let mut action = Action::None;
    section(ui, "Davet");
    ui.horizontal(|ui| match invite {
        Some(i) => {
            if button(ui, "Unut").clicked() {
                action = Action::ForgetInvite;
            }
            ui.label(RichText::new(&i.server).monospace());
        }
        None => {
            ui.label(RichText::new("Yok").color(MUTED));
        }
    });
    divider(ui);
    section(ui, "İndirme klasörü");
    ui.horizontal(|ui| {
        if button(ui, "Değiştir").clicked() {
            action = Action::PickDownloadDir;
        }
        ui.add(
            egui::Label::new(RichText::new(download_dir.display().to_string()).monospace())
                .truncate(),
        );
    });
    ui.label(
        RichText::new("Hiçbir ayar diske yazılmaz; uygulama kapanınca davet ve seçimler unutulur.")
            .small()
            .color(MUTED),
    );
    divider(ui);
    section(ui, "Hakkında");
    ui.label(
        RichText::new(format!(
            "p2ps {} · AGPL-3.0-or-later",
            env!("CARGO_PKG_VERSION")
        ))
        .color(MUTED),
    );
    let repo = env!("CARGO_PKG_REPOSITORY");
    if !repo.is_empty() {
        ui.hyperlink(repo);
    }
    if let Some(src) = source {
        ui.horizontal(|ui| {
            ui.label(RichText::new("Sunucu kaynak kodu").color(MUTED));
            ui.hyperlink(src);
        });
    }
    action
}
