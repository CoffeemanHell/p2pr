use std::{
    collections::VecDeque,
    path::PathBuf,
    sync::mpsc,
    time::{Duration, Instant},
};

use eframe::egui::{self, Color32, CornerRadius, Margin, RichText, Stroke, Vec2};
use p2ps_proto::Invite;

use crate::{
    Event, Progress,
    config::{self, Settings},
};

const SPEED_WINDOW: Duration = Duration::from_secs(2);

#[derive(Clone, Copy, PartialEq)]
enum Role {
    Send,
    Receive,
}

struct Job {
    role: Role,
    rx: mpsc::Receiver<Event>,
    task: tokio::task::JoinHandle<()>,
    preparing: Option<(u64, u64)>,
    code: Option<String>,
    waiting: bool,
    peer: Option<String>,
    connecting: bool,
    progress: Option<Progress>,
    samples: VecDeque<(Instant, u64)>,
    done: Option<Vec<PathBuf>>,
    failed: Option<String>,
}

impl Job {
    fn new(role: Role, rx: mpsc::Receiver<Event>, task: tokio::task::JoinHandle<()>) -> Self {
        Self {
            role,
            rx,
            task,
            preparing: None,
            code: None,
            waiting: false,
            peer: None,
            connecting: false,
            progress: None,
            samples: VecDeque::new(),
            done: None,
            failed: None,
        }
    }

    fn finished(&self) -> bool {
        self.done.is_some() || self.failed.is_some()
    }

    fn apply(&mut self, e: Event, source: &mut Option<String>) {
        match e {
            Event::Preparing { done, total } => self.preparing = Some((done, total)),
            Event::Source(s) => *source = Some(s),
            Event::Code(c) => self.code = Some(c),
            Event::Waiting => self.waiting = true,
            Event::Paired { peer } => self.peer = Some(peer),
            Event::Connecting => self.connecting = true,
            Event::Transfer(p) => {
                let now = Instant::now();
                self.samples.push_back((now, p.done));
                while self
                    .samples
                    .front()
                    .is_some_and(|(t, _)| now - *t > SPEED_WINDOW)
                {
                    self.samples.pop_front();
                }
                self.progress = Some(p);
            }
            Event::Done(paths) => self.done = Some(paths),
            Event::Failed(f) => self.failed = Some(f),
        }
    }

    fn speed(&self) -> Option<f64> {
        let (t0, d0) = self.samples.front()?;
        let (t1, d1) = self.samples.back()?;
        let dt = (*t1 - *t0).as_secs_f64();
        (dt > 0.2).then(|| (d1 - d0) as f64 / dt)
    }
}

enum Screen {
    Setup {
        input: String,
        error: Option<String>,
    },
    Home {
        code: String,
    },
    Job(Job),
    Settings {
        input: String,
        error: Option<String>,
    },
}

pub struct App {
    rt: tokio::runtime::Runtime,
    settings: Settings,
    screen: Screen,
    source: Option<String>,
    hint: Option<&'static str>,
}

impl App {
    pub fn new(ctx: &egui::Context) -> anyhow::Result<Self> {
        apply_theme(ctx);
        let settings = config::load();
        let screen = match settings.invite.as_deref().and_then(Invite::decode) {
            Some(_) => Screen::Home {
                code: String::new(),
            },
            None => Screen::Setup {
                input: String::new(),
                error: None,
            },
        };
        Ok(Self {
            rt: tokio::runtime::Runtime::new()?,
            settings,
            screen,
            source: None,
            hint: config::rmem_hint(),
        })
    }

    fn invite(&self) -> Option<Invite> {
        self.settings.invite.as_deref().and_then(Invite::decode)
    }

    fn download_dir(&self) -> PathBuf {
        self.settings
            .download_dir
            .clone()
            .or_else(|| {
                directories::UserDirs::new().and_then(|d| d.download_dir().map(PathBuf::from))
            })
            .unwrap_or_else(|| PathBuf::from("."))
    }

    fn start(
        &mut self,
        ctx: &egui::Context,
        role: Role,
        run: impl FnOnce(mpsc::Sender<Event>) -> tokio::task::JoinHandle<()>,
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
        self.screen = Screen::Job(Job::new(role, rx, run(tx)));
    }

    fn start_send(&mut self, ctx: &egui::Context, inputs: Vec<PathBuf>) {
        let Some(invite) = self.invite() else { return };
        let rt = self.rt.handle().clone();
        self.start(ctx, Role::Send, move |tx| {
            rt.spawn(crate::send(invite, inputs, tx))
        });
    }

    fn start_receive(&mut self, ctx: &egui::Context, code: String) {
        let Some(invite) = self.invite() else { return };
        let dest = self.download_dir();
        let rt = self.rt.handle().clone();
        self.start(ctx, Role::Receive, move |tx| {
            rt.spawn(crate::receive(invite, code, dest, tx))
        });
    }

    fn save_invite(&mut self, input: &str) -> Result<(), String> {
        let trimmed = input.trim();
        if Invite::decode(trimmed).is_none() {
            return Err("Davet geçersiz.".into());
        }
        let old = self.settings.invite.replace(trimmed.to_string());
        config::save(&self.settings).map_err(|e| {
            self.settings.invite = old;
            save_failed(&e)
        })
    }

    fn show_error(&mut self, e: String) {
        if let Screen::Setup { error, .. } | Screen::Settings { error, .. } = &mut self.screen {
            *error = Some(e);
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
                            Screen::Setup { input, error } => setup(ui, input, error.as_deref()),
                            Screen::Home { code } => home(ui, code, self.hint),
                            Screen::Job(job) => job_view(ui, job),
                            Screen::Settings { input, error } => settings(
                                ui,
                                input,
                                error.as_deref(),
                                &self.settings,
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
            Action::SaveInvite(s) => match self.save_invite(&s) {
                Ok(()) => self.go_home(),
                Err(e) => self.show_error(e),
            },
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
            Action::Begin(code) => self.start_receive(ctx, code),
            Action::Cancel => {
                if let Screen::Job(job) = &self.screen {
                    job.task.abort();
                }
                self.go_home();
            }
            Action::Home => self.go_home(),
            Action::OpenSettings => {
                self.screen = Screen::Settings {
                    input: self.settings.invite.clone().unwrap_or_default(),
                    error: None,
                }
            }
            Action::PickDownloadDir => {
                if let Some(dir) = rfd::FileDialog::new()
                    .set_directory(self.download_dir())
                    .pick_folder()
                {
                    let old = self.settings.download_dir.replace(dir);
                    if let Err(e) = config::save(&self.settings) {
                        self.settings.download_dir = old;
                        self.show_error(save_failed(&e));
                    }
                }
            }
        }
    }

    fn go_home(&mut self) {
        self.screen = Screen::Home {
            code: String::new(),
        };
    }
}

enum Action {
    None,
    SaveInvite(String),
    PickFiles,
    PickFolders,
    Begin(String),
    Cancel,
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
            Screen::Settings { .. } => Some("Ayarlar"),
            Screen::Job(job) if job.role == Role::Send => Some("Gönder"),
            Screen::Job(_) => Some("Al"),
            _ => None,
        };
        if let Some(t) = title {
            ui.label(RichText::new(format!("/  {t}")).color(MUTED));
        }
        let (label, target) = match screen {
            Screen::Home { .. } => ("Ayarlar", Action::OpenSettings),
            Screen::Settings { .. } => ("Kapat", Action::Home),
            _ => return,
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

fn save_failed(e: &anyhow::Error) -> String {
    format!("Ayarlar kaydedilemedi: {e:#}")
}

fn setup(ui: &mut egui::Ui, value: &mut String, error: Option<&str>) -> Action {
    section(ui, "Davet");
    ui.label(RichText::new("Yöneticinin verdiği davet satırını yapıştır.").color(MUTED));
    let (_, save) = field_row(ui, value, "p2ps1:…", true, "Kaydet", true);
    if let Some(e) = error {
        colored(ui, e, DANGER);
    }
    if save {
        Action::SaveInvite(value.clone())
    } else {
        Action::None
    }
}

fn home(ui: &mut egui::Ui, code: &mut String, hint: Option<&str>) -> Action {
    let mut action = Action::None;
    section(ui, "Gönder");
    ui.horizontal(|ui| {
        if primary(ui, "Dosya seç…").clicked() {
            action = Action::PickFiles;
        }
        if button(ui, "Klasör seç…").clicked() {
            action = Action::PickFolders;
        }
    });
    divider(ui);
    section(ui, "Al");
    let ready = !code.trim().is_empty();
    let (field, start) = field_row(ui, code, "Kodu yapıştır", true, "Başla", ready);
    let enter = field.lost_focus() && ui.input(|i| i.key_pressed(egui::Key::Enter));
    if ready && (start || enter) {
        action = Action::Begin(code.trim().to_string());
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

fn job_view(ui: &mut egui::Ui, job: &Job) -> Action {
    let sending = job.role == Role::Send;
    if let Some(peer) = &job.peer {
        ui.horizontal(|ui| {
            ui.label(RichText::new(if sending { "Alıcı" } else { "Gönderen" }).color(MUTED));
            ui.label(RichText::new(peer).strong());
        });
    }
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
    } else if let Some(p) = job.progress {
        let frac = if p.total == 0 {
            1.0
        } else {
            p.done as f32 / p.total as f32
        };
        bar(ui, frac);
        let mut line = format!(
            "%{:.0} · {} / {}",
            frac * 100.0,
            human_bytes(p.done as f64),
            human_bytes(p.total as f64)
        );
        if let Some(speed) = job.speed().filter(|s| *s > 0.0) {
            line += &format!(
                " · {}/s · kalan {}",
                human_bytes(speed),
                human_duration((p.total - p.done) as f64 / speed)
            );
        }
        ui.label(RichText::new(line).small().color(MUTED));
    } else if job.connecting {
        status(ui, "Doğrudan bağlantı kuruluyor…");
    } else if let Some(code) = &job.code {
        section(ui, "Kod");
        ui.horizontal(|ui| {
            egui::Frame::new()
                .fill(FIELD)
                .stroke(Stroke::new(1.0, BORDER))
                .corner_radius(RADIUS)
                .inner_margin(Margin::symmetric(8, 5))
                .show(ui, |ui| {
                    ui.add(
                        egui::Label::new(RichText::new(code).monospace().color(TEXT))
                            .selectable(true),
                    );
                });
            if button(ui, "Kopyala").clicked() {
                ui.ctx().copy_text(code.clone());
            }
        });
        if job.waiting {
            status(ui, "Alıcı bekleniyor…");
        }
    } else if let Some((done, total)) = job.preparing {
        let frac = if total == 0 {
            1.0
        } else {
            done as f32 / total as f32
        };
        status(ui, &format!("Hazırlanıyor… %{:.0}", frac * 100.0));
        bar(ui, frac);
    } else {
        status(ui, "Sunucuya bağlanılıyor…");
    }
    divider(ui);
    if job.finished() {
        if primary(ui, "Ana ekran").clicked() {
            return Action::Home;
        }
    } else if button(ui, "İptal").clicked() {
        return Action::Cancel;
    }
    Action::None
}

fn settings(
    ui: &mut egui::Ui,
    value: &mut String,
    error: Option<&str>,
    s: &Settings,
    source: Option<&str>,
) -> Action {
    let mut action = Action::None;
    section(ui, "Davet");
    if field_row(ui, value, "p2ps1:…", true, "Kaydet", true).1 {
        action = Action::SaveInvite(value.clone());
    }
    if let Some(e) = error {
        colored(ui, e, DANGER);
    }
    divider(ui);
    section(ui, "İndirme klasörü");
    ui.horizontal(|ui| {
        if button(ui, "Değiştir").clicked() {
            action = Action::PickDownloadDir;
        }
        let dir = s
            .download_dir
            .as_ref()
            .map(|d| d.display().to_string())
            .unwrap_or_else(|| "İndirilenler".into());
        ui.add(egui::Label::new(RichText::new(dir).monospace()).truncate());
    });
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
