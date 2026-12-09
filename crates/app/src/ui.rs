use std::{
    collections::VecDeque,
    path::PathBuf,
    sync::mpsc,
    time::{Duration, Instant},
};

use eframe::egui::{self, Color32, RichText};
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
    Home,
    Receive {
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
    pub fn new() -> anyhow::Result<Self> {
        let settings = config::load();
        let screen = match settings.invite.as_deref().and_then(Invite::decode) {
            Some(_) => Screen::Home,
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
        }
        egui::CentralPanel::default().show(ui, |ui| {
            ui.spacing_mut().item_spacing.y = 10.0;
            let next = match &mut self.screen {
                Screen::Setup { input, error } => setup(ui, input, error.as_deref()),
                Screen::Home => home(ui, self.hint),
                Screen::Receive { code } => receive(ui, code),
                Screen::Job(job) => job_view(ui, job),
                Screen::Settings { input, error } => settings(
                    ui,
                    input,
                    error.as_deref(),
                    &self.settings,
                    self.source.as_deref(),
                ),
            };
            match next {
                Action::None => {}
                Action::SaveInvite(s) => match self.save_invite(&s) {
                    Ok(()) => self.screen = Screen::Home,
                    Err(e) => self.show_error(e),
                },
                Action::PickFiles => {
                    if let Some(files) = rfd::FileDialog::new().pick_files() {
                        self.start_send(&ctx, files);
                    }
                }
                Action::PickFolders => {
                    if let Some(dirs) = rfd::FileDialog::new().pick_folders() {
                        self.start_send(&ctx, dirs);
                    }
                }
                Action::OpenReceive => {
                    self.screen = Screen::Receive {
                        code: String::new(),
                    }
                }
                Action::Begin(code) => self.start_receive(&ctx, code),
                Action::Cancel => {
                    if let Screen::Job(job) = &self.screen {
                        job.task.abort();
                    }
                    self.screen = Screen::Home;
                }
                Action::Home => self.screen = Screen::Home,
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
        });
    }
}

enum Action {
    None,
    SaveInvite(String),
    PickFiles,
    PickFolders,
    OpenReceive,
    Begin(String),
    Cancel,
    Home,
    OpenSettings,
    PickDownloadDir,
}

fn save_failed(e: &anyhow::Error) -> String {
    format!("Ayarlar kaydedilemedi: {e:#}")
}

fn error_text(ui: &mut egui::Ui, text: &str) {
    ui.label(RichText::new(text).color(Color32::from_rgb(0xd0, 0x40, 0x40)));
}

fn setup(ui: &mut egui::Ui, input: &mut String, error: Option<&str>) -> Action {
    ui.heading("Davet");
    ui.add(
        egui::TextEdit::singleline(input)
            .hint_text("Daveti yapıştır")
            .desired_width(f32::INFINITY),
    );
    if let Some(e) = error {
        error_text(ui, e);
    }
    if ui.button("Kaydet").clicked() {
        Action::SaveInvite(input.clone())
    } else {
        Action::None
    }
}

fn home(ui: &mut egui::Ui, hint: Option<&str>) -> Action {
    let mut action = Action::None;
    ui.horizontal(|ui| {
        if ui
            .add(egui::Button::new(RichText::new("Dosya gönder").size(18.0)))
            .clicked()
        {
            action = Action::PickFiles;
        }
        if ui
            .add(egui::Button::new(RichText::new("Klasör gönder").size(18.0)))
            .clicked()
        {
            action = Action::PickFolders;
        }
        if ui
            .add(egui::Button::new(RichText::new("Al").size(18.0)))
            .clicked()
        {
            action = Action::OpenReceive;
        }
    });
    if let Some(h) = hint {
        ui.label(RichText::new(h).small());
    }
    ui.separator();
    if ui.button("Ayarlar").clicked() {
        action = Action::OpenSettings;
    }
    action
}

fn receive(ui: &mut egui::Ui, code: &mut String) -> Action {
    ui.heading("Al");
    let edit = ui.add(
        egui::TextEdit::singleline(code)
            .hint_text("Kodu yapıştır")
            .desired_width(f32::INFINITY),
    );
    let enter = edit.lost_focus() && ui.input(|i| i.key_pressed(egui::Key::Enter));
    let mut action = Action::None;
    ui.horizontal(|ui| {
        if ui.button("Başla").clicked() || enter {
            action = Action::Begin(code.trim().to_string());
        }
        if ui.button("Geri").clicked() {
            action = Action::Home;
        }
    });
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

fn job_view(ui: &mut egui::Ui, job: &Job) -> Action {
    ui.heading(if job.role == Role::Send {
        "Gönder"
    } else {
        "Al"
    });
    if let Some(peer) = &job.peer {
        let label = if job.role == Role::Send {
            "Alıcı"
        } else {
            "Gönderen"
        };
        ui.label(
            RichText::new(format!("{label}: {peer}"))
                .size(18.0)
                .strong(),
        );
    }
    if let Some(f) = &job.failed {
        error_text(ui, f);
    } else if let Some(paths) = &job.done {
        ui.label(
            RichText::new(if job.role == Role::Send {
                "Gönderildi."
            } else {
                "Alındı."
            })
            .size(18.0),
        );
        if job.role == Role::Receive {
            egui::ScrollArea::vertical()
                .max_height(ui.available_height() - 60.0)
                .auto_shrink([false, true])
                .show(ui, |ui| {
                    for p in paths {
                        ui.label(p.display().to_string());
                    }
                });
        }
    } else if let Some(p) = job.progress {
        let frac = if p.total == 0 {
            1.0
        } else {
            p.done as f32 / p.total as f32
        };
        ui.add(egui::ProgressBar::new(frac).show_percentage());
        let mut line = format!(
            "{} / {}",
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
        ui.label(line);
    } else if job.connecting {
        ui.label("Bağlanılıyor…");
    } else if let Some(code) = &job.code {
        ui.label("Kod:");
        ui.add(egui::Label::new(RichText::new(code).monospace().size(22.0)).selectable(true));
        if ui.button("Kopyala").clicked() {
            ui.ctx().copy_text(code.clone());
        }
        if job.waiting {
            ui.label("Alıcı bekleniyor");
        }
    } else if let Some((done, total)) = job.preparing {
        let pct = (done * 100).checked_div(total).unwrap_or(100);
        ui.label(format!("Hazırlanıyor… %{pct}"));
    } else {
        ui.label("Bağlanılıyor…");
    }
    if job.finished() {
        if ui.button("Ana ekran").clicked() {
            return Action::Home;
        }
    } else if ui.button("İptal").clicked() {
        return Action::Cancel;
    }
    Action::None
}

fn settings(
    ui: &mut egui::Ui,
    input: &mut String,
    error: Option<&str>,
    s: &Settings,
    source: Option<&str>,
) -> Action {
    let mut action = Action::None;
    ui.heading("Ayarlar");
    ui.label("Davet");
    ui.add(egui::TextEdit::singleline(input).desired_width(f32::INFINITY));
    if let Some(e) = error {
        error_text(ui, e);
    }
    ui.horizontal(|ui| {
        if ui.button("Kaydet").clicked() {
            action = Action::SaveInvite(input.clone());
        }
    });
    ui.horizontal(|ui| {
        let dir = s
            .download_dir
            .as_ref()
            .map(|d| d.display().to_string())
            .unwrap_or_else(|| "İndirilenler".into());
        ui.label(format!("İndirme klasörü: {dir}"));
        if ui.button("Değiştir").clicked() {
            action = Action::PickDownloadDir;
        }
    });
    ui.separator();
    ui.label(RichText::new("Hakkında").strong());
    ui.label(format!(
        "p2ps {} · AGPL-3.0-or-later",
        env!("CARGO_PKG_VERSION")
    ));
    let repo = env!("CARGO_PKG_REPOSITORY");
    if !repo.is_empty() {
        ui.hyperlink(repo);
    }
    if let Some(src) = source {
        ui.horizontal(|ui| {
            ui.label("Sunucu kaynak kodu:");
            ui.hyperlink(src);
        });
    }
    if ui.button("Geri").clicked() {
        action = Action::Home;
    }
    action
}
