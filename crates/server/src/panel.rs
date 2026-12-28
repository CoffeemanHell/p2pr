//! Terminal control panel: live state, invites and recent log events.
use std::{
    collections::VecDeque,
    io::{BufRead, BufReader, Seek, SeekFrom, Write},
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

use anyhow::{Context, bail};
use p2ps_proto::Invite;
use ratatui::{
    DefaultTerminal, Frame,
    crossterm::{
        cursor::MoveTo,
        event::{self, Event, KeyCode, KeyEvent, KeyEventKind, KeyModifiers},
        execute,
        style::Print,
        terminal,
    },
    layout::{Constraint, Layout, Rect},
    style::{Color, Style, Stylize},
    text::Line,
    widgets::{Block, Clear, List, ListState, Paragraph, Row, Table, Wrap},
};
use tracing_subscriber::fmt::{
    format::Writer,
    time::{FormatTime, SystemTime},
};

use crate::{
    cert::load_or_create_identity,
    status::{self, Status},
    tokens::{TokenStore, add_token, revoke_token, valid_name},
};

const REFRESH: Duration = Duration::from_secs(1);
const KEPT_EVENTS: usize = 200;

pub struct PanelConfig {
    pub status: PathBuf,
    pub tokens: PathBuf,
    pub state_dir: PathBuf,
    pub log: PathBuf,
    /// Address written into new invites.
    pub public: Option<String>,
}

pub fn run(cfg: PanelConfig) -> anyhow::Result<()> {
    check_user(&cfg.tokens)?;
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let mut terminal = ratatui::try_init()?;
    let r = main_loop(&mut terminal, &rt, &cfg);
    ratatui::restore();
    r
}

/// The server cannot read a token file written by another user.
fn check_user(tokens: &Path) -> anyhow::Result<()> {
    let dir = tokens
        .parent()
        .filter(|d| !d.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let owner = std::fs::metadata(dir)
        .with_context(|| dir.display().to_string())?
        .uid();
    if std::fs::metadata("/proc/self")?.uid() != owner {
        bail!(
            "Paneli {} dizininin sahibi olarak çalıştır: runuser -u p2ps -- p2ps-server panel",
            dir.display()
        );
    }
    Ok(())
}

fn main_loop(
    terminal: &mut DefaultTerminal,
    rt: &tokio::runtime::Runtime,
    cfg: &PanelConfig,
) -> anyhow::Result<()> {
    let mut app = App {
        can_add: cfg.public.is_some(),
        ..App::default()
    };
    let mut log = Log::new(cfg.log.clone());
    let mut next = Instant::now();
    loop {
        if Instant::now() >= next {
            refresh(&mut app, &mut log, rt, cfg);
            next = Instant::now() + REFRESH;
        }
        terminal.draw(|f| draw(f, &mut app, &log))?;
        if !event::poll(next.saturating_duration_since(Instant::now()))? {
            continue;
        }
        let Event::Key(key) = event::read()? else {
            continue;
        };
        if key.kind != KeyEventKind::Press {
            continue;
        }
        match app.key(key) {
            None => continue,
            Some(Command::Quit) => return Ok(()),
            Some(Command::Add(name)) => match add(cfg, &name) {
                Ok(invite) => {
                    let note = reload(rt, cfg);
                    show_invite(terminal, &name, &invite)?;
                    app.note = format!("{name} eklendi. {note}");
                }
                Err(e) => app.note = format!("Eklenemedi: {e:#}"),
            },
            Some(Command::Revoke(name)) => {
                app.note = match revoke_token(&cfg.tokens, &name) {
                    Ok(_) => format!("{name} iptal edildi. {}", reload(rt, cfg)),
                    Err(e) => format!("İptal edilemedi: {e:#}"),
                }
            }
        }
        next = Instant::now();
    }
}

fn refresh(app: &mut App, log: &mut Log, rt: &tokio::runtime::Runtime, cfg: &PanelConfig) {
    app.status = rt
        .block_on(status::status(&cfg.status))
        .map_err(|e| format!("{e:#}"));
    match TokenStore::load(&cfg.tokens) {
        Ok(t) => app.set_invites(t.names()),
        Err(e) => app.note = format!("Davetler okunamadı: {e:#}"),
    }
    log.refresh();
}

fn add(cfg: &PanelConfig, name: &str) -> anyhow::Result<String> {
    let server = cfg.public.clone().context("--public HOST:PORT")?;
    let id = load_or_create_identity(&cfg.state_dir)?;
    let token = add_token(&cfg.tokens, name)?;
    Ok(Invite {
        server,
        pin: id.fp,
        token,
    }
    .encode())
}

fn reload(rt: &tokio::runtime::Runtime, cfg: &PanelConfig) -> String {
    match rt.block_on(status::reload(&cfg.status)) {
        Ok(0) => "Sunucu davetleri yeniledi.".into(),
        Ok(n) => format!("Sunucu davetleri yeniledi, {n} oda kapandı."),
        Err(e) => format!("Sunucuda geçerli değil, systemctl reload p2ps çalıştır: {e:#}"),
    }
}

/// Printed without a frame so that the terminal copies it as one line; the alternate screen keeps
/// it out of the scrollback.
fn show_invite(screen: &mut DefaultTerminal, name: &str, invite: &str) -> anyhow::Result<()> {
    // Terminal::clear asks the terminal for the cursor position and fails without an answer, which
    // would lose the invite; an empty frame blanks the screen too.
    screen.draw(|_| {})?;
    let mut out = std::io::stdout();
    execute!(
        out,
        MoveTo(0, 0),
        Print(format!(
            "{name} için davet. Gizlidir ve bir daha gösterilmez.\r\n\r\n{invite}\r\n\r\nKopyaladıktan sonra Enter'a bas."
        ))
    )?;
    out.flush()?;
    while !matches!(event::read()?, Event::Key(k) if k.code == KeyCode::Enter && k.kind == KeyEventKind::Press)
    {
    }
    execute!(out, terminal::Clear(terminal::ClearType::All))?;
    Ok(())
}

#[derive(Debug, PartialEq)]
enum Command {
    Quit,
    Add(String),
    Revoke(String),
}

#[derive(Default)]
enum Mode {
    #[default]
    Browse,
    Add(String),
    Revoke(String),
}

struct App {
    status: Result<Status, String>,
    invites: Vec<String>,
    selected: ListState,
    mode: Mode,
    note: String,
    can_add: bool,
}

impl Default for App {
    fn default() -> Self {
        Self {
            status: Err(String::new()),
            invites: Vec::new(),
            selected: ListState::default(),
            mode: Mode::default(),
            note: String::new(),
            can_add: false,
        }
    }
}

impl App {
    /// Keeps the same invite selected when the list changes.
    fn set_invites(&mut self, names: Vec<String>) {
        let old = self.selected.selected().unwrap_or(0);
        let same = self
            .invites
            .get(old)
            .and_then(|n| names.iter().position(|m| m == n));
        self.selected.select(match names.len() {
            0 => None,
            n => Some(same.unwrap_or(old.min(n - 1))),
        });
        self.invites = names;
    }

    fn key(&mut self, key: KeyEvent) -> Option<Command> {
        if key.modifiers.contains(KeyModifiers::CONTROL) {
            return (key.code == KeyCode::Char('c')).then_some(Command::Quit);
        }
        match std::mem::take(&mut self.mode) {
            Mode::Browse => return self.browse(key.code),
            Mode::Add(mut name) => match key.code {
                KeyCode::Esc => {}
                KeyCode::Enter if valid_name(&name) => return Some(Command::Add(name)),
                code => {
                    match code {
                        KeyCode::Char(c) => name.push(c),
                        KeyCode::Backspace => drop(name.pop()),
                        _ => {}
                    }
                    self.mode = Mode::Add(name);
                }
            },
            Mode::Revoke(name) => match key.code {
                KeyCode::Char('e') => return Some(Command::Revoke(name)),
                KeyCode::Char('h') | KeyCode::Esc => {}
                _ => self.mode = Mode::Revoke(name),
            },
        }
        None
    }

    fn browse(&mut self, code: KeyCode) -> Option<Command> {
        self.note.clear();
        match code {
            KeyCode::Char('q') => return Some(Command::Quit),
            KeyCode::Up => self.selected.select_previous(),
            KeyCode::Down => {
                let last = self.invites.len().saturating_sub(1);
                let i = self.selected.selected().map_or(0, |i| (i + 1).min(last));
                self.selected
                    .select((!self.invites.is_empty()).then_some(i));
            }
            KeyCode::Char('e') if self.can_add => self.mode = Mode::Add(String::new()),
            KeyCode::Char('e') => {
                self.note = "Davet eklemek için paneli bir kez --public HOST:PORT ile aç.".into()
            }
            KeyCode::Char('i') => {
                if let Some(n) = self.selected.selected().and_then(|i| self.invites.get(i)) {
                    self.mode = Mode::Revoke(n.clone());
                }
            }
            _ => {}
        }
        None
    }
}

#[derive(Default, Debug, PartialEq)]
struct Counts {
    created: u64,
    paired: u64,
    rejected: u64,
}

struct Log {
    path: PathBuf,
    pos: u64,
    /// The first line; its timestamp tells whether the file was truncated and written again.
    first: Vec<u8>,
    day: String,
    today: Counts,
    events: VecDeque<String>,
    error: Option<String>,
}

impl Log {
    fn new(path: PathBuf) -> Self {
        Self {
            path,
            pos: 0,
            first: Vec::new(),
            day: String::new(),
            today: Counts::default(),
            events: VecDeque::new(),
            error: None,
        }
    }

    fn refresh(&mut self) {
        let mut now = String::new();
        let _ = SystemTime.format_time(&mut Writer::new(&mut now));
        self.error = self
            .read(now.get(..10).unwrap_or_default())
            .err()
            .map(|e| format!("{}: {e}", self.path.display()));
    }

    /// Reads the complete lines added since the last call; `day` is today's date in UTC.
    fn read(&mut self, day: &str) -> std::io::Result<()> {
        if self.day != day {
            self.day = day.to_string();
            self.today = Counts::default();
        }
        let mut r = BufReader::new(std::fs::File::open(&self.path)?);
        let mut line = Vec::new();
        r.read_until(b'\n', &mut line)?;
        if line != self.first {
            self.pos = 0;
            self.first.clone_from(&line);
        }
        r.seek(SeekFrom::Start(self.pos))?;
        loop {
            line.clear();
            let n = r.read_until(b'\n', &mut line)?;
            if line.last() != Some(&b'\n') {
                return Ok(());
            }
            self.pos += n as u64;
            self.add(&String::from_utf8_lossy(&line));
        }
    }

    fn add(&mut self, line: &str) {
        let Some((kind, text)) = describe(line) else {
            return;
        };
        if line.starts_with(&self.day) {
            match kind {
                "create" => self.today.created += 1,
                "pair" => self.today.paired += 1,
                "reject" => self.today.rejected += 1,
                _ => {}
            }
        }
        self.events.push_front(text);
        self.events.truncate(KEPT_EVENTS);
    }
}

/// The event kind and its display text.
fn describe(line: &str) -> Option<(&str, String)> {
    let (head, fields) = line.trim_end().split_once("event=")?;
    let time = head.get(5..16)?.replace('T', " ");
    let (kind, rest) = fields.split_once(' ').unwrap_or((fields, ""));
    let field = |name: &str| {
        rest.split(' ')
            .find_map(|f| f.strip_prefix(name)?.strip_prefix('='))
            .filter(|v| *v != "-")
            .unwrap_or_default()
    };
    let text = match kind {
        "start" => format!("sunucu başladı  {}", field("addr")),
        "create" => format!("oda açıldı  {}  {}", field("token"), field("ip")),
        "pair" => format!("eşleşme  {}  {}", field("token"), field("ip")),
        "reject" => format!(
            "ret: {}  {}  {}",
            reason(field("reason")),
            field("token"),
            field("ip")
        ),
        "expire" => format!("{} odanın süresi doldu", field("count")),
        "reload" if !rest.starts_with("error=") => {
            format!("davetler yenilendi ({})", field("tokens"))
        }
        _ => format!("{kind}  {rest}"),
    };
    let text = format!("{time}  {text}");
    Some((kind, text.chars().filter(|c| !c.is_control()).collect()))
}

fn reason(r: &str) -> &str {
    match r {
        "version" => "eski sürüm",
        "token" | "Denied" => "geçersiz davet",
        "request" => "geçersiz istek",
        "rate" | "RateLimited" => "çok fazla deneme",
        "NoRoom" => "oda yok",
        "Full" => "oda dolu",
        "Busy" => "sunucu meşgul",
        r => r,
    }
}

fn duration(d: Duration) -> String {
    let m = d.as_secs() / 60;
    match (m / 1440, m / 60 % 24, m % 60) {
        (0, 0, m) => format!("{m} dk"),
        (0, h, m) => format!("{h} sa {m} dk"),
        (d, h, _) => format!("{d} gün {h} sa"),
    }
}

fn draw(f: &mut Frame, app: &mut App, log: &Log) {
    let [head, rooms, middle, foot] = Layout::vertical([
        Constraint::Length(1),
        Constraint::Percentage(35),
        Constraint::Fill(1),
        Constraint::Length(3),
    ])
    .areas(f.area());
    let [invites, events] =
        Layout::horizontal([Constraint::Percentage(30), Constraint::Fill(1)]).areas(middle);

    let open = match &app.status {
        Ok(s) => {
            let line = format!(
                " p2ps  çalışıyor · {} · {} · {} bağlantı",
                duration(s.uptime),
                s.listen,
                s.connections
            );
            f.render_widget(Line::from(line).green(), head);
            &s.rooms[..]
        }
        Err(e) => {
            f.render_widget(
                Line::from(format!(" p2ps  sunucuya ulaşılamıyor: {e}")).red(),
                head,
            );
            &[]
        }
    };
    let rows = open.iter().map(|r| {
        let age = r.age.as_secs();
        Row::new([
            r.token.clone(),
            r.ip.to_string(),
            format!("{}/{}", r.admitted, r.receivers),
            r.per_ip.to_string(),
            format!("{:02}:{:02}", age / 60, age % 60),
        ])
    });
    let table = Table::new(
        rows,
        [
            Constraint::Fill(2),
            Constraint::Fill(3),
            Constraint::Length(7),
            Constraint::Length(9),
            Constraint::Length(6),
        ],
    )
    .header(Row::new(["Davet", "Gönderen IP", "Alıcı", "IP başına", "Süre"]).dim())
    .block(Block::bordered().title(format!(" Alıcı bekleyen odalar ({}) ", open.len())));
    f.render_widget(table, rooms);

    let list = List::new(app.invites.iter().map(String::as_str))
        .highlight_symbol("> ")
        .highlight_style(Style::new().bold())
        .block(Block::bordered().title(" Davetler "));
    f.render_stateful_widget(list, invites, &mut app.selected);

    let block = Block::bordered().title(" Son olaylar (UTC) ");
    match &log.error {
        Some(e) => f.render_widget(
            Paragraph::new(e.as_str())
                .red()
                .wrap(Wrap { trim: true })
                .block(block),
            events,
        ),
        None => f.render_widget(
            List::new(log.events.iter().map(String::as_str)).block(block),
            events,
        ),
    }

    let today = format!(
        " Bugün (UTC): {} oda · {} eşleşme · {} ret",
        log.today.created, log.today.paired, log.today.rejected
    );
    let lines = vec![
        Line::from(today),
        Line::from(format!(" {}", app.note)).fg(Color::Yellow),
        Line::from(" [e] davet ekle  [i] iptal et  [↑↓] seç  [q] çık").dim(),
    ];
    f.render_widget(Paragraph::new(lines), foot);

    match &app.mode {
        Mode::Browse => {}
        Mode::Add(name) => {
            let hint = if name.is_empty() || valid_name(name) {
                "Enter: oluştur  Esc: vazgeç"
            } else {
                "Yalnızca a-z, 0-9, _ ve -; en çok 32 karakter"
            };
            popup(f, " Yeni davet ", &format!("Ad: {name}_\n\n{hint}"));
        }
        Mode::Revoke(name) => popup(
            f,
            " Daveti iptal et ",
            &format!("{name} iptal edilsin mi? Açık odaları kapanır.\n\n[e] evet  [h] hayır"),
        ),
    }
}

fn popup(f: &mut Frame, title: &str, text: &str) {
    let area = f.area();
    let (w, h) = (area.width.min(56), area.height.min(6));
    let r = Rect::new((area.width - w) / 2, (area.height - h) / 2, w, h);
    f.render_widget(Clear, r);
    f.render_widget(
        Paragraph::new(text)
            .wrap(Wrap { trim: true })
            .block(Block::bordered().title(title)),
        r,
    );
}

#[cfg(test)]
mod tests {
    use ratatui::{Terminal, backend::TestBackend};

    use super::*;
    use crate::{status::RoomInfo, tokens::tempdir};

    fn press(app: &mut App, code: KeyCode) -> Option<Command> {
        app.key(KeyEvent::new(code, KeyModifiers::NONE))
    }

    fn app(names: &[&str]) -> App {
        let mut a = App {
            can_add: true,
            ..App::default()
        };
        a.set_invites(names.iter().map(|n| n.to_string()).collect());
        a
    }

    fn screen(app: &mut App, log: &Log, w: u16, h: u16) -> String {
        let mut t = Terminal::new(TestBackend::new(w, h)).unwrap();
        t.draw(|f| draw(f, app, log)).unwrap();
        t.backend().to_string()
    }

    #[test]
    fn add_takes_only_a_valid_name() {
        let mut a = app(&[]);
        press(&mut a, KeyCode::Char('e'));
        assert_eq!(press(&mut a, KeyCode::Enter), None);
        for c in "aliQ".chars() {
            press(&mut a, KeyCode::Char(c));
        }
        assert_eq!(press(&mut a, KeyCode::Enter), None);
        press(&mut a, KeyCode::Backspace);
        assert_eq!(
            press(&mut a, KeyCode::Enter),
            Some(Command::Add("ali".into()))
        );
        assert_eq!(press(&mut a, KeyCode::Char('q')), Some(Command::Quit));
    }

    #[test]
    fn add_needs_a_public_address() {
        let mut a = app(&[]);
        a.can_add = false;
        press(&mut a, KeyCode::Char('e'));
        assert!(a.note.contains("--public"));
        assert_eq!(press(&mut a, KeyCode::Char('q')), Some(Command::Quit));
    }

    #[test]
    fn revoke_is_confirmed_for_the_selected_invite() {
        let mut a = app(&["ali", "veli"]);
        press(&mut a, KeyCode::Down);
        press(&mut a, KeyCode::Down);
        press(&mut a, KeyCode::Char('i'));
        // The list may change while the question is open.
        a.set_invites(vec!["ali".into(), "can".into(), "veli".into()]);
        assert_eq!(press(&mut a, KeyCode::Enter), None);
        assert_eq!(
            press(&mut a, KeyCode::Char('e')),
            Some(Command::Revoke("veli".into()))
        );
        press(&mut a, KeyCode::Char('i'));
        assert_eq!(press(&mut a, KeyCode::Char('h')), None);
        assert!(matches!(a.mode, Mode::Browse));
        a.set_invites(vec![]);
        press(&mut a, KeyCode::Char('i'));
        assert!(matches!(a.mode, Mode::Browse));
    }

    #[test]
    fn log_is_read_incrementally() {
        let p = tempdir().join("log");
        let day = "2026-12-10";
        let line = |day: &str, rest: &str| format!("{day}T14:02:07.204127Z  INFO event={rest}\n");
        let mut text = line(
            "2026-12-09",
            "create ip=203.0.113.7 token=ali receivers=1 per_ip=1",
        );
        text += &line(day, "create ip=203.0.113.7 token=ali receivers=1 per_ip=1");
        text += &line(day, "reject ip=192.0.2.9 token=- reason=token");
        text += "not an event\n2026-12-10T14:03:07.204127Z  INFO event=pa";
        std::fs::write(&p, &text).unwrap();
        let mut log = Log::new(p.clone());
        log.read(day).unwrap();
        assert_eq!((log.today.created, log.today.rejected), (1, 1));
        assert_eq!(log.events.len(), 3);
        assert_eq!(
            log.events[0],
            "12-10 14:02  ret: geçersiz davet    192.0.2.9"
        );

        text += "ir ip=198.51.100.4 token=ali\n";
        std::fs::write(&p, &text).unwrap();
        log.read(day).unwrap();
        assert_eq!(log.today.paired, 1);
        assert_eq!(log.events[0], "12-10 14:03  eşleşme  ali  198.51.100.4");

        std::fs::write(&p, line(day, "expire count=2")).unwrap();
        log.read(day).unwrap();
        assert_eq!(log.events.len(), 5);
        assert_eq!(log.today.created, 1);
        log.read("2026-12-11").unwrap();
        assert_eq!(log.today, Counts::default());
    }

    #[test]
    fn truncated_log_is_read_again_at_any_length() {
        let p = tempdir().join("log");
        let line = |sec: u8, rest: &str| format!("2026-12-10T14:02:{sec:02}Z  INFO event={rest}\n");
        let old = line(1, "expire count=1");
        std::fs::write(&p, &old).unwrap();
        let mut log = Log::new(p.clone());
        log.read("2026-12-10").unwrap();
        log.read("2026-12-10").unwrap();
        assert_eq!(log.events.len(), 1);

        let new = line(2, "expire count=2");
        assert_eq!(new.len(), old.len());
        std::fs::write(&p, &new).unwrap();
        log.read("2026-12-10").unwrap();
        assert_eq!(log.events.len(), 2);

        std::fs::write(&p, line(3, "expire count=3") + &line(4, "expire count=4")).unwrap();
        log.read("2026-12-10").unwrap();
        assert_eq!(log.events.len(), 4);
    }

    #[test]
    fn control_characters_are_not_displayed() {
        let (_, text) =
            describe("2026-12-10T14:02:07Z  WARN event=reload error=\u{1b}[2Jx\u{7}").unwrap();
        assert!(!text.contains(char::is_control), "{text:?}");
    }

    #[test]
    fn screen_shows_rooms_and_survives_small_terminals() {
        let mut a = app(&["ali"]);
        a.status = Ok(Status {
            listen: "[::]:7700".parse().unwrap(),
            uptime: Duration::from_secs(3 * 3600 + 12 * 60),
            connections: 2,
            rooms: vec![RoomInfo {
                token: "ali".into(),
                ip: "203.0.113.7".parse().unwrap(),
                admitted: 1,
                receivers: 3,
                per_ip: 1,
                age: Duration::from_secs(134),
            }],
        });
        let log = Log::new("/nonexistent".into());
        let s = screen(&mut a, &log, 80, 24);
        for part in ["3 sa 12 dk", "2 bağlantı", "203.0.113.7", "1/3", "02:14"] {
            assert!(s.contains(part), "{part}\n{s}");
        }
        a.mode = Mode::Add("x".into());
        for (w, h) in [(1, 1), (10, 3), (30, 8)] {
            screen(&mut a, &log, w, h);
        }
        a.status = Err("bağlantı yok".into());
        assert!(screen(&mut a, &log, 80, 24).contains("ulaşılamıyor: bağlantı yok"));
    }

    #[test]
    fn panel_refuses_another_users_directory() {
        assert!(check_user(&tempdir().join("tokens")).is_ok());
        if std::fs::metadata("/proc/self").unwrap().uid() != 0 {
            assert!(check_user(Path::new("/etc/tokens")).is_err());
        }
    }
}
