pub mod config;
pub mod manifest;
pub mod net;
pub mod paths;
pub mod punch;
pub mod transfer;
pub mod ui;

use std::{
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    time::{Duration, Instant},
};

use p2ps_proto::{ErrorCode, Identity, Invite, PeerOffer, Role, RoomSecret, peer_mac};

pub use manifest::{Entry, build_manifest};
pub use net::{
    AppError, PeerInfo, Rendezvous, bind_endpoint, local_candidate, rendezvous_connect,
    rendezvous_create, rendezvous_join,
};
pub use punch::establish;
pub use transfer::{Ctrl, Progress, recv_files, send_files};

#[derive(Debug, Clone, PartialEq)]
pub enum Event {
    Preparing { done: u64, total: u64 },
    Source(String),
    Code(String),
    Waiting,
    Paired { peer: String },
    Connecting,
    Transfer(Progress),
    Done(Vec<PathBuf>),
    Failed(String),
}

/// Sets the flag when dropped, so blocking work stops once its async owner is aborted.
struct CancelOnDrop(Arc<AtomicBool>);

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Relaxed);
    }
}

struct Throttle(Mutex<Option<Instant>>);

impl Throttle {
    fn new() -> Self {
        Self(Mutex::new(None))
    }

    fn ready(&self, done: u64, total: u64) -> bool {
        let mut last = self.0.lock().unwrap();
        let now = Instant::now();
        if done >= total || last.is_none_or(|l| now - l >= PROGRESS_EVERY) {
            *last = Some(now);
            return true;
        }
        false
    }
}

const PROGRESS_EVERY: Duration = Duration::from_millis(100);

pub async fn send(invite: Invite, inputs: Vec<PathBuf>, ev: mpsc::Sender<Event>) {
    if let Err(e) = send_inner(invite, inputs, &ev).await {
        let _ = ev.send(Event::Failed(e.to_string()));
    }
}

pub async fn receive(invite: Invite, code: String, dest: PathBuf, ev: mpsc::Sender<Event>) {
    if let Err(e) = receive_inner(invite, code, dest, &ev).await {
        let _ = ev.send(Event::Failed(e.to_string()));
    }
}

fn offer(
    ep: &quinn::Endpoint,
    me: &Identity,
    key: &[u8; 32],
    role: Role,
) -> Result<PeerOffer, AppError> {
    let port = ep.local_addr().map_err(anyhow::Error::from)?.port();
    Ok(PeerOffer {
        fp: me.fp,
        mac: peer_mac(key, role, &me.fp),
        local_addrs: local_candidate(port),
    })
}

async fn send_inner(
    invite: Invite,
    inputs: Vec<PathBuf>,
    ev: &mpsc::Sender<Event>,
) -> Result<(), AppError> {
    let pev = ev.clone();
    let throttle = Throttle::new();
    let cancel = CancelOnDrop(Arc::new(AtomicBool::new(false)));
    let flag = cancel.0.clone();
    let (entries, sources) = tokio::task::spawn_blocking(move || {
        build_manifest(&inputs, &flag, |done, total| {
            if throttle.ready(done, total) {
                let _ = pev.send(Event::Preparing { done, total });
            }
        })
    })
    .await
    .map_err(anyhow::Error::from)??;
    let secret = RoomSecret::random();
    let key = secret.key();
    let ep = bind_endpoint()?;
    let me = Identity::generate()?;
    let rv = rendezvous_connect(&ep, &invite).await?;
    let _ = ev.send(Event::Source(rv.source_url.clone()));
    let my_offer = offer(&ep, &me, &key, Role::Sender)?;
    let peer = rendezvous_create(rv, secret.room_id(), my_offer, || {
        let _ = ev.send(Event::Code(secret.to_code()));
        let _ = ev.send(Event::Waiting);
    })
    .await?;
    let _ = ev.send(Event::Paired {
        peer: peer.name.clone(),
    });
    let _ = ev.send(Event::Connecting);
    let conn = establish(&ep, Role::Sender, &me, &key, &peer).await?;
    let throttle = Throttle::new();
    send_files(&conn, &entries, &sources, |p| {
        if throttle.ready(p.done, p.total) {
            let _ = ev.send(Event::Transfer(p));
        }
    })
    .await?;
    let _ = ev.send(Event::Done(sources));
    ep.wait_idle().await;
    Ok(())
}

async fn receive_inner(
    invite: Invite,
    code: String,
    dest: PathBuf,
    ev: &mpsc::Sender<Event>,
) -> Result<(), AppError> {
    let secret = RoomSecret::parse_code(&code).ok_or(AppError::Server(ErrorCode::NoRoom))?;
    let key = secret.key();
    std::fs::create_dir_all(&dest).map_err(anyhow::Error::from)?;
    let ep = bind_endpoint()?;
    let me = Identity::generate()?;
    let rv = rendezvous_connect(&ep, &invite).await?;
    let _ = ev.send(Event::Source(rv.source_url.clone()));
    let my_offer = offer(&ep, &me, &key, Role::Receiver)?;
    let peer = rendezvous_join(rv, secret.room_id(), my_offer).await?;
    let _ = ev.send(Event::Paired {
        peer: peer.name.clone(),
    });
    let _ = ev.send(Event::Connecting);
    let conn = establish(&ep, Role::Receiver, &me, &key, &peer).await?;
    let throttle = Throttle::new();
    let finals = recv_files(&conn, &dest, |p| {
        if throttle.ready(p.done, p.total) {
            let _ = ev.send(Event::Transfer(p));
        }
    })
    .await?;
    let _ = ev.send(Event::Done(finals));
    Ok(())
}
