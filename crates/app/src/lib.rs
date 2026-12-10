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

use p2ps_proto::{Identity, Invite, PeerOffer, Role, RoomSecret, Ticket, peer_mac};

pub use manifest::{Entry, build_manifest};
pub use net::{
    AppError, PeerInfo, Rendezvous, Room, bind_endpoint, local_candidate, rendezvous_connect,
    rendezvous_create, rendezvous_join,
};
pub use punch::{Ctl, Inbound, dial_receiver, reach_sender};
pub use transfer::{Ctrl, Progress, recv_files, recv_files_on, send_files};

/// `peer` numbers the other sides of a job in join order; a receive job has only peer 0.
#[derive(Debug, Clone, PartialEq)]
pub enum Event {
    Preparing { done: u64, total: u64 },
    Source(String),
    Code(String),
    Waiting,
    Paired { peer: usize, name: String },
    Connecting(usize),
    Transfer(usize, Progress),
    PeerDone(usize),
    PeerFailed(usize, String),
    Done(Vec<PathBuf>),
    Failed(String),
}

/// How many receivers a room admits in total and from one address group.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Capacity {
    pub receivers: u8,
    pub per_ip: u8,
}

impl Default for Capacity {
    fn default() -> Self {
        Self {
            receivers: 1,
            per_ip: 1,
        }
    }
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

/// `finish` closes the room to new receivers; transfers already started run to their end.
pub async fn send(
    invite: Invite,
    inputs: Vec<PathBuf>,
    capacity: Capacity,
    finish: Arc<tokio::sync::Notify>,
    ev: mpsc::Sender<Event>,
) {
    if let Err(e) = send_inner(invite, inputs, capacity, &finish, &ev).await {
        let _ = ev.send(Event::Failed(e.to_string()));
    }
}

pub async fn receive(ticket: Ticket, dest: PathBuf, ev: mpsc::Sender<Event>) {
    if let Err(e) = receive_inner(ticket, dest, &ev).await {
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

struct Batch {
    entries: Vec<Entry>,
    sources: Vec<PathBuf>,
}

async fn send_inner(
    invite: Invite,
    inputs: Vec<PathBuf>,
    capacity: Capacity,
    finish: &tokio::sync::Notify,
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
    let batch = Arc::new(Batch { entries, sources });
    let secret = RoomSecret::random();
    let key = secret.key();
    let ep = bind_endpoint()?;
    let me = Arc::new(Identity::generate()?);
    let rv = rendezvous_connect(&ep, &invite.server, invite.pin, Some(invite.token)).await?;
    let _ = ev.send(Event::Source(rv.source_url.clone()));
    let my_offer = offer(&ep, &me, &key, Role::Sender)?;
    let mut room = rendezvous_create(
        rv,
        secret.room_id(),
        my_offer,
        capacity.receivers,
        capacity.per_ip,
    )
    .await?;
    let ticket = Ticket {
        server: invite.server,
        pin: invite.pin,
        secret: secret.0,
        sender: me.fp,
    };
    let _ = ev.send(Event::Code(ticket.encode()));
    let _ = ev.send(Event::Waiting);
    let inbound = Arc::new(Inbound::listen(&ep, &me)?);
    let mut tasks = tokio::task::JoinSet::new();
    let mut room_err = None;
    // A lost server connection only ends the wait for more receivers; started transfers go on.
    for idx in 0.. {
        let next = tokio::select! {
            p = room.next_peer() => p,
            () = finish.notified() => break,
        };
        let peer = match next {
            Ok(Some(p)) => p,
            Ok(None) => break,
            Err(e) => {
                room_err = Some(e);
                break;
            }
        };
        let (ep, me, batch, ev, inbound) = (
            ep.clone(),
            me.clone(),
            batch.clone(),
            ev.clone(),
            inbound.clone(),
        );
        tasks.spawn(async move {
            let _ = ev.send(Event::Paired {
                peer: idx,
                name: peer.name.clone(),
            });
            let _ = ev.send(Event::Connecting(idx));
            let r = serve_peer(&ep, &me, &key, &peer, &inbound, &batch, idx, &ev).await;
            let _ = ev.send(match &r {
                Ok(()) => Event::PeerDone(idx),
                Err(e) => Event::PeerFailed(idx, e.to_string()),
            });
            r
        });
    }
    drop(room);
    let mut ok = false;
    let mut last = None;
    while let Some(r) = tasks.join_next().await {
        match r {
            Ok(Ok(())) => ok = true,
            Ok(Err(e)) => last = Some(e),
            Err(e) => last = Some(anyhow::Error::from(e).into()),
        }
    }
    match (ok, last) {
        (true, _) => {
            let _ = ev.send(Event::Done(batch.sources.clone()));
            ep.wait_idle().await;
            Ok(())
        }
        (false, Some(e)) => Err(e),
        (false, None) => {
            Err(room_err.unwrap_or_else(|| anyhow::anyhow!("Kimse katılmadı.").into()))
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn serve_peer(
    ep: &quinn::Endpoint,
    me: &Identity,
    key: &[u8; 32],
    peer: &PeerInfo,
    inbound: &Inbound,
    batch: &Batch,
    idx: usize,
    ev: &mpsc::Sender<Event>,
) -> Result<(), AppError> {
    let conn = dial_receiver(ep, me, key, peer, inbound).await?;
    let throttle = Throttle::new();
    send_files(&conn, &batch.entries, &batch.sources, |p| {
        if throttle.ready(p.done, p.total) {
            let _ = ev.send(Event::Transfer(idx, p));
        }
    })
    .await?;
    Ok(())
}

async fn receive_inner(
    ticket: Ticket,
    dest: PathBuf,
    ev: &mpsc::Sender<Event>,
) -> Result<(), AppError> {
    let secret = RoomSecret(ticket.secret);
    let key = secret.key();
    tokio::fs::create_dir_all(&dest)
        .await
        .map_err(anyhow::Error::from)?;
    let ep = bind_endpoint()?;
    let me = Identity::generate()?;
    let rv = rendezvous_connect(&ep, &ticket.server, ticket.pin, None).await?;
    let _ = ev.send(Event::Source(rv.source_url.clone()));
    let my_offer = offer(&ep, &me, &key, Role::Receiver)?;
    let peer = rendezvous_join(rv, secret.room_id(), my_offer).await?;
    if peer.offer.fp != ticket.sender {
        return Err(AppError::PeerAuth);
    }
    let _ = ev.send(Event::Paired {
        peer: 0,
        name: peer.name.clone(),
    });
    let _ = ev.send(Event::Connecting(0));
    let (conn, ctl) = reach_sender(&ep, &me, &key, &peer).await?;
    let throttle = Throttle::new();
    let finals = recv_files_on(&conn, ctl, &dest, |p| {
        if throttle.ready(p.done, p.total) {
            let _ = ev.send(Event::Transfer(0, p));
        }
    })
    .await?;
    let _ = ev.send(Event::Done(finals));
    Ok(())
}
