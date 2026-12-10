use std::{
    net::{IpAddr, SocketAddr},
    path::PathBuf,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use anyhow::{Context, bail};
use futures_util::{Stream, StreamExt};
use p2ps_proto::{
    ALPN_SERVER, ClientMsg, ErrorCode, MAX_MSG, MAX_RECEIVERS, Observed, PROTO_VERSION, PeerOffer,
    ServerMsg, canonical, filter_local, read_msg, server_config, write_msg,
};
use quinn::{Connection, Incoming, RecvStream, SendStream};
use ring::rand::{SecureRandom, SystemRandom};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc};
use tracing::info;

use crate::{
    cert::load_or_create_identity,
    limits::{Limits, limit_key},
    rooms::{Capacity, Rooms},
    tokens::TokenStore,
};

const MAX_CONNS: usize = 500;
const HELLO_TIMEOUT: Duration = Duration::from_secs(5);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);
/// An address proof is valid for one to two of these.
const PROOF_SLOT: Duration = Duration::from_secs(30);
const BYTE_BUDGET: usize = 16 * 1024;
const GC_EVERY: Duration = Duration::from_secs(30);

pub struct ServerConfig {
    pub listen: SocketAddr,
    pub state_dir: PathBuf,
    pub tokens: PathBuf,
    pub source_url: String,
    /// Where to open the control socket (Unix only).
    pub status: Option<PathBuf>,
}

pub struct ReloadHandle(mpsc::UnboundedSender<()>);

impl ReloadHandle {
    pub fn reload(&self) {
        let _ = self.0.send(());
    }
}

struct State {
    tokens_path: PathBuf,
    tokens: Mutex<TokenStore>,
    rooms: Mutex<Rooms>,
    limits: Mutex<Limits>,
    source_url: String,
    proof_key: [u8; 32],
    conns: Arc<Semaphore>,
    started: Instant,
}

impl State {
    fn proof_slot(&self) -> u64 {
        self.started.elapsed().as_secs() / PROOF_SLOT.as_secs()
    }
}

pub async fn run(cfg: ServerConfig, reload: impl Stream<Item = ()> + Unpin) -> anyhow::Result<()> {
    let (ep, state) = start(cfg).await?;
    info!("event=start addr={}", ep.local_addr()?);
    serve(ep, state, reload).await;
    Ok(())
}

pub async fn spawn_for_test(
    cfg: ServerConfig,
) -> anyhow::Result<(SocketAddr, [u8; 32], ReloadHandle)> {
    let pin = load_or_create_identity(&cfg.state_dir)?.fp;
    let (ep, state) = start(cfg).await?;
    let addr = ep.local_addr()?;
    let (tx, rx) = mpsc::unbounded_channel();
    let reload =
        futures_util::stream::unfold(rx, |mut rx| async { rx.recv().await.map(|v| (v, rx)) });
    tokio::spawn(serve(ep, state, Box::pin(reload)));
    Ok((addr, pin, ReloadHandle(tx)))
}

async fn start(cfg: ServerConfig) -> anyhow::Result<(quinn::Endpoint, Arc<State>)> {
    if cfg.source_url.is_empty() {
        bail!("--source-url is required");
    }
    let id = load_or_create_identity(&cfg.state_dir)?;
    let tokens = TokenStore::load(&cfg.tokens)?;
    let mut sc = server_config(&id, ALPN_SERVER, None)?;
    let mut t = quinn::TransportConfig::default();
    t.max_concurrent_bidi_streams(1u32.into())
        .max_concurrent_uni_streams(0u32.into())
        .max_idle_timeout(Some(Duration::from_secs(30).try_into()?))
        .datagram_receive_buffer_size(None);
    sc.transport_config(Arc::new(t));
    let ep =
        quinn::Endpoint::server(sc, cfg.listen).with_context(|| format!("bind {}", cfg.listen))?;
    let mut proof_key = [0; 32];
    SystemRandom::new()
        .fill(&mut proof_key)
        .map_err(|_| anyhow::anyhow!("no randomness"))?;
    let state = Arc::new(State {
        tokens_path: cfg.tokens,
        tokens: Mutex::new(tokens),
        rooms: Mutex::new(Rooms::default()),
        limits: Mutex::new(Limits::default()),
        source_url: cfg.source_url,
        proof_key,
        conns: Arc::new(Semaphore::new(MAX_CONNS)),
        started: Instant::now(),
    });
    #[cfg(unix)]
    if let Some(path) = cfg.status {
        open_status(&path, ep.local_addr()?, &state).await;
    }
    Ok((ep, state))
}

#[cfg(unix)]
async fn open_status(path: &std::path::Path, listen: SocketAddr, state: &Arc<State>) {
    use crate::status::{Reply, Request, Status, bind, serve};
    let socket = match bind(path).await {
        Ok(s) => s,
        Err(e) => return tracing::warn!("event=status error={e:#}"),
    };
    let state = state.clone();
    tokio::spawn(serve(socket, move |req| match req {
        Request::Status => Reply::Status(Status {
            listen,
            uptime: state.started.elapsed(),
            connections: MAX_CONNS - state.conns.available_permits(),
            rooms: state.rooms.lock().unwrap().list(Instant::now()),
        }),
        Request::Reload => Reply::Reload(reload_tokens(&state).map_err(|e| format!("{e:#}"))),
    }));
}

async fn serve(ep: quinn::Endpoint, state: Arc<State>, mut reload: impl Stream<Item = ()> + Unpin) {
    let mut gc = tokio::time::interval(GC_EVERY);
    loop {
        tokio::select! {
            inc = ep.accept() => match inc {
                Some(inc) => admit(&state, inc),
                None => break,
            },
            Some(()) = reload.next() => {
                let _ = reload_tokens(&state);
            }
            _ = gc.tick() => {
                let now = Instant::now();
                let n = state.rooms.lock().unwrap().expire(now);
                state.limits.lock().unwrap().gc(now);
                if n > 0 {
                    info!("event=expire count={n}");
                }
            }
        }
    }
}

fn admit(state: &Arc<State>, inc: Incoming) {
    if !inc.remote_address_validated() {
        let _ = inc.retry();
        return;
    }
    let ip = inc.remote_address().ip();
    if !state
        .limits
        .lock()
        .unwrap()
        .allow_handshake(ip, Instant::now())
    {
        inc.ignore();
        return;
    }
    let Ok(permit) = state.conns.clone().try_acquire_owned() else {
        inc.refuse();
        return;
    };
    let Some(slot) = state.limits.lock().unwrap().begin_unauth(ip) else {
        inc.refuse();
        return;
    };
    let state = state.clone();
    tokio::spawn(async move {
        let mut guard = Unauth {
            state: state.clone(),
            ip,
            slot,
            active: true,
        };
        if let Err(e) = handle(&state, inc, &mut guard, permit).await {
            tracing::debug!("event=drop ip={ip} reason={e}");
        }
    });
}

/// Returns the number of rooms closed because their token is gone.
fn reload_tokens(state: &State) -> anyhow::Result<usize> {
    // Locked before reading, so that an older file cannot replace a newer one.
    let mut tokens = state.tokens.lock().unwrap();
    match TokenStore::load(&state.tokens_path) {
        Ok(new) => {
            let n = state
                .rooms
                .lock()
                .unwrap()
                .retain_owners(|d| new.contains(d));
            *tokens = new;
            info!(
                "event=reload tokens={} revoked_rooms={n}",
                tokens.names().len()
            );
            Ok(n)
        }
        Err(e) => {
            tracing::warn!("event=reload error={e:#}");
            Err(e)
        }
    }
}

struct RoomGuard<'a> {
    state: &'a State,
    room: [u8; 32],
    id: u64,
}

impl Drop for RoomGuard<'_> {
    fn drop(&mut self) {
        self.state.rooms.lock().unwrap().cancel(&self.room, self.id);
    }
}

struct Unauth {
    state: Arc<State>,
    ip: IpAddr,
    slot: IpAddr,
    active: bool,
}

impl Unauth {
    fn end(&mut self) {
        if std::mem::take(&mut self.active) {
            self.state.limits.lock().unwrap().end_unauth(self.slot);
        }
    }
}

impl Drop for Unauth {
    fn drop(&mut self) {
        self.end();
    }
}

struct Io {
    send: SendStream,
    recv: RecvStream,
    used: usize,
}

impl Io {
    async fn read(&mut self) -> anyhow::Result<ClientMsg> {
        let (m, n) = read_msg(&mut self.recv, MAX_MSG).await?;
        self.spend(n)?;
        Ok(m)
    }

    async fn write(&mut self, m: &ServerMsg) -> anyhow::Result<()> {
        let n = write_msg(&mut self.send, m, MAX_MSG).await?;
        self.spend(n)
    }

    fn spend(&mut self, n: usize) -> anyhow::Result<()> {
        self.used += n;
        if self.used > BYTE_BUDGET {
            bail!("byte budget");
        }
        Ok(())
    }
}

async fn handle(
    state: &State,
    inc: Incoming,
    guard: &mut Unauth,
    _permit: OwnedSemaphorePermit,
) -> anyhow::Result<()> {
    let ip = guard.ip;
    let deadline = tokio::time::Instant::now() + HELLO_TIMEOUT;
    let hello = tokio::time::timeout_at(deadline, async {
        let conn = inc.await?;
        let (send, recv) = conn.accept_bi().await?;
        let mut io = Io {
            send,
            recv,
            used: 0,
        };
        let m = io.read().await?;
        Ok::<_, anyhow::Error>((conn, io, m))
    })
    .await;
    let (conn, mut io, hello) = match hello {
        Ok(r) => r?,
        Err(_) => bail!("hello timeout"),
    };
    let result = session(state, &conn, &mut io, guard, ip, hello).await;
    let _ = io.send.finish();
    let _ = tokio::time::timeout(Duration::from_secs(2), conn.closed()).await;
    conn.close(0u32.into(), b"");
    result
}

async fn session(
    state: &State,
    conn: &Connection,
    io: &mut Io,
    guard: &mut Unauth,
    ip: IpAddr,
    hello: ClientMsg,
) -> anyhow::Result<()> {
    let ClientMsg::Hello { version, token } = hello else {
        return io.write(&ServerMsg::Error(ErrorCode::Denied)).await;
    };
    if version != PROTO_VERSION {
        info!("event=reject ip={ip} token=- reason=version");
        return io.write(&ServerMsg::Error(ErrorCode::BadVersion)).await;
    }
    if let Some(token) = &token {
        let known = state.tokens.lock().unwrap().lookup(token).is_some();
        if !known {
            state
                .limits
                .lock()
                .unwrap()
                .note_failed_hello(ip, Instant::now());
            info!("event=reject ip={ip} token=- reason=token");
            return io.write(&ServerMsg::Error(ErrorCode::Denied)).await;
        }
        guard.end();
    }
    let addr = canonical(
        conn.path(quinn::PathId::ZERO)
            .ok_or_else(|| anyhow::anyhow!("path closed"))?
            .remote_address()?,
    );
    io.write(&ServerMsg::Welcome {
        source_url: state.source_url.clone(),
        observed: Observed {
            addr,
            proof: *proof(&state.proof_key, addr, state.proof_slot()).as_bytes(),
        },
    })
    .await?;
    let mut observed = vec![addr];
    let req = tokio::time::timeout(REQUEST_TIMEOUT, async {
        let mut req = io.read().await?;
        if let ClientMsg::Also(o) = req {
            if proven(&state.proof_key, &o, state.proof_slot()) {
                observed.push(o.addr);
            }
            req = io.read().await?;
        }
        anyhow::Ok(req)
    })
    .await
    .context("request timeout")??;
    match (req, token) {
        (
            ClientMsg::Create {
                room,
                offer,
                receivers,
                per_ip,
            },
            Some(token),
        ) if (1..=MAX_RECEIVERS).contains(&receivers) && (1..=receivers).contains(&per_ip) => {
            let capacity = Capacity { receivers, per_ip };
            create(state, conn, io, ip, &token, room, observed, offer, capacity).await
        }
        (ClientMsg::Join { room, offer }, _) => join(state, io, ip, room, observed, offer).await,
        _ => {
            info!("event=reject ip={ip} token=- reason=request");
            io.write(&ServerMsg::Error(ErrorCode::Denied)).await
        }
    }
}

/// Shows that the server saw a client at `addr`, so that nobody can send peers to a third party.
fn proof(key: &[u8; 32], addr: SocketAddr, slot: u64) -> blake3::Hash {
    blake3::keyed_hash(key, format!("{slot} {addr}").as_bytes())
}

/// Accepts proofs of the current and the previous slot, as `addr` may belong to someone else later.
fn proven(key: &[u8; 32], o: &Observed, slot: u64) -> bool {
    [slot, slot.saturating_sub(1)]
        .iter()
        .any(|s| proof(key, o.addr, *s) == o.proof)
}

#[allow(clippy::too_many_arguments)]
async fn create(
    state: &State,
    conn: &Connection,
    io: &mut Io,
    ip: IpAddr,
    token: &[u8; 32],
    room: [u8; 32],
    observed: Vec<SocketAddr>,
    mut offer: PeerOffer,
    capacity: Capacity,
) -> anyhow::Result<()> {
    let now = Instant::now();
    offer.local_addrs = filter_local(offer.local_addrs);
    let (tx, mut rx) = mpsc::unbounded_channel();
    let created = {
        let tokens = state.tokens.lock().unwrap();
        match tokens.lookup(token).map(str::to_string) {
            None => {
                info!("event=reject ip={ip} token=- reason=token");
                Err(ErrorCode::Denied)
            }
            Some(name) if !state.limits.lock().unwrap().allow_create(&name, now) => {
                info!("event=reject ip={ip} token={name} reason=rate");
                Err(ErrorCode::RateLimited)
            }
            Some(name) => {
                let owner = *blake3::hash(token).as_bytes();
                let r = state
                    .rooms
                    .lock()
                    .unwrap()
                    .create(room, &name, owner, observed, offer, capacity, tx, now);
                match r {
                    Ok(id) => Ok((name, id)),
                    Err(code) => {
                        info!("event=reject ip={ip} token={name} reason={code:?}");
                        Err(code)
                    }
                }
            }
        }
    };
    let (name, id) = match created {
        Ok(v) => v,
        Err(code) => return io.write(&ServerMsg::Error(code)).await,
    };
    let _guard = RoomGuard { state, room, id };
    info!(
        "event=create ip={ip} token={name} receivers={} per_ip={}",
        capacity.receivers, capacity.per_ip
    );
    io.write(&ServerMsg::Waiting).await?;
    loop {
        let peer = tokio::select! {
            p = rx.recv() => p,
            _ = conn.closed() => bail!("sender left"),
        };
        match peer {
            Some((observed, offer)) => {
                io.write(&ServerMsg::Peer {
                    observed,
                    offer,
                    peer_name: String::new(),
                })
                .await?
            }
            None => return io.write(&ServerMsg::Closed).await,
        }
    }
}

async fn join(
    state: &State,
    io: &mut Io,
    ip: IpAddr,
    room: [u8; 32],
    observed: Vec<SocketAddr>,
    mut offer: PeerOffer,
) -> anyhow::Result<()> {
    offer.local_addrs = filter_local(offer.local_addrs);
    let now = Instant::now();
    let outcome = {
        let mut limits = state.limits.lock().unwrap();
        if limits.join_blocked(ip, now) {
            Err(ErrorCode::RateLimited)
        } else {
            let r = state
                .rooms
                .lock()
                .unwrap()
                .join(&room, limit_key(ip), observed, offer, now);
            match r {
                Err(ErrorCode::NoRoom) if !limits.note_failed_join(ip, now) => {
                    Err(ErrorCode::RateLimited)
                }
                r => r,
            }
        }
    };
    match outcome {
        Err(code) => {
            info!("event=reject ip={ip} token=- reason={code:?}");
            io.write(&ServerMsg::Error(code)).await
        }
        Ok(pairing) => {
            info!("event=pair ip={ip} token={}", pairing.sender_token);
            io.write(&ServerMsg::Peer {
                observed: pairing.sender_observed,
                offer: pairing.sender_offer,
                peer_name: pairing.sender_token,
            })
            .await
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tokens::{add_token, revoke_token, tempdir};

    #[test]
    fn address_proof_expires() {
        let key = [1; 32];
        let addr = "203.0.113.9:443".parse().unwrap();
        let o = Observed {
            addr,
            proof: *proof(&key, addr, 5).as_bytes(),
        };
        assert!(proven(&key, &o, 5) && proven(&key, &o, 6));
        assert!(!proven(&key, &o, 7));
        assert!(!proven(&[2; 32], &o, 5));
    }

    #[test]
    fn waiting_reload_reads_the_latest_tokens() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        let dir = tempdir();
        let tokens = dir.join("tokens");
        let token = add_token(&tokens, "ali").unwrap();
        let (_ep, state) = rt
            .block_on(start(ServerConfig {
                listen: "127.0.0.1:0".parse().unwrap(),
                state_dir: dir,
                tokens: tokens.clone(),
                source_url: "x".into(),
                status: None,
            }))
            .unwrap();
        let held = state.tokens.lock().unwrap();
        std::thread::scope(|s| {
            s.spawn(|| reload_tokens(&state).unwrap());
            std::thread::sleep(Duration::from_millis(200));
            revoke_token(&tokens, "ali").unwrap();
            drop(held);
        });
        assert!(state.tokens.lock().unwrap().lookup(&token).is_none());
    }
}
