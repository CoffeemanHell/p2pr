use std::{
    net::{IpAddr, SocketAddr},
    path::PathBuf,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use anyhow::{Context, bail};
use futures_util::{Stream, StreamExt};
use p2ps_proto::{
    ALPN_SERVER, ClientMsg, ErrorCode, MAX_MSG, PROTO_VERSION, PeerOffer, ServerMsg, canonical,
    filter_local, read_msg, server_config, write_msg,
};
use quinn::{Connection, Incoming, RecvStream, SendStream};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot};
use tracing::info;

use crate::{
    cert::load_or_create_identity,
    limits::Limits,
    rooms::{Pairing, Rooms},
    tokens::TokenStore,
};

const MAX_CONNS: usize = 500;
const HELLO_TIMEOUT: Duration = Duration::from_secs(5);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);
const BYTE_BUDGET: usize = 16 * 1024;
const GC_EVERY: Duration = Duration::from_secs(30);

pub struct ServerConfig {
    pub listen: SocketAddr,
    pub state_dir: PathBuf,
    pub tokens: PathBuf,
    pub source_url: String,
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
    conns: Arc<Semaphore>,
}

pub async fn run(cfg: ServerConfig, reload: impl Stream<Item = ()> + Unpin) -> anyhow::Result<()> {
    let (ep, state) = start(cfg)?;
    info!("event=start addr={}", ep.local_addr()?);
    serve(ep, state, reload).await;
    Ok(())
}

pub async fn spawn_for_test(
    cfg: ServerConfig,
) -> anyhow::Result<(SocketAddr, [u8; 32], ReloadHandle)> {
    let pin = load_or_create_identity(&cfg.state_dir)?.fp;
    let (ep, state) = start(cfg)?;
    let addr = ep.local_addr()?;
    let (tx, rx) = mpsc::unbounded_channel();
    let reload =
        futures_util::stream::unfold(rx, |mut rx| async { rx.recv().await.map(|v| (v, rx)) });
    tokio::spawn(serve(ep, state, Box::pin(reload)));
    Ok((addr, pin, ReloadHandle(tx)))
}

fn start(cfg: ServerConfig) -> anyhow::Result<(quinn::Endpoint, Arc<State>)> {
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
    let state = Arc::new(State {
        tokens_path: cfg.tokens,
        tokens: Mutex::new(tokens),
        rooms: Mutex::new(Rooms::default()),
        limits: Mutex::new(Limits::default()),
        source_url: cfg.source_url,
        conns: Arc::new(Semaphore::new(MAX_CONNS)),
    });
    Ok((ep, state))
}

async fn serve(ep: quinn::Endpoint, state: Arc<State>, mut reload: impl Stream<Item = ()> + Unpin) {
    let mut gc = tokio::time::interval(GC_EVERY);
    loop {
        tokio::select! {
            inc = ep.accept() => match inc {
                Some(inc) => admit(&state, inc),
                None => break,
            },
            Some(()) = reload.next() => reload_tokens(&state),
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
    if !state.limits.lock().unwrap().begin_unauth(ip) {
        inc.refuse();
        return;
    }
    let state = state.clone();
    tokio::spawn(async move {
        let mut guard = Unauth {
            state: state.clone(),
            ip,
            active: true,
        };
        if let Err(e) = handle(&state, inc, &mut guard, permit).await {
            tracing::debug!("event=drop ip={ip} reason={e}");
        }
    });
}

fn reload_tokens(state: &State) {
    match TokenStore::load(&state.tokens_path) {
        Ok(new) => {
            let mut tokens = state.tokens.lock().unwrap();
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
        }
        Err(e) => tracing::warn!("event=reload error={e:#}"),
    }
}

fn authorize(tokens: &TokenStore, token: &[u8; 32], send: bool) -> Option<String> {
    let (name, role) = tokens.lookup(token)?;
    let ok = if send {
        role.can_send()
    } else {
        role.can_recv()
    };
    ok.then(|| name.to_string())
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
    active: bool,
}

impl Unauth {
    fn end(&mut self) {
        if std::mem::take(&mut self.active) {
            self.state.limits.lock().unwrap().end_unauth(self.ip);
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
    let found = state
        .tokens
        .lock()
        .unwrap()
        .lookup(&token)
        .map(|(n, _)| n.to_string());
    let Some(name) = found else {
        state
            .limits
            .lock()
            .unwrap()
            .note_failed_hello(ip, Instant::now());
        info!("event=reject ip={ip} token=- reason=token");
        return io.write(&ServerMsg::Error(ErrorCode::Denied)).await;
    };
    guard.end();
    io.write(&ServerMsg::Welcome {
        source_url: state.source_url.clone(),
    })
    .await?;
    let req = tokio::time::timeout(REQUEST_TIMEOUT, io.read())
        .await
        .context("request timeout")??;
    let observed = canonical(conn.remote_address());
    match req {
        ClientMsg::Create { room, offer } => {
            create(state, conn, io, ip, &token, room, observed, offer).await
        }
        ClientMsg::Join { room, offer } => join(state, io, ip, &token, room, observed, offer).await,
        ClientMsg::Hello { .. } => {
            info!("event=reject ip={ip} token={name} reason=request");
            io.write(&ServerMsg::Error(ErrorCode::Denied)).await
        }
    }
}

fn deny_role(ip: IpAddr) -> ErrorCode {
    info!("event=reject ip={ip} token=- reason=role");
    ErrorCode::Denied
}

#[allow(clippy::too_many_arguments)]
async fn create(
    state: &State,
    conn: &Connection,
    io: &mut Io,
    ip: IpAddr,
    token: &[u8; 32],
    room: [u8; 32],
    observed: SocketAddr,
    mut offer: PeerOffer,
) -> anyhow::Result<()> {
    let now = Instant::now();
    offer.local_addrs = filter_local(offer.local_addrs);
    let (tx, rx) = oneshot::channel();
    let created = {
        let tokens = state.tokens.lock().unwrap();
        match authorize(&tokens, token, true) {
            None => Err(deny_role(ip)),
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
                    .create(room, &name, owner, observed, offer, tx, now);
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
    info!("event=create ip={ip} token={name}");
    io.write(&ServerMsg::Waiting).await?;
    let peer = tokio::select! {
        p = rx => p.ok(),
        _ = conn.closed() => None,
    };
    let Some((observed, offer, peer_name)) = peer else {
        bail!("room closed");
    };
    io.write(&ServerMsg::Peer {
        observed,
        offer,
        peer_name,
    })
    .await
}

enum Joined {
    Paired(String, Pairing),
    Failed(Option<String>, ErrorCode),
}

async fn join(
    state: &State,
    io: &mut Io,
    ip: IpAddr,
    token: &[u8; 32],
    room: [u8; 32],
    observed: SocketAddr,
    mut offer: PeerOffer,
) -> anyhow::Result<()> {
    offer.local_addrs = filter_local(offer.local_addrs);
    let now = Instant::now();
    let outcome = {
        let tokens = state.tokens.lock().unwrap();
        match authorize(&tokens, token, false) {
            None => Joined::Failed(None, deny_role(ip)),
            Some(name) => {
                let mut limits = state.limits.lock().unwrap();
                if limits.join_blocked(&name, now) {
                    Joined::Failed(Some(name), ErrorCode::RateLimited)
                } else {
                    let found = state.rooms.lock().unwrap().join(&room, now);
                    let delivered = found.and_then(|(pairing, notify)| {
                        notify
                            .send((observed, offer, name.clone()))
                            .ok()
                            .map(|_| pairing)
                    });
                    match delivered {
                        Some(p) => Joined::Paired(name, p),
                        None => {
                            let code = if limits.note_failed_join(&name, now) {
                                ErrorCode::NoRoom
                            } else {
                                ErrorCode::RateLimited
                            };
                            Joined::Failed(Some(name), code)
                        }
                    }
                }
            }
        }
    };
    match outcome {
        Joined::Failed(name, code) => {
            if let Some(name) = name {
                info!("event=reject ip={ip} token={name} reason={code:?}");
            }
            io.write(&ServerMsg::Error(code)).await
        }
        Joined::Paired(name, pairing) => {
            info!(
                "event=pair ip={ip} token={name} peer={}",
                pairing.sender_token
            );
            io.write(&ServerMsg::Peer {
                observed: pairing.sender_observed,
                offer: pairing.sender_offer,
                peer_name: pairing.sender_token,
            })
            .await
        }
    }
}
