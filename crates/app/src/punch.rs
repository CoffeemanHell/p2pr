use std::{
    collections::HashMap,
    net::SocketAddr,
    sync::{Arc, Mutex},
    time::Duration,
};

use futures_util::{StreamExt, stream::FuturesUnordered};
use p2ps_proto::{
    ALPN_PEER, ClientFilter, Identity, Role, client_config, filter_local, peer_fingerprint,
    peer_transport, server_config, server_config_with, verify_peer_mac,
};
use tokio::sync::oneshot;

use crate::net::{AppError, PeerInfo};

pub const PUNCH_TIMEOUT: Duration = Duration::from_secs(15);
const REDIAL_PAUSE: Duration = Duration::from_millis(250);

/// The control stream the sender opens on the connection it chose.
pub type Ctl = (quinn::SendStream, quinn::RecvStream);

type Waiting = Arc<Mutex<HashMap<[u8; 32], oneshot::Sender<quinn::Connection>>>>;

/// The sender's listener: admits only receivers it is currently dialing, matched by certificate.
pub struct Inbound {
    ep: quinn::Endpoint,
    waiting: Waiting,
    task: tokio::task::JoinHandle<()>,
}

impl Inbound {
    pub fn listen(ep: &quinn::Endpoint, me: &Identity) -> anyhow::Result<Self> {
        let waiting = Waiting::default();
        let w = waiting.clone();
        let allow: ClientFilter = Arc::new(move |fp| w.lock().unwrap().contains_key(fp));
        let mut sc = server_config_with(me, ALPN_PEER, Some(allow))?;
        sc.transport_config(Arc::new(peer_transport()));
        ep.set_server_config(Some(sc));
        let (acc, w) = (ep.clone(), waiting.clone());
        let task = tokio::spawn(async move {
            while let Some(inc) = acc.accept().await {
                let w = w.clone();
                tokio::spawn(async move {
                    let Ok(conn) = inc.await else { return };
                    let tx = peer_fingerprint(&conn).and_then(|fp| w.lock().unwrap().remove(&fp));
                    if let Some(tx) = tx {
                        let _ = tx.send(conn);
                    }
                });
            }
        });
        Ok(Self {
            ep: ep.clone(),
            waiting,
            task,
        })
    }
}

impl Drop for Inbound {
    fn drop(&mut self) {
        self.ep.set_server_config(None);
        self.task.abort();
    }
}

struct Expected<'a>(&'a Inbound, [u8; 32]);

impl Drop for Expected<'_> {
    fn drop(&mut self) {
        self.0.waiting.lock().unwrap().remove(&self.1);
    }
}

fn checked(key: &[u8; 32], role: Role, peer: &PeerInfo) -> Result<Vec<SocketAddr>, AppError> {
    if !verify_peer_mac(key, role, &peer.offer.fp, &peer.offer.mac) {
        return Err(AppError::PeerAuth);
    }
    let mut candidates = Vec::new();
    let local = filter_local(peer.offer.local_addrs.clone());
    for a in peer.observed.iter().copied().chain(local) {
        if !candidates.contains(&a) {
            candidates.push(a);
        }
    }
    Ok(candidates)
}

fn dialer(me: &Identity, fp: [u8; 32]) -> Result<quinn::ClientConfig, AppError> {
    let mut cc = client_config(fp, ALPN_PEER, Some(me))?;
    cc.transport_config(Arc::new(peer_transport()));
    Ok(cc)
}

/// Sender side: dials the receiver while accepting its dial through `inbound`; the first
/// connection either way is the one used.
pub async fn dial_receiver(
    ep: &quinn::Endpoint,
    me: &Identity,
    key: &[u8; 32],
    peer: &PeerInfo,
    inbound: &Inbound,
) -> Result<quinn::Connection, AppError> {
    let candidates = checked(key, Role::Receiver, peer)?;
    let cc = dialer(me, peer.offer.fp)?;
    let (tx, rx) = oneshot::channel();
    inbound.waiting.lock().unwrap().insert(peer.offer.fp, tx);
    let _expected = Expected(inbound, peer.offer.fp);
    let inb = async {
        match rx.await {
            Ok(c) => c,
            Err(_) => std::future::pending().await,
        }
    };
    let first = async {
        tokio::select! {
            Some(c) = connect_any(ep, &cc, &candidates) => c,
            c = inb => c,
        }
    };
    tokio::time::timeout(PUNCH_TIMEOUT, first)
        .await
        .map_err(|_| AppError::NoDirect)
}

/// Receiver side: listens and dials at once; the sender picks one of the connections by opening
/// the control stream on it, and that connection is returned with the stream.
pub async fn reach_sender(
    ep: &quinn::Endpoint,
    me: &Identity,
    key: &[u8; 32],
    peer: &PeerInfo,
) -> Result<(quinn::Connection, Ctl), AppError> {
    let candidates = checked(key, Role::Sender, peer)?;
    let cc = dialer(me, peer.offer.fp)?;
    let mut sc = server_config(me, ALPN_PEER, Some(peer.offer.fp))?;
    sc.transport_config(Arc::new(peer_transport()));
    ep.set_server_config(Some(sc));
    let _listener = Listener(ep);
    tokio::time::timeout(PUNCH_TIMEOUT, chosen(ep, &cc, &candidates))
        .await
        .ok()
        .flatten()
        .ok_or(AppError::NoDirect)
}

struct Listener<'a>(&'a quinn::Endpoint);

impl Drop for Listener<'_> {
    fn drop(&mut self) {
        self.0.set_server_config(None);
    }
}

async fn chosen(
    ep: &quinn::Endpoint,
    cc: &quinn::ClientConfig,
    candidates: &[SocketAddr],
) -> Option<(quinn::Connection, Ctl)> {
    let mut dials: FuturesUnordered<_> = candidates
        .iter()
        .map(|a| async move {
            // The sender may reject us after our side of the handshake completes, until it has
            // learned of us from the server; only its control stream proves admission.
            loop {
                let c = dial(ep, cc, *a).await;
                if let Ok(s) = c.accept_bi().await {
                    return (c, s);
                }
                tokio::time::sleep(REDIAL_PAUSE).await;
            }
        })
        .collect();
    let mut handshakes = FuturesUnordered::new();
    let mut streams = FuturesUnordered::new();
    let ctl = |c: quinn::Connection| async move {
        let s = c.accept_bi().await.ok()?;
        Some((c, s))
    };
    loop {
        tokio::select! {
            inc = ep.accept() => handshakes.push(inc?.into_future()),
            Some(r) = handshakes.next(), if !handshakes.is_empty() => {
                if let Ok(c) = r {
                    streams.push(ctl(c));
                }
            }
            Some(r) = dials.next() => return Some(r),
            Some(r) = streams.next(), if !streams.is_empty() => {
                if r.is_some() {
                    return r;
                }
            }
        }
    }
}

async fn connect_any(
    ep: &quinn::Endpoint,
    cc: &quinn::ClientConfig,
    candidates: &[SocketAddr],
) -> Option<quinn::Connection> {
    let mut attempts: FuturesUnordered<_> = candidates.iter().map(|a| dial(ep, cc, *a)).collect();
    attempts.next().await
}

/// Dials `addr` until a handshake completes; callers bound it with `PUNCH_TIMEOUT`.
async fn dial(
    ep: &quinn::Endpoint,
    cc: &quinn::ClientConfig,
    addr: SocketAddr,
) -> quinn::Connection {
    loop {
        if let Ok(connecting) = ep.connect_with(cc.clone(), addr, "p2ps")
            && let Ok(conn) = connecting.await
        {
            return conn;
        }
        tokio::time::sleep(REDIAL_PAUSE).await;
    }
}
