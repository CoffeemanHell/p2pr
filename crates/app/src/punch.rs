use std::{net::SocketAddr, sync::Arc, time::Duration};

use futures_util::{StreamExt, stream::FuturesUnordered};
use p2ps_proto::{
    ALPN_PEER, Identity, Role, client_config, filter_local, peer_transport, server_config,
    verify_peer_mac,
};

use crate::net::{AppError, PeerInfo};

pub const PUNCH_TIMEOUT: Duration = Duration::from_secs(15);

/// The receiver listens (installing a peer listener on `ep` until return or cancellation) while
/// punching toward the sender; the sender only dials, so one sender endpoint can reach many receivers.
pub async fn establish(
    ep: &quinn::Endpoint,
    role: Role,
    me: &Identity,
    key: &[u8; 32],
    peer: &PeerInfo,
) -> Result<quinn::Connection, AppError> {
    let other = match role {
        Role::Sender => Role::Receiver,
        Role::Receiver => Role::Sender,
    };
    let fp = peer.offer.fp;
    if !verify_peer_mac(key, other, &fp, &peer.offer.mac) {
        return Err(AppError::PeerAuth);
    }
    let mut candidates = vec![peer.observed];
    for a in filter_local(peer.offer.local_addrs.clone()) {
        if !candidates.contains(&a) {
            candidates.push(a);
        }
    }
    let mut cc = client_config(fp, ALPN_PEER, Some(me))?;
    cc.transport_config(Arc::new(peer_transport()));
    let result = match role {
        Role::Receiver => {
            let mut sc = server_config(me, ALPN_PEER, Some(fp))?;
            sc.transport_config(Arc::new(peer_transport()));
            ep.set_server_config(Some(sc));
            let _listener = Listener(ep);
            tokio::time::timeout(PUNCH_TIMEOUT, accept(ep, &cc, &candidates)).await
        }
        Role::Sender => {
            tokio::time::timeout(PUNCH_TIMEOUT, connect_any(ep, &cc, &candidates)).await
        }
    };
    result.ok().flatten().ok_or(AppError::NoDirect)
}

struct Listener<'a>(&'a quinn::Endpoint);

impl Drop for Listener<'_> {
    fn drop(&mut self) {
        self.0.set_server_config(None);
    }
}

async fn accept(
    ep: &quinn::Endpoint,
    cc: &quinn::ClientConfig,
    candidates: &[SocketAddr],
) -> Option<quinn::Connection> {
    // Outgoing attempts only open our NAT toward the sender; their result is irrelevant.
    let mut punches: FuturesUnordered<_> = candidates
        .iter()
        .filter_map(|a| ep.connect_with(cc.clone(), *a, "p2ps").ok())
        .collect();
    let mut handshakes = FuturesUnordered::new();
    loop {
        tokio::select! {
            inc = ep.accept() => handshakes.push(inc?.into_future()),
            Some(r) = handshakes.next(), if !handshakes.is_empty() => {
                if let Ok(conn) = r {
                    return Some(conn);
                }
            }
            Some(_) = punches.next(), if !punches.is_empty() => {}
        }
    }
}

async fn connect_any(
    ep: &quinn::Endpoint,
    cc: &quinn::ClientConfig,
    candidates: &[SocketAddr],
) -> Option<quinn::Connection> {
    let mut attempts: FuturesUnordered<_> = candidates
        .iter()
        .filter_map(|a| ep.connect_with(cc.clone(), *a, "p2ps").ok())
        .collect();
    while let Some(r) = attempts.next().await {
        if let Ok(conn) = r {
            return Some(conn);
        }
    }
    None
}
