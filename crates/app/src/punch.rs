use std::{net::SocketAddr, sync::Arc, time::Duration};

use futures_util::{StreamExt, stream::FuturesUnordered};
use p2ps_proto::{
    ALPN_PEER, Identity, Role, client_config, filter_local, peer_transport, server_config,
    verify_peer_mac,
};

use crate::net::{AppError, PeerInfo};

pub const PUNCH_TIMEOUT: Duration = Duration::from_secs(15);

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
        Role::Sender => {
            let mut sc = server_config(me, ALPN_PEER, Some(fp))?;
            sc.transport_config(Arc::new(peer_transport()));
            ep.set_server_config(Some(sc));
            let r = tokio::time::timeout(PUNCH_TIMEOUT, accept(ep, &cc, &candidates)).await;
            ep.set_server_config(None);
            r
        }
        Role::Receiver => {
            tokio::time::timeout(PUNCH_TIMEOUT, connect_any(ep, &cc, &candidates)).await
        }
    };
    result.ok().flatten().ok_or(AppError::NoDirect)
}

async fn accept(
    ep: &quinn::Endpoint,
    cc: &quinn::ClientConfig,
    candidates: &[SocketAddr],
) -> Option<quinn::Connection> {
    // Outgoing attempts only open our NAT toward the receiver; their result is irrelevant.
    let punches: Vec<_> = candidates
        .iter()
        .filter_map(|a| ep.connect_with(cc.clone(), *a, "p2ps").ok())
        .map(|c| tokio::spawn(async move { drop(c.await) }))
        .collect();
    let conn = loop {
        let inc = ep.accept().await?;
        if let Ok(conn) = inc.await {
            break conn;
        }
    };
    punches.iter().for_each(|p| p.abort());
    Some(conn)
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
