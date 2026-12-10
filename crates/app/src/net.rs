use std::{
    fmt,
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, UdpSocket},
    sync::Arc,
    time::Duration,
};

use anyhow::Context;
use p2ps_proto::{
    ALPN_SERVER, ClientMsg, ErrorCode, MAX_MSG, Observed, PROTO_VERSION, PeerOffer, ServerMsg,
    client_config, filter_local, read_msg, write_msg,
};
use socket2::{Domain, Protocol, Socket, Type};

const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// Must stay well below the time the server waits for a request.
const PROBE_TIMEOUT: Duration = Duration::from_secs(2);
const SOCKET_BUFFER: usize = 8 << 20;
const KEEP_ALIVE: Duration = Duration::from_secs(10);

#[derive(Debug)]
pub enum AppError {
    Server(ErrorCode),
    NoDirect,
    PeerAuth,
    Io(anyhow::Error),
}

impl fmt::Display for AppError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Server(code) => f.write_str(code.user_text()),
            Self::NoDirect => f.write_str(
                "Doğrudan bağlantı kurulamadı (taraflardan biri katı NAT arkasında olabilir).",
            ),
            Self::PeerAuth => f.write_str("Karşı taraf doğrulanamadı."),
            Self::Io(e) => write!(f, "{e:#}"),
        }
    }
}

impl std::error::Error for AppError {}

impl From<anyhow::Error> for AppError {
    fn from(e: anyhow::Error) -> Self {
        Self::Io(e)
    }
}

const RMEM_WANTED: u64 = 7_340_032;

pub fn rmem_hint() -> Option<&'static str> {
    let v: u64 = std::fs::read_to_string("/proc/sys/net/core/rmem_max")
        .ok()?
        .trim()
        .parse()
        .ok()?;
    (v < RMEM_WANTED).then_some(
        "Hız sınırlı olabilir: sudo sysctl -w net.core.rmem_max=7340032 net.core.wmem_max=7340032",
    )
}

pub struct Rendezvous {
    pub conn: quinn::Connection,
    pub source_url: String,
    observed: Observed,
    send: quinn::SendStream,
    recv: quinn::RecvStream,
}

pub struct PeerInfo {
    pub observed: Vec<SocketAddr>,
    pub offer: PeerOffer,
    pub name: String,
}

pub fn bind_endpoint() -> anyhow::Result<quinn::Endpoint> {
    let socket = dual_stack().or_else(|_| {
        let s = Socket::new(Domain::IPV4, Type::DGRAM, Some(Protocol::UDP))?;
        s.bind(&SocketAddr::from(([0, 0, 0, 0], 0)).into())?;
        Ok::<_, std::io::Error>(s)
    })?;
    let _ = socket.set_recv_buffer_size(SOCKET_BUFFER);
    let _ = socket.set_send_buffer_size(SOCKET_BUFFER);
    let runtime = quinn::default_runtime().context("no async runtime")?;
    Ok(quinn::Endpoint::new(
        quinn::EndpointConfig::default(),
        None,
        socket.into(),
        runtime,
    )?)
}

fn dual_stack() -> std::io::Result<Socket> {
    let s = Socket::new(Domain::IPV6, Type::DGRAM, Some(Protocol::UDP))?;
    s.set_only_v6(false)?;
    s.bind(&SocketAddr::from((Ipv6Addr::UNSPECIFIED, 0)).into())?;
    Ok(s)
}

pub fn local_candidate(port: u16) -> Vec<SocketAddr> {
    source_ip(([192, 0, 2, 1], 9).into())
        .map(|ip| filter_local(vec![SocketAddr::new(ip, port)]))
        .unwrap_or_default()
}

/// Connects to the rendezvous server; without a token the session may only join a room.
pub async fn rendezvous_connect(
    ep: &quinn::Endpoint,
    server: &str,
    pin: [u8; 32],
    token: Option<[u8; 32]>,
) -> Result<Rendezvous, AppError> {
    let addrs = tokio::net::lookup_host(server)
        .await
        .with_context(|| server.to_string())?
        .collect();
    connect_any(ep, server, addrs, pin, token).await
}

/// The session runs over IPv4 when possible, because its keep-alive holds the NAT mapping open;
/// the IPv6 address is learned from a second, short connection.
async fn connect_any(
    ep: &quinn::Endpoint,
    server: &str,
    mut addrs: Vec<SocketAddr>,
    pin: [u8; 32],
    token: Option<[u8; 32]>,
) -> Result<Rendezvous, AppError> {
    addrs.sort_by_key(|a| (!has_route(a), a.is_ipv6()));
    let mut cfg = client_config(pin, ALPN_SERVER, None)?;
    let mut t = quinn::TransportConfig::default();
    t.keep_alive_interval(Some(KEEP_ALIVE));
    cfg.transport_config(Arc::new(t));
    let connect = async |addr| anyhow::Ok(ep.connect_with(cfg.clone(), addr, "p2ps")?.await?);
    let session = async {
        let mut last = anyhow::anyhow!("{server}: no address");
        for &addr in &addrs {
            match tokio::time::timeout(CONNECT_TIMEOUT, connect(addr)).await {
                Ok(Ok(conn)) => return hello(conn, token).await,
                Ok(Err(e)) => last = e,
                Err(_) => last = anyhow::anyhow!("{addr}: timeout"),
            }
        }
        Err(AppError::Io(last))
    };
    let v6 = addrs.iter().find(|a| a.is_ipv6() && has_route(a));
    let probe = async {
        let addr = *v6.filter(|_| addrs[0].is_ipv4())?;
        let seen = async { hello(connect(addr).await?, None).await };
        let rv = tokio::time::timeout(PROBE_TIMEOUT, seen).await.ok()?.ok()?;
        rv.conn.close(0u32.into(), b"");
        Some(rv.observed)
    };
    let (session, also) = tokio::join!(session, probe);
    let mut rv = session?;
    if let Some(o) = also {
        write_msg(&mut rv.send, &ClientMsg::Also(o), MAX_MSG).await?;
    }
    Ok(rv)
}

fn has_route(addr: &SocketAddr) -> bool {
    source_ip(*addr).is_ok()
}

/// The local address used to reach `to`; connect() on UDP sends nothing.
fn source_ip(to: SocketAddr) -> std::io::Result<IpAddr> {
    let any: IpAddr = match to {
        SocketAddr::V4(_) => Ipv4Addr::UNSPECIFIED.into(),
        SocketAddr::V6(_) => Ipv6Addr::UNSPECIFIED.into(),
    };
    let s = UdpSocket::bind((any, 0))?;
    s.connect(to)?;
    Ok(s.local_addr()?.ip())
}

async fn hello(conn: quinn::Connection, token: Option<[u8; 32]>) -> Result<Rendezvous, AppError> {
    let (mut send, mut recv) = conn.open_bi().await.context("open stream")?;
    write_msg(
        &mut send,
        &ClientMsg::Hello {
            version: PROTO_VERSION,
            token,
        },
        MAX_MSG,
    )
    .await?;
    match read(&mut recv).await? {
        ServerMsg::Welcome {
            source_url,
            observed,
        } => Ok(Rendezvous {
            conn,
            source_url,
            observed,
            send,
            recv,
        }),
        other => Err(unexpected(other)),
    }
}

async fn read(recv: &mut quinn::RecvStream) -> Result<ServerMsg, AppError> {
    Ok(read_msg(recv, MAX_MSG).await.context("server closed")?.0)
}

fn unexpected(m: ServerMsg) -> AppError {
    match m {
        ServerMsg::Error(code) => AppError::Server(code),
        other => AppError::Io(anyhow::anyhow!("unexpected server message: {other:?}")),
    }
}

fn peer(m: ServerMsg) -> Result<PeerInfo, AppError> {
    match m {
        ServerMsg::Peer {
            observed,
            offer,
            peer_name,
        } => Ok(PeerInfo {
            observed,
            offer,
            name: peer_name,
        }),
        other => Err(unexpected(other)),
    }
}

/// An open room on the server; yields each receiver that joins until the room closes.
pub struct Room(Rendezvous);

impl Room {
    pub async fn next_peer(&mut self) -> Result<Option<PeerInfo>, AppError> {
        match read(&mut self.0.recv).await? {
            ServerMsg::Closed => Ok(None),
            m => peer(m).map(Some),
        }
    }
}

impl Drop for Room {
    fn drop(&mut self) {
        self.0.conn.close(0u32.into(), b"");
    }
}

pub async fn rendezvous_create(
    mut rv: Rendezvous,
    room: [u8; 32],
    offer: PeerOffer,
    receivers: u8,
    per_ip: u8,
) -> Result<Room, AppError> {
    let msg = ClientMsg::Create {
        room,
        offer,
        receivers,
        per_ip,
    };
    write_msg(&mut rv.send, &msg, MAX_MSG).await?;
    match read(&mut rv.recv).await? {
        ServerMsg::Waiting => Ok(Room(rv)),
        other => Err(unexpected(other)),
    }
}

pub async fn rendezvous_join(
    mut rv: Rendezvous,
    room: [u8; 32],
    offer: PeerOffer,
) -> Result<PeerInfo, AppError> {
    write_msg(&mut rv.send, &ClientMsg::Join { room, offer }, MAX_MSG).await?;
    let p = peer(read(&mut rv.recv).await?);
    rv.conn.close(0u32.into(), b"");
    p
}

#[cfg(all(test, not(windows)))]
mod tests {
    use p2ps_proto::{Identity, Role, RoomSecret, peer_mac};
    use p2ps_server::{ServerConfig, spawn_for_test, tokens::add_token};

    use super::*;
    use crate::punch::{Inbound, dial_receiver, reach_sender};

    #[tokio::test]
    async fn peers_meet_over_the_ip_version_the_session_did_not_use() {
        let dir = std::env::temp_dir().join(format!("p2ps-net-{:x}", rand_id()));
        std::fs::create_dir_all(&dir).unwrap();
        let tokens = dir.join("tokens");
        let token = add_token(&tokens, "ali").unwrap();
        let (addr, pin, _reload) = spawn_for_test(ServerConfig {
            listen: "[::]:0".parse().unwrap(),
            state_dir: dir.clone(),
            tokens,
            source_url: "x".into(),
            status: None,
        })
        .await
        .unwrap();
        let port = addr.port();
        let addrs: Vec<SocketAddr> = vec![
            (Ipv6Addr::LOCALHOST, port).into(),
            (Ipv4Addr::LOCALHOST, port).into(),
        ];
        let secret = RoomSecret::random();
        let key = secret.key();
        let side = |role| {
            let id = Identity::generate().unwrap();
            let offer = PeerOffer {
                fp: id.fp,
                mac: peer_mac(&key, role, &id.fp),
                local_addrs: vec![],
            };
            (bind_endpoint().unwrap(), id, offer)
        };
        let (s_ep, s_id, s_offer) = side(Role::Sender);
        let (r_ep, r_id, r_offer) = side(Role::Receiver);
        let s = connect_any(&s_ep, "test", addrs.clone(), pin, Some(token)).await;
        let room = rendezvous_create(s.unwrap(), secret.room_id(), s_offer, 1, 1).await;
        let r = connect_any(&r_ep, "test", addrs, pin, None).await;
        let mut s_peer = rendezvous_join(r.unwrap(), secret.room_id(), r_offer)
            .await
            .unwrap();
        let mut r_peer = room.unwrap().next_peer().await.unwrap().unwrap();
        for p in [&mut s_peer, &mut r_peer] {
            assert!(matches!(p.observed[..], [a, b] if a.is_ipv4() && b.is_ipv6()));
            p.observed[0] = "192.0.2.1:9".parse().unwrap();
        }
        let inbound = Inbound::listen(&s_ep, &s_id).unwrap();
        let send = async {
            let c = dial_receiver(&s_ep, &s_id, &key, &r_peer, &inbound).await?;
            let (mut tx, _rx) = c.open_bi().await.map_err(anyhow::Error::from)?;
            tx.write_all(b"x").await.map_err(anyhow::Error::from)?;
            c.closed().await;
            Ok::<_, AppError>(())
        };
        let recv = async {
            let (c, _ctl) = reach_sender(&r_ep, &r_id, &key, &s_peer).await?;
            assert!(
                c.path(quinn::PathId::ZERO)
                    .unwrap()
                    .remote_address()
                    .unwrap()
                    .ip()
                    .to_canonical()
                    .is_ipv6()
            );
            c.close(0u32.into(), b"");
            Ok::<_, AppError>(())
        };
        tokio::try_join!(send, recv).unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }

    fn rand_id() -> u64 {
        u64::from_be_bytes(RoomSecret::random().0[..8].try_into().unwrap())
    }
}
