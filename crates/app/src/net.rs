use std::{
    fmt,
    net::{Ipv6Addr, SocketAddr, UdpSocket},
    sync::Arc,
    time::Duration,
};

use anyhow::Context;
use p2ps_proto::{
    ALPN_SERVER, ClientMsg, ErrorCode, MAX_MSG, PROTO_VERSION, PeerOffer, ServerMsg, client_config,
    filter_local, read_msg, write_msg,
};
use socket2::{Domain, Protocol, Socket, Type};

const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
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
                "Doğrudan bağlantı kurulamadı (iki taraf da katı NAT arkasında olabilir).",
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
    send: quinn::SendStream,
    recv: quinn::RecvStream,
}

pub struct PeerInfo {
    pub observed: SocketAddr,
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
    // connect() on UDP sends nothing; it only selects the outgoing interface.
    let ip = UdpSocket::bind("0.0.0.0:0")
        .and_then(|s| s.connect("192.0.2.1:9").and_then(|_| s.local_addr()))
        .map(|a| a.ip());
    ip.map(|ip| filter_local(vec![SocketAddr::new(ip, port)]))
        .unwrap_or_default()
}

/// Connects to the rendezvous server; without a token the session may only join a room.
pub async fn rendezvous_connect(
    ep: &quinn::Endpoint,
    server: &str,
    pin: [u8; 32],
    token: Option<[u8; 32]>,
) -> Result<Rendezvous, AppError> {
    let mut cfg = client_config(pin, ALPN_SERVER, None)?;
    let mut t = quinn::TransportConfig::default();
    t.keep_alive_interval(Some(KEEP_ALIVE));
    cfg.transport_config(Arc::new(t));
    let addrs: Vec<SocketAddr> = tokio::net::lookup_host(server)
        .await
        .with_context(|| server.to_string())?
        .collect();
    let mut last = anyhow::anyhow!("{server}: no address");
    for addr in addrs {
        let attempt = async { anyhow::Ok(ep.connect_with(cfg.clone(), addr, "p2ps")?.await?) };
        match tokio::time::timeout(CONNECT_TIMEOUT, attempt).await {
            Ok(Ok(conn)) => return hello(conn, token).await,
            Ok(Err(e)) => last = e,
            Err(_) => last = anyhow::anyhow!("{addr}: timeout"),
        }
    }
    Err(AppError::Io(last))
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
        ServerMsg::Welcome { source_url } => Ok(Rendezvous {
            conn,
            source_url,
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
