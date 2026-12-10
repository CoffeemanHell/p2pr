use std::{net::SocketAddr, path::PathBuf, time::Duration};

use p2ps_proto::{
    ALPN_SERVER, ClientMsg, ErrorCode, MAX_MSG, PROTO_VERSION, PeerOffer, RoomSecret, ServerMsg,
    client_config, read_msg, write_msg,
};
use p2ps_server::{
    ServerConfig, spawn_for_test,
    tokens::{add_token, revoke_token, to_hex},
};
use tokio::time::timeout;

struct Env {
    addr: SocketAddr,
    pin: [u8; 32],
    tokens: PathBuf,
    reload: p2ps_server::ReloadHandle,
    send_token: Option<[u8; 32]>,
}

const ANON: Option<[u8; 32]> = None;

fn tempdir() -> PathBuf {
    let d = std::env::temp_dir().join(format!("p2ps-srv-{}", to_hex(&RoomSecret::random().0)));
    std::fs::create_dir_all(&d).unwrap();
    d
}

async fn setup() -> Env {
    let d = tempdir();
    let tokens = d.join("tokens");
    let send_token = Some(add_token(&tokens, "ali").unwrap());
    let cfg = ServerConfig {
        listen: "127.0.0.1:0".parse().unwrap(),
        state_dir: d.clone(),
        tokens: tokens.clone(),
        source_url: "https://example.org/src".into(),
        status: Some(d.join("status.sock")),
    };
    let (addr, pin, reload) = spawn_for_test(cfg).await.unwrap();
    Env {
        addr,
        pin,
        tokens,
        reload,
        send_token,
    }
}

async fn connect(env: &Env) -> anyhow::Result<quinn::Connection> {
    let mut ep = quinn::Endpoint::client("127.0.0.1:0".parse().unwrap())?;
    ep.set_default_client_config(client_config(env.pin, ALPN_SERVER, None)?);
    Ok(ep.connect(env.addr, "p2ps")?.await?)
}

struct Client {
    _conn: quinn::Connection,
    send: quinn::SendStream,
    recv: quinn::RecvStream,
}

impl Client {
    async fn open(env: &Env) -> Self {
        let conn = connect(env).await.unwrap();
        let (send, recv) = conn.open_bi().await.unwrap();
        Self {
            _conn: conn,
            send,
            recv,
        }
    }

    async fn send(&mut self, m: &ClientMsg) {
        write_msg(&mut self.send, m, MAX_MSG).await.unwrap();
    }

    async fn recv(&mut self) -> anyhow::Result<ServerMsg> {
        Ok(
            timeout(Duration::from_secs(5), read_msg(&mut self.recv, MAX_MSG))
                .await??
                .0,
        )
    }

    async fn hello(env: &Env, token: Option<[u8; 32]>) -> (Self, ServerMsg) {
        let mut c = Self::open(env).await;
        c.send(&ClientMsg::Hello {
            version: PROTO_VERSION,
            token,
        })
        .await;
        let m = c.recv().await.unwrap();
        (c, m)
    }
}

fn create(room: [u8; 32], offer: PeerOffer, receivers: u8, per_ip: u8) -> ClientMsg {
    ClientMsg::Create {
        room,
        offer,
        receivers,
        per_ip,
    }
}

fn offer(fp: u8, local: Vec<SocketAddr>) -> PeerOffer {
    PeerOffer {
        fp: [fp; 32],
        mac: [fp; 32],
        local_addrs: local,
    }
}

#[tokio::test]
async fn pair_happy_path() {
    let env = setup().await;
    let (mut s, w) = Client::hello(&env, env.send_token).await;
    assert!(matches!(
        w,
        ServerMsg::Welcome { source_url, .. } if source_url == "https://example.org/src"
    ));
    s.send(&create([7; 32], offer(1, vec![]), 1, 1)).await;
    assert_eq!(s.recv().await.unwrap(), ServerMsg::Waiting);
    let (mut r, _) = Client::hello(&env, ANON).await;
    r.send(&ClientMsg::Join {
        room: [7; 32],
        offer: offer(2, vec![]),
    })
    .await;
    let ServerMsg::Peer {
        observed,
        offer: o,
        peer_name,
    } = r.recv().await.unwrap()
    else {
        panic!()
    };
    assert_eq!((o.fp, peer_name.as_str()), ([1; 32], "ali"));
    assert!(matches!(&observed[..], [a] if a.ip().is_loopback()));
    let ServerMsg::Peer {
        offer: o,
        peer_name,
        ..
    } = s.recv().await.unwrap()
    else {
        panic!()
    };
    assert_eq!((o.fp, peer_name.as_str()), ([2; 32], ""));
    assert_eq!(s.recv().await.unwrap(), ServerMsg::Closed);
}

#[tokio::test]
async fn second_address_needs_the_servers_proof() {
    let env = setup().await;
    let (_probe, w) = Client::hello(&env, ANON).await;
    let ServerMsg::Welcome { observed: seen, .. } = w else {
        panic!()
    };
    let mut forged = seen.clone();
    forged.addr = "203.0.113.9:443".parse().unwrap();
    for (n, also, known) in [(1, seen.clone(), true), (2, forged, false)] {
        let (mut s, _) = Client::hello(&env, env.send_token).await;
        s.send(&ClientMsg::Also(also)).await;
        s.send(&create([n; 32], offer(1, vec![]), 1, 1)).await;
        assert_eq!(s.recv().await.unwrap(), ServerMsg::Waiting);
        let (mut r, _) = Client::hello(&env, ANON).await;
        r.send(&ClientMsg::Join {
            room: [n; 32],
            offer: offer(2, vec![]),
        })
        .await;
        let ServerMsg::Peer { observed, .. } = r.recv().await.unwrap() else {
            panic!()
        };
        assert_eq!(observed.len(), if known { 2 } else { 1 });
        assert_eq!(observed.contains(&seen.addr), known);
    }
}

#[tokio::test]
async fn room_admits_receivers_up_to_its_capacity() {
    let env = setup().await;
    let (mut s, _) = Client::hello(&env, env.send_token).await;
    s.send(&create([8; 32], offer(1, vec![]), 3, 2)).await;
    assert_eq!(s.recv().await.unwrap(), ServerMsg::Waiting);
    let mut joined = Vec::new();
    for fp in 2..=3 {
        let (mut r, _) = Client::hello(&env, ANON).await;
        r.send(&ClientMsg::Join {
            room: [8; 32],
            offer: offer(fp, vec![]),
        })
        .await;
        assert!(matches!(r.recv().await.unwrap(), ServerMsg::Peer { .. }));
        joined.push(r);
    }
    let (mut r, _) = Client::hello(&env, ANON).await;
    r.send(&ClientMsg::Join {
        room: [8; 32],
        offer: offer(4, vec![]),
    })
    .await;
    assert_eq!(r.recv().await.unwrap(), ServerMsg::Error(ErrorCode::Full));
    for fp in 2..=3 {
        let ServerMsg::Peer { offer: o, .. } = s.recv().await.unwrap() else {
            panic!()
        };
        assert_eq!(o.fp, [fp; 32]);
    }
}

#[tokio::test]
async fn invalid_capacity_denied() {
    let env = setup().await;
    for (receivers, per_ip) in [(0, 0), (2, 3), (11, 1), (1, 0)] {
        let (mut s, _) = Client::hello(&env, env.send_token).await;
        s.send(&create([2; 32], offer(1, vec![]), receivers, per_ip))
            .await;
        assert_eq!(
            s.recv().await.unwrap(),
            ServerMsg::Error(ErrorCode::Denied),
            "{receivers}/{per_ip}"
        );
    }
}

#[tokio::test]
async fn sixth_unauth_conn_refused() {
    let env = setup().await;
    let mut open = Vec::new();
    for _ in 0..5 {
        open.push(connect(&env).await.unwrap());
    }
    assert!(
        timeout(Duration::from_secs(3), connect(&env))
            .await
            .map_or(true, |r| r.is_err())
    );
}

#[tokio::test]
async fn wrong_version_rejected() {
    let env = setup().await;
    let mut c = Client::open(&env).await;
    c.send(&ClientMsg::Hello {
        version: PROTO_VERSION + 1,
        token: env.send_token,
    })
    .await;
    assert_eq!(
        c.recv().await.unwrap(),
        ServerMsg::Error(ErrorCode::BadVersion)
    );
}

#[tokio::test]
async fn bad_token_denied() {
    let env = setup().await;
    let (_c, m) = Client::hello(&env, Some([0; 32])).await;
    assert_eq!(m, ServerMsg::Error(ErrorCode::Denied));
}

#[tokio::test]
async fn anonymous_cannot_create() {
    let env = setup().await;
    let (mut c, _) = Client::hello(&env, ANON).await;
    c.send(&create([1; 32], offer(1, vec![]), 1, 1)).await;
    assert_eq!(c.recv().await.unwrap(), ServerMsg::Error(ErrorCode::Denied));
}

#[tokio::test]
async fn silent_client_dropped_after_5s() {
    let env = setup().await;
    let conn = connect(&env).await.unwrap();
    assert!(timeout(Duration::from_secs(7), conn.closed()).await.is_ok());
}

#[tokio::test]
async fn oversize_message_closes() {
    let env = setup().await;
    let mut c = Client::open(&env).await;
    c.send.write_all(&5000u16.to_be_bytes()).await.unwrap();
    c.send.write_all(&[0u8; 5000]).await.unwrap();
    assert!(
        timeout(Duration::from_secs(6), c._conn.closed())
            .await
            .is_ok()
    );
}

#[tokio::test]
async fn unknown_room_no_room() {
    let env = setup().await;
    let (mut c, _) = Client::hello(&env, ANON).await;
    c.send(&ClientMsg::Join {
        room: [9; 32],
        offer: offer(1, vec![]),
    })
    .await;
    assert_eq!(c.recv().await.unwrap(), ServerMsg::Error(ErrorCode::NoRoom));
}

#[tokio::test]
async fn revoke_on_reload_drops_waiting_sender() {
    let env = setup().await;
    let (mut s, _) = Client::hello(&env, env.send_token).await;
    s.send(&create([3; 32], offer(1, vec![]), 1, 1)).await;
    assert_eq!(s.recv().await.unwrap(), ServerMsg::Waiting);
    assert!(revoke_token(&env.tokens, "ali").unwrap());
    env.reload.reload();
    assert!(
        timeout(Duration::from_secs(6), s._conn.closed())
            .await
            .is_ok()
    );
    let (_c, m) = Client::hello(&env, env.send_token).await;
    assert_eq!(m, ServerMsg::Error(ErrorCode::Denied));
}

#[tokio::test]
async fn sender_leaving_frees_room() {
    let env = setup().await;
    for _ in 0..4 {
        let (mut s, _) = Client::hello(&env, env.send_token).await;
        s.send(&create(
            RoomSecret::random().room_id(),
            offer(1, vec![]),
            1,
            1,
        ))
        .await;
        assert_eq!(s.recv().await.unwrap(), ServerMsg::Waiting);
        s._conn.close(0u32.into(), b"");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

#[tokio::test]
async fn public_local_addrs_stripped() {
    let env = setup().await;
    let lan: SocketAddr = "192.168.1.2:3".parse().unwrap();
    let (mut s, _) = Client::hello(&env, env.send_token).await;
    s.send(&create(
        [4; 32],
        offer(1, vec!["8.8.8.8:1".parse().unwrap(), lan]),
        1,
        1,
    ))
    .await;
    assert_eq!(s.recv().await.unwrap(), ServerMsg::Waiting);
    let (mut r, _) = Client::hello(&env, ANON).await;
    r.send(&ClientMsg::Join {
        room: [4; 32],
        offer: offer(2, vec!["8.8.8.8:1".parse().unwrap()]),
    })
    .await;
    let ServerMsg::Peer { offer: o, .. } = r.recv().await.unwrap() else {
        panic!()
    };
    assert_eq!(o.local_addrs, vec![lan]);
    let ServerMsg::Peer { offer: o, .. } = s.recv().await.unwrap() else {
        panic!()
    };
    assert!(o.local_addrs.is_empty());
}

#[tokio::test]
async fn replaced_token_drops_old_rooms() {
    let env = setup().await;
    let (mut s, _) = Client::hello(&env, env.send_token).await;
    s.send(&create([4; 32], offer(1, vec![]), 1, 1)).await;
    assert_eq!(s.recv().await.unwrap(), ServerMsg::Waiting);
    assert!(revoke_token(&env.tokens, "ali").unwrap());
    add_token(&env.tokens, "ali").unwrap();
    env.reload.reload();
    assert!(
        timeout(Duration::from_secs(6), s._conn.closed())
            .await
            .is_ok()
    );
}

#[tokio::test]
async fn revoked_after_welcome_cannot_create() {
    let env = setup().await;
    let (mut s, m) = Client::hello(&env, env.send_token).await;
    assert!(matches!(m, ServerMsg::Welcome { .. }));
    assert!(revoke_token(&env.tokens, "ali").unwrap());
    env.reload.reload();
    tokio::time::sleep(Duration::from_millis(300)).await;
    s.send(&create([6; 32], offer(1, vec![]), 1, 1)).await;
    assert_eq!(s.recv().await.unwrap(), ServerMsg::Error(ErrorCode::Denied));
}

#[tokio::test]
async fn failed_join_quota_blocks_live_room() {
    let env = setup().await;
    let (mut s, _) = Client::hello(&env, env.send_token).await;
    s.send(&create([5; 32], offer(1, vec![]), 1, 1)).await;
    assert_eq!(s.recv().await.unwrap(), ServerMsg::Waiting);
    for i in 0..20u8 {
        let (mut c, _) = Client::hello(&env, ANON).await;
        c.send(&ClientMsg::Join {
            room: [100 + i; 32],
            offer: offer(2, vec![]),
        })
        .await;
        assert_eq!(c.recv().await.unwrap(), ServerMsg::Error(ErrorCode::NoRoom));
    }
    let (mut c, _) = Client::hello(&env, ANON).await;
    c.send(&ClientMsg::Join {
        room: [5; 32],
        offer: offer(2, vec![]),
    })
    .await;
    assert_eq!(
        c.recv().await.unwrap(),
        ServerMsg::Error(ErrorCode::RateLimited)
    );
}

#[cfg(unix)]
#[tokio::test]
async fn status_socket_lists_rooms_and_reloads_tokens() {
    use std::os::unix::fs::PermissionsExt;
    let env = setup().await;
    let sock = env.tokens.with_file_name("status.sock");
    let mode = std::fs::metadata(&sock).unwrap().permissions().mode();
    assert_eq!(mode & 0o777, 0o600);

    let st = p2ps_server::status::status(&sock).await.unwrap();
    assert_eq!(st.listen, env.addr);
    assert!(st.rooms.is_empty());

    let (mut s, _) = Client::hello(&env, env.send_token).await;
    s.send(&create([7; 32], offer(1, vec![]), 3, 2)).await;
    assert_eq!(s.recv().await.unwrap(), ServerMsg::Waiting);
    let (mut r, _) = Client::hello(&env, ANON).await;
    r.send(&ClientMsg::Join {
        room: [7; 32],
        offer: offer(2, vec![]),
    })
    .await;
    r.recv().await.unwrap();

    let st = p2ps_server::status::status(&sock).await.unwrap();
    assert_eq!(st.connections, 2);
    let [room] = &st.rooms[..] else {
        panic!("{st:?}");
    };
    assert_eq!(room.token, "ali");
    assert_eq!(room.ip, env.addr.ip());
    assert_eq!((room.admitted, room.receivers, room.per_ip), (1, 3, 2));

    revoke_token(&env.tokens, "ali").unwrap();
    assert_eq!(p2ps_server::status::reload(&sock).await.unwrap(), 1);
    let st = p2ps_server::status::status(&sock).await.unwrap();
    assert!(st.rooms.is_empty());
    std::fs::write(&env.tokens, "bad line here\n").unwrap();
    assert!(p2ps_server::status::reload(&sock).await.is_err());
}

#[cfg(unix)]
#[tokio::test]
async fn idle_status_client_does_not_block_others() {
    let env = setup().await;
    let sock = env.tokens.with_file_name("status.sock");
    let _idle = tokio::net::UnixStream::connect(&sock).await.unwrap();
    let ok = async { while p2ps_server::status::status(&sock).await.is_err() {} };
    timeout(Duration::from_secs(5), ok).await.unwrap();
}
