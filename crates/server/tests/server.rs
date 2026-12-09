use std::{net::SocketAddr, path::PathBuf, time::Duration};

use p2ps_proto::{
    ALPN_SERVER, ClientMsg, ErrorCode, MAX_MSG, PROTO_VERSION, PeerOffer, RoomSecret, ServerMsg,
    client_config, read_msg, write_msg,
};
use p2ps_server::{
    ServerConfig, spawn_for_test,
    tokens::{TokenRole, add_token, revoke_token, to_hex},
};
use tokio::time::timeout;

struct Env {
    addr: SocketAddr,
    pin: [u8; 32],
    tokens: PathBuf,
    reload: p2ps_server::ReloadHandle,
    send_token: [u8; 32],
    recv_token: [u8; 32],
}

fn tempdir() -> PathBuf {
    let d = std::env::temp_dir().join(format!("p2ps-srv-{}", to_hex(&RoomSecret::random().0)));
    std::fs::create_dir_all(&d).unwrap();
    d
}

async fn setup() -> Env {
    let d = tempdir();
    let tokens = d.join("tokens");
    let send_token = add_token(&tokens, "ali", TokenRole::Send).unwrap();
    let recv_token = add_token(&tokens, "veli", TokenRole::Recv).unwrap();
    let cfg = ServerConfig {
        listen: "127.0.0.1:0".parse().unwrap(),
        state_dir: d.clone(),
        tokens: tokens.clone(),
        source_url: "https://example.org/src".into(),
    };
    let (addr, pin, reload) = spawn_for_test(cfg).await.unwrap();
    Env {
        addr,
        pin,
        tokens,
        reload,
        send_token,
        recv_token,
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

    async fn hello(env: &Env, token: [u8; 32]) -> (Self, ServerMsg) {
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
    assert_eq!(
        w,
        ServerMsg::Welcome {
            source_url: "https://example.org/src".into()
        }
    );
    s.send(&ClientMsg::Create {
        room: [7; 32],
        offer: offer(1, vec![]),
    })
    .await;
    assert_eq!(s.recv().await.unwrap(), ServerMsg::Waiting);
    let (mut r, _) = Client::hello(&env, env.recv_token).await;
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
    assert!(observed.ip().is_loopback());
    let ServerMsg::Peer {
        offer: o,
        peer_name,
        ..
    } = s.recv().await.unwrap()
    else {
        panic!()
    };
    assert_eq!((o.fp, peer_name.as_str()), ([2; 32], "veli"));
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
    let (_c, m) = Client::hello(&env, [0; 32]).await;
    assert_eq!(m, ServerMsg::Error(ErrorCode::Denied));
}

#[tokio::test]
async fn recv_token_cannot_create() {
    let env = setup().await;
    let (mut c, _) = Client::hello(&env, env.recv_token).await;
    c.send(&ClientMsg::Create {
        room: [1; 32],
        offer: offer(1, vec![]),
    })
    .await;
    assert_eq!(c.recv().await.unwrap(), ServerMsg::Error(ErrorCode::Denied));
}

#[tokio::test]
async fn send_token_cannot_join() {
    let env = setup().await;
    let (mut c, _) = Client::hello(&env, env.send_token).await;
    c.send(&ClientMsg::Join {
        room: [1; 32],
        offer: offer(1, vec![]),
    })
    .await;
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
    let (mut c, _) = Client::hello(&env, env.recv_token).await;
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
    s.send(&ClientMsg::Create {
        room: [3; 32],
        offer: offer(1, vec![]),
    })
    .await;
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
        s.send(&ClientMsg::Create {
            room: RoomSecret::random().room_id(),
            offer: offer(1, vec![]),
        })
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
    s.send(&ClientMsg::Create {
        room: [4; 32],
        offer: offer(1, vec!["8.8.8.8:1".parse().unwrap(), lan]),
    })
    .await;
    assert_eq!(s.recv().await.unwrap(), ServerMsg::Waiting);
    let (mut r, _) = Client::hello(&env, env.recv_token).await;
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
    s.send(&ClientMsg::Create {
        room: [4; 32],
        offer: offer(1, vec![]),
    })
    .await;
    assert_eq!(s.recv().await.unwrap(), ServerMsg::Waiting);
    assert!(revoke_token(&env.tokens, "ali").unwrap());
    add_token(&env.tokens, "ali", TokenRole::Send).unwrap();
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
    s.send(&ClientMsg::Create {
        room: [6; 32],
        offer: offer(1, vec![]),
    })
    .await;
    assert_eq!(s.recv().await.unwrap(), ServerMsg::Error(ErrorCode::Denied));
}

#[tokio::test]
async fn failed_join_quota_blocks_live_room() {
    let env = setup().await;
    let (mut s, _) = Client::hello(&env, env.send_token).await;
    s.send(&ClientMsg::Create {
        room: [5; 32],
        offer: offer(1, vec![]),
    })
    .await;
    assert_eq!(s.recv().await.unwrap(), ServerMsg::Waiting);
    for i in 0..20u8 {
        let (mut c, _) = Client::hello(&env, env.recv_token).await;
        c.send(&ClientMsg::Join {
            room: [100 + i; 32],
            offer: offer(2, vec![]),
        })
        .await;
        assert_eq!(c.recv().await.unwrap(), ServerMsg::Error(ErrorCode::NoRoom));
    }
    let (mut c, _) = Client::hello(&env, env.recv_token).await;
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
