use std::{
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

use p2ps::{
    AppError, Inbound, PeerInfo, bind_endpoint, dial_receiver, local_candidate, reach_sender,
    rendezvous_connect, rendezvous_create, rendezvous_join,
};
use p2ps_proto::{Identity, Invite, PeerOffer, Role, RoomSecret, peer_mac};
use p2ps_server::{
    ServerConfig, spawn_for_test,
    tokens::{add_token, to_hex},
};

pub struct Net {
    pub send_invite: Invite,
    _reload: p2ps_server::ReloadHandle,
    _dir: TempDir,
}

pub struct TempDir(PathBuf);

impl std::ops::Deref for TempDir {
    type Target = Path;
    fn deref(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

pub fn tempdir() -> TempDir {
    let d = std::env::temp_dir().join(format!("p2ps-e2e-{}", to_hex(&RoomSecret::random().0)));
    std::fs::create_dir_all(&d).unwrap();
    TempDir(d)
}

pub async fn net() -> Net {
    let dir = tempdir();
    let d = dir.to_path_buf();
    let tokens = d.join("tokens");
    let st = add_token(&tokens, "ali").unwrap();
    let cfg = ServerConfig {
        listen: "127.0.0.1:0".parse().unwrap(),
        state_dir: d,
        tokens,
        source_url: "https://example.org/src".into(),
        status: None,
    };
    let (addr, pin, reload) = spawn_for_test(cfg).await.unwrap();
    let server = addr.to_string();
    Net {
        send_invite: Invite {
            server,
            pin,
            token: st,
        },
        _reload: reload,
        _dir: dir,
    }
}

fn offer(ep: &quinn::Endpoint, id: &Identity, key: &[u8; 32], role: Role) -> PeerOffer {
    let port = ep.local_addr().unwrap().port();
    PeerOffer {
        fp: id.fp,
        mac: peer_mac(key, role, &id.fp),
        local_addrs: local_candidate(port),
    }
}

struct Side {
    ep: quinn::Endpoint,
    id: Identity,
    peer: PeerInfo,
}

async fn pair(n: &Net, tamper: bool) -> (Side, Side, [u8; 32]) {
    let secret = RoomSecret::random();
    let key = secret.key();
    let s_ep = bind_endpoint().unwrap();
    let r_ep = bind_endpoint().unwrap();
    let s_id = Identity::generate().unwrap();
    let r_id = Identity::generate().unwrap();
    let inv = &n.send_invite;
    let s_rv = rendezvous_connect(&s_ep, &inv.server, inv.pin, Some(inv.token))
        .await
        .unwrap();
    assert_eq!(s_rv.source_url, "https://example.org/src");
    let r_rv = rendezvous_connect(&r_ep, &inv.server, inv.pin, None)
        .await
        .unwrap();
    let mut s_offer = offer(&s_ep, &s_id, &key, Role::Sender);
    if tamper {
        s_offer.mac[0] ^= 1;
    }
    let r_offer = offer(&r_ep, &r_id, &key, Role::Receiver);
    let room = secret.room_id();
    let mut open = rendezvous_create(s_rv, room, s_offer, 1, 1).await.unwrap();
    let r_peer = rendezvous_join(r_rv, room, r_offer).await.unwrap();
    let s_peer = open.next_peer().await.unwrap().unwrap();
    assert!(open.next_peer().await.unwrap().is_none());
    assert_eq!((s_peer.name.as_str(), r_peer.name.as_str()), ("", "ali"));
    (
        Side {
            ep: s_ep,
            id: s_id,
            peer: s_peer,
        },
        Side {
            ep: r_ep,
            id: r_id,
            peer: r_peer,
        },
        key,
    )
}

async fn exchange(s: &Side, r: &Side, key: &[u8; 32]) {
    let inbound = Inbound::listen(&s.ep, &s.id).unwrap();
    let sender = async {
        let conn = dial_receiver(&s.ep, &s.id, key, &s.peer, &inbound)
            .await
            .unwrap();
        let (mut w, _) = conn.open_bi().await.unwrap();
        w.write_all(b"hi").await.unwrap();
        w.finish().unwrap();
        conn
    };
    let receiver = async {
        let (conn, (_, mut rd)) = reach_sender(&r.ep, &r.id, key, &r.peer).await.unwrap();
        assert_eq!(rd.read_to_end(16).await.unwrap(), b"hi");
        conn
    };
    let _ = tokio::join!(sender, receiver);
}

fn hide(peer: &mut PeerInfo) {
    peer.observed = vec!["192.0.2.1:9".parse().unwrap()];
    peer.offer.local_addrs.clear();
}

#[tokio::test]
async fn two_clients_connect_directly() {
    let n = net().await;
    let (s, r, key) = pair(&n, false).await;
    exchange(&s, &r, &key).await;
}

#[tokio::test]
async fn connects_when_only_the_receiver_can_dial() {
    let n = net().await;
    let (mut s, r, key) = pair(&n, false).await;
    hide(&mut s.peer);
    exchange(&s, &r, &key).await;
}

#[tokio::test]
async fn connects_when_only_the_sender_can_dial() {
    let n = net().await;
    let (s, mut r, key) = pair(&n, false).await;
    hide(&mut r.peer);
    exchange(&s, &r, &key).await;
}

#[tokio::test]
async fn receiver_dials_again_after_an_early_rejection() {
    let n = net().await;
    let (mut s, r, key) = pair(&n, false).await;
    hide(&mut s.peer);
    let inbound = Inbound::listen(&s.ep, &s.id).unwrap();
    let sender = async {
        tokio::time::sleep(Duration::from_secs(1)).await;
        let conn = dial_receiver(&s.ep, &s.id, &key, &s.peer, &inbound)
            .await
            .unwrap();
        let (mut w, _) = conn.open_bi().await.unwrap();
        w.write_all(b"hi").await.unwrap();
        conn
    };
    let (_conn, res) = tokio::join!(sender, reach_sender(&r.ep, &r.id, &key, &r.peer));
    assert!(res.is_ok());
}

#[tokio::test]
async fn sender_refuses_receivers_it_does_not_expect() {
    let n = net().await;
    let (s, r, key) = pair(&n, false).await;
    let _inbound = Inbound::listen(&s.ep, &s.id).unwrap();
    let res = reach_sender(&r.ep, &r.id, &key, &r.peer).await;
    assert!(matches!(res, Err(AppError::NoDirect)));
}

#[tokio::test]
async fn tampered_mac_rejected() {
    let n = net().await;
    let (_s, r, key) = pair(&n, true).await;
    let res = reach_sender(&r.ep, &r.id, &key, &r.peer).await;
    assert!(matches!(res, Err(AppError::PeerAuth)));
}

#[tokio::test]
async fn bad_token_reports_server_error() {
    let n = net().await;
    let ep = bind_endpoint().unwrap();
    let inv = Invite {
        token: [0; 32],
        ..n.send_invite.clone()
    };
    let res = rendezvous_connect(&ep, &inv.server, inv.pin, Some(inv.token)).await;
    assert!(matches!(
        res,
        Err(AppError::Server(p2ps_proto::ErrorCode::Denied))
    ));
}

#[tokio::test]
async fn unreachable_peer_times_out() {
    let ep = bind_endpoint().unwrap();
    let id = Identity::generate().unwrap();
    let other = Identity::generate().unwrap();
    let key = [5u8; 32];
    let peer = PeerInfo {
        observed: vec!["192.0.2.1:9".parse().unwrap()],
        offer: PeerOffer {
            fp: other.fp,
            mac: peer_mac(&key, Role::Sender, &other.fp),
            local_addrs: vec![],
        },
        name: "ali".into(),
    };
    let t = Instant::now();
    let res = reach_sender(&ep, &id, &key, &peer).await;
    assert!(matches!(res, Err(AppError::NoDirect)));
    assert!(t.elapsed() < Duration::from_secs(17));
}

mod transfer {
    use std::{
        path::{Path, PathBuf},
        sync::{Arc, mpsc},
        time::Duration,
    };

    use p2ps::{
        Capacity, Ctrl, Entry, Event, Progress, receive, recv_files, send, send_files,
        transfer::{STAGING_DIR, staging_key},
    };
    use p2ps_proto::{
        ALPN_PEER, Identity, Ticket, client_config, peer_transport, read_big, server_config,
        write_big,
    };

    use super::{net, tempdir};

    fn b3(data: &[u8]) -> [u8; 32] {
        *blake3::hash(data).as_bytes()
    }

    async fn wait_for(rx: &mpsc::Receiver<Event>, pred: impl Fn(&Event) -> bool) -> Event {
        loop {
            match rx.try_recv() {
                Ok(e) if pred(&e) => return e,
                Ok(Event::Failed(f)) => panic!("failed: {f}"),
                Ok(_) => {}
                Err(mpsc::TryRecvError::Empty) => {
                    tokio::time::sleep(Duration::from_millis(1)).await
                }
                Err(e) => panic!("{e}"),
            }
        }
    }

    async fn final_event(rx: &mpsc::Receiver<Event>) -> Event {
        loop {
            match rx.try_recv() {
                Ok(e @ (Event::Done(_) | Event::Failed(_))) => return e,
                Ok(_) => {}
                Err(mpsc::TryRecvError::Empty) => {
                    tokio::time::sleep(Duration::from_millis(5)).await
                }
                Err(e) => panic!("{e}"),
            }
        }
    }

    struct Run {
        sender: tokio::task::JoinHandle<()>,
        receiver: tokio::task::JoinHandle<()>,
        srx: mpsc::Receiver<Event>,
        rrx: mpsc::Receiver<Event>,
    }

    async fn start(inputs: Vec<PathBuf>, dest: &Path) -> (Run, super::Net) {
        let n = net().await;
        let (stx, srx) = mpsc::channel();
        let (rtx, rrx) = mpsc::channel();
        let sender = tokio::spawn(send(
            n.send_invite.clone(),
            inputs,
            Capacity::default(),
            Default::default(),
            stx,
        ));
        let Event::Code(code) = wait_for(&srx, |e| matches!(e, Event::Code(_))).await else {
            unreachable!()
        };
        let ticket = Ticket::decode(&code).unwrap();
        let receiver = tokio::spawn(receive(ticket, dest.to_path_buf(), rtx));
        (
            Run {
                sender,
                receiver,
                srx,
                rrx,
            },
            n,
        )
    }

    async fn run(inputs: Vec<PathBuf>, dest: &Path) -> (Event, Event) {
        let (r, _n) = start(inputs, dest).await;
        let (s, v) = (final_event(&r.srx).await, final_event(&r.rrx).await);
        (s, v)
    }

    #[tokio::test]
    async fn transfer_folder_roundtrip() {
        let src = tempdir();
        let dest = tempdir();
        let root = src.join("Klasör");
        std::fs::create_dir_all(root.join("alt")).unwrap();
        std::fs::write(root.join("a.txt"), b"merhaba").unwrap();
        std::fs::write(root.join("alt/boş.bin"), b"").unwrap();
        let big: Vec<u8> = (0..3_000_000u32).map(|i| (i % 251) as u8).collect();
        std::fs::write(root.join("alt/büyük.bin"), &big).unwrap();
        let single = src.join("tek.txt");
        std::fs::write(&single, b"tek").unwrap();
        let (s, r) = run(vec![root, single], &dest).await;
        assert!(matches!(s, Event::Done(_)), "{s:?}");
        let Event::Done(paths) = r else {
            panic!("{r:?}")
        };
        assert_eq!(paths.len(), 4);
        assert_eq!(
            std::fs::read(dest.join("Klasör/a.txt")).unwrap(),
            b"merhaba"
        );
        assert_eq!(std::fs::read(dest.join("Klasör/alt/boş.bin")).unwrap(), b"");
        assert_eq!(
            std::fs::read(dest.join("Klasör/alt/büyük.bin")).unwrap(),
            big
        );
        assert_eq!(std::fs::read(dest.join("tek.txt")).unwrap(), b"tek");
        let leftovers: Vec<_> = walk(&dest)
            .into_iter()
            .filter(|p| p.to_string_lossy().contains(".p2ps"))
            .collect();
        assert!(leftovers.is_empty(), "{leftovers:?}");
        assert!(!dest.join(STAGING_DIR).exists());
    }

    fn walk(d: &Path) -> Vec<PathBuf> {
        let mut out = vec![];
        for e in std::fs::read_dir(d).unwrap() {
            let p = e.unwrap().path();
            if p.is_dir() {
                out.extend(walk(&p));
            } else {
                out.push(p);
            }
        }
        out
    }

    #[tokio::test]
    async fn one_room_serves_several_receivers() {
        let src = tempdir();
        std::fs::write(src.join("a.txt"), b"herkese").unwrap();
        let n = net().await;
        let (stx, srx) = mpsc::channel();
        let cap = Capacity {
            receivers: 2,
            per_ip: 2,
        };
        let sender = tokio::spawn(send(
            n.send_invite.clone(),
            vec![src.join("a.txt")],
            cap,
            Default::default(),
            stx,
        ));
        let Event::Code(code) = wait_for(&srx, |e| matches!(e, Event::Code(_))).await else {
            unreachable!()
        };
        let dests = [tempdir(), tempdir()];
        let mut rxs = Vec::new();
        for d in &dests {
            let (tx, rx) = mpsc::channel();
            tokio::spawn(receive(Ticket::decode(&code).unwrap(), d.to_path_buf(), tx));
            rxs.push(rx);
        }
        for (d, rx) in dests.iter().zip(&rxs) {
            assert_eq!(final_event(rx).await, Event::Done(vec![d.join("a.txt")]));
            assert_eq!(std::fs::read(d.join("a.txt")).unwrap(), b"herkese");
        }
        assert!(matches!(final_event(&srx).await, Event::Done(_)));
        sender.await.unwrap();
    }

    #[tokio::test]
    async fn receiver_rejects_an_offer_not_from_the_ticket_sender() {
        let src = tempdir();
        std::fs::write(src.join("a.txt"), b"x").unwrap();
        let n = net().await;
        let (stx, srx) = mpsc::channel();
        let _sender = tokio::spawn(send(
            n.send_invite.clone(),
            vec![src.join("a.txt")],
            Capacity::default(),
            Default::default(),
            stx,
        ));
        let Event::Code(code) = wait_for(&srx, |e| matches!(e, Event::Code(_))).await else {
            unreachable!()
        };
        let mut ticket = Ticket::decode(&code).unwrap();
        ticket.sender[0] ^= 1;
        let dest = tempdir();
        let (tx, rx) = mpsc::channel();
        receive(ticket, dest.to_path_buf(), tx).await;
        assert_eq!(
            final_event(&rx).await,
            Event::Failed("Karşı taraf doğrulanamadı.".into())
        );
    }

    #[tokio::test]
    async fn finishing_closes_the_room_and_reports_done() {
        let src = tempdir();
        std::fs::write(src.join("a.txt"), b"x").unwrap();
        let n = net().await;
        let (stx, srx) = mpsc::channel();
        let cap = Capacity {
            receivers: 2,
            per_ip: 2,
        };
        let finish = Arc::new(tokio::sync::Notify::new());
        tokio::spawn(send(
            n.send_invite.clone(),
            vec![src.join("a.txt")],
            cap,
            finish.clone(),
            stx,
        ));
        let Event::Code(code) = wait_for(&srx, |e| matches!(e, Event::Code(_))).await else {
            unreachable!()
        };
        let ticket = Ticket::decode(&code).unwrap();
        let dest = tempdir();
        let (tx, rx) = mpsc::channel();
        receive(ticket.clone(), dest.to_path_buf(), tx).await;
        assert!(matches!(final_event(&rx).await, Event::Done(_)));
        wait_for(&srx, |e| matches!(e, Event::PeerDone(0))).await;
        finish.notify_one();
        assert!(matches!(final_event(&srx).await, Event::Done(_)));
        let (tx, rx) = mpsc::channel();
        receive(ticket, dest.to_path_buf(), tx).await;
        assert!(matches!(final_event(&rx).await, Event::Failed(_)));
    }

    #[tokio::test]
    async fn one_failing_receiver_does_not_stop_the_others() {
        let src = tempdir();
        std::fs::write(src.join("a.txt"), b"herkese").unwrap();
        let n = net().await;
        let (stx, srx) = mpsc::channel();
        let cap = Capacity {
            receivers: 2,
            per_ip: 2,
        };
        let sender = tokio::spawn(send(
            n.send_invite.clone(),
            vec![src.join("a.txt")],
            cap,
            Default::default(),
            stx,
        ));
        let Event::Code(code) = wait_for(&srx, |e| matches!(e, Event::Code(_))).await else {
            unreachable!()
        };
        let mut bad = Ticket::decode(&code).unwrap();
        bad.sender[0] ^= 1;
        let (bad_dest, good_dest) = (tempdir(), tempdir());
        let (btx, brx) = mpsc::channel();
        receive(bad, bad_dest.to_path_buf(), btx).await;
        assert!(matches!(final_event(&brx).await, Event::Failed(_)));
        let (gtx, grx) = mpsc::channel();
        tokio::spawn(receive(
            Ticket::decode(&code).unwrap(),
            good_dest.to_path_buf(),
            gtx,
        ));
        assert_eq!(
            final_event(&grx).await,
            Event::Done(vec![good_dest.join("a.txt")])
        );
        wait_for(&srx, |e| matches!(e, Event::PeerFailed(0, _))).await;
        assert!(matches!(final_event(&srx).await, Event::Done(_)));
        sender.await.unwrap();
    }

    #[tokio::test]
    async fn name_conflict_gets_suffix() {
        let src = tempdir();
        let dest = tempdir();
        std::fs::write(src.join("a.txt"), b"yeni").unwrap();
        std::fs::write(dest.join("a.txt"), b"eski").unwrap();
        let (_, r) = run(vec![src.join("a.txt")], &dest).await;
        assert_eq!(r, Event::Done(vec![dest.join("a (1).txt")]));
        assert_eq!(std::fs::read(dest.join("a.txt")).unwrap(), b"eski");
        assert_eq!(std::fs::read(dest.join("a (1).txt")).unwrap(), b"yeni");
    }

    #[tokio::test]
    async fn resume_after_abort() {
        let src = tempdir();
        let dest = tempdir();
        let size = 256u64 << 20;
        let data: Vec<u8> = (0..size)
            .map(|i| (i.wrapping_mul(2654435761) >> 7) as u8)
            .collect();
        std::fs::write(src.join("v.bin"), &data).unwrap();
        let (r, _n) = start(vec![src.join("v.bin")], &dest).await;
        wait_for(
            &r.rrx,
            |e| matches!(e, Event::Transfer(_, p) if p.done > 0 && p.done < p.total),
        )
        .await;
        r.receiver.abort();
        r.sender.abort();
        tokio::time::sleep(Duration::from_millis(300)).await;
        let parts = walk(&dest.join(STAGING_DIR));
        assert_eq!(parts.len(), 1, "{parts:?}");
        let part = std::fs::metadata(&parts[0]).unwrap().len();
        assert!(part > 0 && part < size, "{part}");
        let (r2, _n2) = start(vec![src.join("v.bin")], &dest).await;
        let Event::Transfer(_, first) =
            wait_for(&r2.rrx, |e| matches!(e, Event::Transfer(..))).await
        else {
            unreachable!()
        };
        assert!(first.done > 0, "{first:?}");
        assert!(matches!(final_event(&r2.rrx).await, Event::Done(_)));
        assert_eq!(b3(&std::fs::read(dest.join("v.bin")).unwrap()), b3(&data));
    }

    #[tokio::test]
    async fn resume_beyond_4gib_sparse() {
        let src = tempdir();
        let dest = tempdir();
        let size = 5u64 << 30;
        let f = sparse_file(&src.join("z.img"));
        f.set_len(size).unwrap();
        let mut h = blake3::Hasher::new();
        let zeros = vec![0u8; 16 << 20];
        for _ in 0..size / zeros.len() as u64 {
            h.update_rayon(&zeros);
        }
        let hash = *h.finalize().as_bytes();
        let key = staging_key(&Entry {
            path: "z.img".into(),
            size,
            hash,
        });
        std::fs::create_dir_all(dest.join(STAGING_DIR)).unwrap();
        let part = sparse_file(&dest.join(STAGING_DIR).join(format!("{key}.part")));
        part.set_len(size - (1 << 20)).unwrap();
        let (r, _n) = start(vec![src.join("z.img")], &dest).await;
        let Event::Transfer(_, first) =
            wait_for(&r.rrx, |e| matches!(e, Event::Transfer(..))).await
        else {
            unreachable!()
        };
        assert_eq!(
            first,
            Progress {
                done: size - (1 << 20),
                total: size
            }
        );
        assert!(matches!(final_event(&r.rrx).await, Event::Done(_)));
        assert_eq!(std::fs::metadata(dest.join("z.img")).unwrap().len(), size);
    }

    fn sparse_file(p: &Path) -> std::fs::File {
        let f = std::fs::File::create(p).unwrap();
        #[cfg(windows)]
        assert!(
            std::process::Command::new("fsutil")
                .args(["sparse", "setflag"])
                .arg(p)
                .status()
                .unwrap()
                .success()
        );
        f
    }

    #[tokio::test]
    async fn completed_files_are_not_sent_twice() {
        let src = tempdir();
        let dest = tempdir();
        std::fs::write(src.join("a.txt"), b"ilk").unwrap();
        std::fs::write(src.join("b.txt"), b"ikinci").unwrap();
        std::fs::write(dest.join("a.txt"), b"ilk").unwrap();
        let key = staging_key(&Entry {
            path: "a.txt".into(),
            size: 3,
            hash: *blake3::hash(b"ilk").as_bytes(),
        });
        std::fs::create_dir_all(dest.join(STAGING_DIR)).unwrap();
        std::fs::write(dest.join(STAGING_DIR).join(format!("{key}.done")), "a.txt").unwrap();
        let (_, r) = run(vec![src.join("a.txt"), src.join("b.txt")], &dest).await;
        assert_eq!(r, Event::Done(vec![dest.join("a.txt"), dest.join("b.txt")]));
        assert!(!dest.join("a (1).txt").exists());
        assert!(!dest.join(STAGING_DIR).exists());
    }

    #[tokio::test]
    async fn changed_completed_file_is_sent_again() {
        let src = tempdir();
        let dest = tempdir();
        std::fs::write(src.join("a.txt"), b"ilk").unwrap();
        std::fs::write(dest.join("a.txt"), b"xyz").unwrap();
        let key = staging_key(&Entry {
            path: "a.txt".into(),
            size: 3,
            hash: *blake3::hash(b"ilk").as_bytes(),
        });
        std::fs::create_dir_all(dest.join(STAGING_DIR)).unwrap();
        std::fs::write(dest.join(STAGING_DIR).join(format!("{key}.done")), "a.txt").unwrap();
        let (_, r) = run(vec![src.join("a.txt")], &dest).await;
        assert_eq!(r, Event::Done(vec![dest.join("a (1).txt")]));
        assert_eq!(std::fs::read(dest.join("a (1).txt")).unwrap(), b"ilk");
        assert_eq!(std::fs::read(dest.join("a.txt")).unwrap(), b"xyz");
    }

    #[tokio::test]
    async fn staging_names_do_not_alias_user_files() {
        let src = tempdir();
        let dest = tempdir();
        std::fs::write(src.join("x.txt"), b"yeni").unwrap();
        std::fs::write(dest.join("x.txt.p2ps-part"), b"kullanici").unwrap();
        let long = "n".repeat(240);
        std::fs::write(src.join(&long), b"uzun").unwrap();
        let (_, r) = run(vec![src.join("x.txt"), src.join(&long)], &dest).await;
        assert!(matches!(r, Event::Done(_)), "{r:?}");
        assert_eq!(
            std::fs::read(dest.join("x.txt.p2ps-part")).unwrap(),
            b"kullanici"
        );
        assert_eq!(std::fs::read(dest.join(&long)).unwrap(), b"uzun");
    }

    #[tokio::test]
    async fn changed_source_fails_cleanly() {
        let src = tempdir();
        let dest = tempdir();
        let p = src.join("c.bin");
        std::fs::write(&p, vec![1u8; 1 << 20]).unwrap();
        let (r, _n) = start(vec![p.clone()], &dest).await;
        let mut data = std::fs::read(&p).unwrap();
        data[100] = 2;
        std::fs::write(&p, &data).unwrap();
        assert!(matches!(final_event(&r.rrx).await, Event::Failed(_)));
        assert!(matches!(final_event(&r.srx).await, Event::Failed(_)));
        assert!(walk(&dest).is_empty(), "{:?}", walk(&dest));
    }

    #[tokio::test]
    async fn unknown_room_fails() {
        let n = net().await;
        let (tx, rx) = mpsc::channel();
        let dest = tempdir();
        let ticket = Ticket {
            server: n.send_invite.server.clone(),
            pin: n.send_invite.pin,
            secret: [9; 16],
            sender: [0; 32],
        };
        receive(ticket, dest.to_path_buf(), tx).await;
        assert_eq!(
            final_event(&rx).await,
            Event::Failed("Kod geçersiz veya süresi dolmuş.".into())
        );
    }

    async fn direct() -> (quinn::Connection, quinn::Connection) {
        let s = Identity::generate().unwrap();
        let c = Identity::generate().unwrap();
        let mut sc = server_config(&s, ALPN_PEER, Some(c.fp)).unwrap();
        sc.transport_config(Arc::new(peer_transport()));
        let server = quinn::Endpoint::server(sc, "127.0.0.1:0".parse().unwrap()).unwrap();
        let addr = server.local_addr().unwrap();
        let mut cc = client_config(s.fp, ALPN_PEER, Some(&c)).unwrap();
        cc.transport_config(Arc::new(peer_transport()));
        let client = quinn::Endpoint::client("127.0.0.1:0".parse().unwrap()).unwrap();
        client.set_default_client_config(cc);
        let (a, b) = tokio::join!(
            async { server.accept().await.unwrap().await.unwrap() },
            async { client.connect(addr, "p2ps").unwrap().await.unwrap() }
        );
        (a, b)
    }

    async fn raw_sender(
        conn: &quinn::Connection,
        entries: Vec<Entry>,
    ) -> (quinn::SendStream, quinn::RecvStream, Vec<u64>) {
        let (mut send, mut recv) = conn.open_bi().await.unwrap();
        write_big(&mut send, &Ctrl::Manifest(entries))
            .await
            .unwrap();
        let offsets = match read_big::<Ctrl>(&mut recv).await {
            Ok(Ctrl::Offsets(o)) => o,
            _ => vec![],
        };
        (send, recv, offsets)
    }

    async fn raw_stream(conn: &quinn::Connection, index: u32, offset: u64, data: &[u8]) {
        if let Ok(mut s) = conn.open_uni().await {
            let mut head = index.to_be_bytes().to_vec();
            head.extend_from_slice(&offset.to_be_bytes());
            head.push(0);
            let _ = s.write_all(&head).await;
            let _ = s.write_all(data).await;
            let _ = s.finish();
        }
    }

    #[tokio::test]
    async fn malicious_manifest_rejected() {
        let base = tempdir();
        let dest = base.join("in");
        std::fs::create_dir_all(&dest).unwrap();
        let (s, r) = direct().await;
        let bad = vec![Entry {
            path: "../x".into(),
            size: 1,
            hash: [0; 32],
        }];
        let (res, _) = tokio::join!(recv_files(&r, &dest, |_| {}), raw_sender(&s, bad));
        assert!(res.is_err());
        assert!(!base.join("x").exists() && !base.join(STAGING_DIR).exists());
    }

    #[tokio::test]
    async fn bad_offsets_rejected_by_sender() {
        let src = tempdir();
        std::fs::write(src.join("a"), b"abc").unwrap();
        let entries = vec![Entry {
            path: "a".into(),
            size: 3,
            hash: b3(b"abc"),
        }];
        let (s, r) = direct().await;
        let receiver = async {
            let (mut send, mut recv) = r.accept_bi().await.unwrap();
            let _m: Ctrl = read_big(&mut recv).await.unwrap();
            write_big(&mut send, &Ctrl::Offsets(vec![4])).await.unwrap();
            let _ = r.closed().await;
        };
        let sources = [src.join("a")];
        let (res, _) = tokio::join!(send_files(&s, &entries, &sources, |_| {}), receiver);
        assert_eq!(res.unwrap_err().to_string(), "Alıcıdan geçersiz yanıt.");
    }

    #[tokio::test]
    async fn excess_bytes_rejected_by_receiver() {
        let dest = tempdir();
        let (s, r) = direct().await;
        let entries = vec![Entry {
            path: "a".into(),
            size: 5,
            hash: b3(b"hello"),
        }];
        let sender = async {
            let (_send, _recv, _o) = raw_sender(&s, entries).await;
            raw_stream(&s, 0, 0, b"hello world 123").await;
            let _ = s.closed().await;
        };
        let (res, _) = tokio::join!(recv_files(&r, &dest, |_| {}), sender);
        assert_eq!(res.unwrap_err().to_string(), "Göndericiden geçersiz veri.");
        assert!(!dest.join("a").exists());
    }

    #[tokio::test]
    async fn cleanup_spares_a_partial_file_once_its_offset_is_sent() {
        let dest = tempdir();
        let (s, r) = direct().await;
        let entry = Entry {
            path: "a".into(),
            size: 5,
            hash: b3(b"hello"),
        };
        let staging = dest.join(STAGING_DIR);
        std::fs::create_dir_all(&staging).unwrap();
        let part = staging.join(format!("{}.part", staging_key(&entry)));
        std::fs::write(&part, b"hel").unwrap();
        let sender = async {
            let (_send, _recv, offsets) = raw_sender(&s, vec![entry]).await;
            assert_eq!(offsets, [3]);
            p2ps::transfer::clear_staging(&dest);
            raw_stream(&s, 0, 3, b"lo").await;
            s.closed().await
        };
        let (res, _) = tokio::join!(
            async {
                let res = recv_files(&r, &dest, |_| {}).await;
                r.close(0u32.into(), b"");
                res
            },
            sender
        );
        assert_eq!(res.unwrap(), [dest.join("a")]);
        assert_eq!(std::fs::read(dest.join("a")).unwrap(), b"hello");
    }

    #[tokio::test]
    async fn receive_survives_removal_of_the_empty_staging_directory() {
        let dest = tempdir();
        let (s, r) = direct().await;
        let entry = Entry {
            path: "a".into(),
            size: 5,
            hash: b3(b"hello"),
        };
        let sender = async {
            let (_send, _recv, offsets) = raw_sender(&s, vec![entry]).await;
            assert_eq!(offsets, [0]);
            p2ps::transfer::clear_staging(&dest);
            assert!(!dest.join(STAGING_DIR).exists());
            raw_stream(&s, 0, 0, b"hello").await;
            s.closed().await
        };
        let receiver = async {
            let res = recv_files(&r, &dest, |_| {}).await;
            r.close(0u32.into(), b"");
            res
        };
        let (res, _) = tokio::join!(receiver, sender);
        assert_eq!(res.unwrap(), [dest.join("a")]);
    }

    /// The longest manifest path the platform can create: Linux caps absolute paths at 4095 bytes,
    /// so only Windows reaches the 4096-byte manifest limit; elsewhere the name is at its limit.
    fn longest_path() -> String {
        if cfg!(windows) {
            let dirs = vec!["d".repeat(200); 20].join("/");
            let name = "f".repeat(4096 - dirs.len() - 1);
            format!("{dirs}/{name}")
        } else {
            "f".repeat(240)
        }
    }

    #[tokio::test]
    async fn retry_reuses_a_suffixed_file_at_the_path_limit() {
        let dest = tempdir();
        let long = longest_path();
        let taken = dest.join(&long);
        std::fs::create_dir_all(taken.parent().unwrap()).unwrap();
        std::fs::write(&taken, b"other").unwrap();
        let published = dest.join(format!("{long} (1)"));
        let entry = |path: &str, data: &[u8]| Entry {
            path: path.into(),
            size: data.len() as u64,
            hash: b3(data),
        };
        let entries = vec![entry(&long, b"hello"), entry("b", b"world")];

        let (s, r) = direct().await;
        let sender = async {
            let (_send, mut recv, offsets) = raw_sender(&s, entries.clone()).await;
            assert_eq!(offsets, [0, 0]);
            raw_stream(&s, 0, 0, b"hello").await;
            let ack = read_big::<Ctrl>(&mut recv).await.unwrap();
            assert!(matches!(ack, Ctrl::Ack { index: 0, ok: true }), "{ack:?}");
            s.close(0u32.into(), b"");
        };
        let (res, _) = tokio::join!(recv_files(&r, &dest, |_| {}), sender);
        assert!(res.is_err());
        assert_eq!(std::fs::read(&published).unwrap(), b"hello");

        let (s, r) = direct().await;
        let sender = async {
            let (_send, _recv, offsets) = raw_sender(&s, entries.clone()).await;
            assert_eq!(offsets, [5, 0]);
            raw_stream(&s, 0, 5, b"").await;
            raw_stream(&s, 1, 0, b"world").await;
            s.closed().await
        };
        let receiver = async {
            let res = recv_files(&r, &dest, |_| {}).await;
            r.close(0u32.into(), b"");
            res
        };
        let (res, _) = tokio::join!(receiver, sender);
        assert_eq!(res.unwrap(), [published, dest.join("b")]);
        assert!(!dest.join(format!("{long} (2)")).exists());
    }

    #[tokio::test]
    async fn files_out_of_manifest_order_are_rejected() {
        let dest = tempdir();
        let (s, r) = direct().await;
        let entry = |path: &str, data: &[u8]| Entry {
            path: path.into(),
            size: data.len() as u64,
            hash: b3(data),
        };
        let entries = vec![entry("a", b"abc"), entry("b", b"def")];
        let sender = async {
            let (_send, _recv, _o) = raw_sender(&s, entries).await;
            raw_stream(&s, 1, 0, b"def").await;
            raw_stream(&s, 0, 0, b"abc").await;
            let _ = s.closed().await;
        };
        let receiver = async {
            let res = recv_files(&r, &dest, |_| {}).await;
            r.close(0u32.into(), b"");
            res
        };
        let (res, _) = tokio::join!(receiver, sender);
        assert_eq!(res.unwrap_err().to_string(), "Göndericiden geçersiz veri.");
        assert!(!dest.join("b").exists());
    }

    #[tokio::test]
    async fn duplicate_index_rejected_by_receiver() {
        let dest = tempdir();
        let (s, r) = direct().await;
        let entries = vec![
            Entry {
                path: "a".into(),
                size: 3,
                hash: b3(b"abc"),
            },
            Entry {
                path: "b".into(),
                size: 3,
                hash: b3(b"def"),
            },
        ];
        let sender = async {
            let (_send, _recv, _o) = raw_sender(&s, entries).await;
            raw_stream(&s, 0, 0, b"abc").await;
            raw_stream(&s, 0, 0, b"abc").await;
            let _ = s.closed().await;
        };
        let (res, _) = tokio::join!(recv_files(&r, &dest, |_| {}), sender);
        assert_eq!(res.unwrap_err().to_string(), "Göndericiden geçersiz veri.");
        assert!(!dest.join("b").exists());
    }
}

#[tokio::test]
async fn waiting_sender_survives_idle_timeout() {
    let n = net().await;
    let ep = bind_endpoint().unwrap();
    let inv = &n.send_invite;
    let rv = rendezvous_connect(&ep, &inv.server, inv.pin, Some(inv.token))
        .await
        .unwrap();
    let id = Identity::generate().unwrap();
    let secret = RoomSecret::random();
    let o = offer(&ep, &id, &secret.key(), Role::Sender);
    let mut room = rendezvous_create(rv, secret.room_id(), o, 1, 1)
        .await
        .unwrap();
    let res = tokio::time::timeout(Duration::from_secs(35), room.next_peer()).await;
    assert!(
        res.is_err(),
        "rendezvous ended early: {:?}",
        res.map(|r| r.map(|p| p.map(|p| p.name)))
    );
}

/// Forwards UDP between the first client and `to` through a link with a limited rate, which drops
/// every other packet while its queue is full. That is what slow start causes at twice the rate.
#[cfg(not(windows))]
async fn bottleneck(
    to: std::net::SocketAddr,
    bytes_per_sec: f64,
    one_way: Duration,
) -> std::net::SocketAddr {
    use tokio::{sync::mpsc, time::Instant};
    const QUEUE: Duration = Duration::from_millis(100);
    let socket = || {
        let s = socket2::Socket::new(socket2::Domain::IPV4, socket2::Type::DGRAM, None).unwrap();
        let _ = s.set_recv_buffer_size(8 << 20);
        let _ = s.set_send_buffer_size(8 << 20);
        s.set_nonblocking(true).unwrap();
        s.bind(&std::net::SocketAddr::from(([127, 0, 0, 1], 0)).into())
            .unwrap();
        std::sync::Arc::new(tokio::net::UdpSocket::from_std(s.into()).unwrap())
    };
    let sock = socket();
    let addr = sock.local_addr().unwrap();
    let (tx, mut rx) = mpsc::unbounded_channel::<(Instant, Vec<u8>, std::net::SocketAddr)>();
    let out = sock.clone();
    tokio::spawn(async move {
        while let Some((at, data, dst)) = rx.recv().await {
            tokio::time::sleep_until(at).await;
            let _ = out.send_to(&data, dst).await;
        }
    });
    tokio::spawn(async move {
        let mut buf = vec![0; 65536];
        let mut client = None;
        let mut free_at = Instant::now();
        let mut odd = false;
        while let Ok((n, from)) = sock.recv_from(&mut buf).await {
            let now = Instant::now();
            let (at, dst) = if from == to {
                (now, client.unwrap())
            } else {
                client = Some(from);
                free_at = free_at.max(now);
                let full = free_at - now > QUEUE;
                odd = !odd;
                if full && odd {
                    continue;
                }
                free_at += Duration::from_secs_f64(n as f64 / bytes_per_sec);
                (free_at, to)
            };
            let _ = tx.send((at + one_way, buf[..n].to_vec(), dst));
        }
    });
    addr
}

/// A peer connection from the sender to the receiver through `bottleneck`.
#[cfg(not(windows))]
async fn linked(bytes_per_sec: f64, one_way: Duration) -> (quinn::Connection, quinn::Connection) {
    let (s_ep, r_ep) = (bind_endpoint().unwrap(), bind_endpoint().unwrap());
    let (s_id, r_id) = (Identity::generate().unwrap(), Identity::generate().unwrap());
    let transport = || std::sync::Arc::new(p2ps_proto::peer_transport());
    let alpn = p2ps_proto::ALPN_PEER;
    let mut sc = p2ps_proto::server_config(&r_id, alpn, Some(s_id.fp)).unwrap();
    sc.transport_config(transport());
    r_ep.set_server_config(Some(sc));
    let mut cc = p2ps_proto::client_config(r_id.fp, alpn, Some(&s_id)).unwrap();
    cc.transport_config(transport());
    let port = r_ep.local_addr().unwrap().port();
    let link = bottleneck(([127, 0, 0, 1], port).into(), bytes_per_sec, one_way).await;
    tokio::join!(
        async { s_ep.connect_with(cc, link, "p2ps").unwrap().await.unwrap() },
        async { r_ep.accept().await.unwrap().await.unwrap() }
    )
}

#[cfg(not(windows))]
#[tokio::test(flavor = "multi_thread")]
async fn transfer_survives_a_slow_start_that_overfills_the_link() {
    let (c, r) = linked(20e6, Duration::from_millis(50)).await;
    const SIZE: usize = 60 << 20;
    let send = async {
        let mut s = c.open_uni().await.unwrap();
        let block = vec![7; 1 << 20];
        for _ in 0..SIZE >> 20 {
            s.write_all(&block).await?;
        }
        s.finish().unwrap();
        c.closed().await;
        anyhow::Ok(())
    };
    let recv = async {
        let mut s = r.accept_uni().await.unwrap();
        let (mut n, start) = (0, Instant::now());
        while let Some(chunk) = s.read_chunk(1 << 20).await? {
            n += chunk.len();
        }
        r.close(0u32.into(), b"");
        println!("{:.1} MB/s", n as f64 / 1e6 / start.elapsed().as_secs_f64());
        anyhow::Ok(n)
    };
    let (sent, got) = tokio::join!(send, recv);
    assert_eq!(got.unwrap(), SIZE);
    sent.unwrap();
}

#[cfg(not(windows))]
#[tokio::test(flavor = "multi_thread")]
async fn a_file_is_not_limited_to_one_stream_window_per_round_trip() {
    // One stream carries at most its 2 MiB window per 400 ms round trip here: 5.2 MB/s.
    let (s, r) = linked(30e6, Duration::from_millis(200)).await;
    const SIZE: usize = 64 << 20;
    let (src, dest) = (tempdir(), tempdir());
    let data: Vec<u8> = (0..SIZE).map(|i| (i % 251) as u8).collect();
    std::fs::write(src.join("big"), &data).unwrap();
    let cancel = std::sync::atomic::AtomicBool::new(false);
    let (entries, sources) = p2ps::build_manifest(&[src.join("big")], &cancel, |_, _| {}).unwrap();
    let times = std::sync::Mutex::new((None, None));
    let (sent, got) = tokio::join!(
        p2ps::send_files(&s, &entries, &sources, |_| {}),
        p2ps::recv_files(&r, &dest, |p| {
            let mut t = times.lock().unwrap();
            if p.done >= p.total / 2 && t.0.is_none() {
                t.0 = Some(Instant::now());
            }
            if p.done == p.total {
                t.1 = Some(Instant::now());
            }
        })
    );
    sent.unwrap();
    got.unwrap();
    let (Some(half), Some(end)) = *times.lock().unwrap() else {
        panic!("no progress")
    };
    // The second half, after the connection has sped up.
    let rate = (SIZE / 2) as f64 / 1e6 / (end - half).as_secs_f64();
    println!("{rate:.1} MB/s");
    assert!(rate > 10.0, "{rate:.1} MB/s");
    assert!(std::fs::read(dest.join("big")).unwrap() == data);
}
