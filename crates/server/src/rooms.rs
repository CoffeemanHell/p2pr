use std::{
    collections::HashMap,
    net::SocketAddr,
    time::{Duration, Instant},
};

use p2ps_proto::{ErrorCode, PeerOffer};
use tokio::sync::oneshot;

pub const ROOM_TTL: Duration = Duration::from_secs(600);
pub const ROOMS_PER_TOKEN: usize = 3;
pub const MAX_ROOMS: usize = 1000;

pub type Notify = oneshot::Sender<(SocketAddr, PeerOffer, String)>;

pub struct Pairing {
    pub sender_token: String,
    pub sender_observed: SocketAddr,
    pub sender_offer: PeerOffer,
}

struct Room {
    pairing: Pairing,
    owner: [u8; 32],
    id: u64,
    notify: Notify,
    created: Instant,
}

impl Room {
    fn alive(&self, now: Instant) -> bool {
        now.saturating_duration_since(self.created) < ROOM_TTL
    }
}

#[derive(Default)]
pub struct Rooms {
    rooms: HashMap<[u8; 32], Room>,
    next_id: u64,
}

impl Rooms {
    /// `owner` identifies the credential (token digest); the returned id identifies this room instance.
    #[allow(clippy::too_many_arguments)]
    pub fn create(
        &mut self,
        room: [u8; 32],
        token: &str,
        owner: [u8; 32],
        observed: SocketAddr,
        offer: PeerOffer,
        notify: Notify,
        now: Instant,
    ) -> Result<u64, ErrorCode> {
        self.expire(now);
        if self
            .rooms
            .values()
            .filter(|r| r.pairing.sender_token == token)
            .count()
            >= ROOMS_PER_TOKEN
        {
            return Err(ErrorCode::RateLimited);
        }
        if self.rooms.len() >= MAX_ROOMS || self.rooms.contains_key(&room) {
            return Err(ErrorCode::Busy);
        }
        self.next_id += 1;
        let pairing = Pairing {
            sender_token: token.to_string(),
            sender_observed: observed,
            sender_offer: offer,
        };
        self.rooms.insert(
            room,
            Room {
                pairing,
                owner,
                id: self.next_id,
                notify,
                created: now,
            },
        );
        Ok(self.next_id)
    }

    pub fn join(&mut self, room: &[u8; 32], now: Instant) -> Option<(Pairing, Notify)> {
        let r = self.rooms.remove(room)?;
        r.alive(now).then_some((r.pairing, r.notify))
    }

    pub fn expire(&mut self, now: Instant) -> usize {
        let before = self.rooms.len();
        self.rooms.retain(|_, r| r.alive(now));
        before - self.rooms.len()
    }

    pub fn retain_owners(&mut self, keep: impl Fn(&[u8; 32]) -> bool) -> usize {
        let before = self.rooms.len();
        self.rooms.retain(|_, r| keep(&r.owner));
        before - self.rooms.len()
    }

    pub fn cancel(&mut self, room: &[u8; 32], id: u64) {
        if self.rooms.get(room).is_some_and(|r| r.id == id) {
            self.rooms.remove(room);
        }
    }

    pub fn len(&self) -> usize {
        self.rooms.len()
    }
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn offer() -> PeerOffer {
        PeerOffer {
            fp: [1; 32],
            mac: [2; 32],
            local_addrs: vec![],
        }
    }

    fn addr() -> SocketAddr {
        "203.0.113.1:5000".parse().unwrap()
    }

    fn create(r: &mut Rooms, id: u32, token: &str, now: Instant) -> Result<(), ErrorCode> {
        let mut room = [0u8; 32];
        room[..4].copy_from_slice(&id.to_be_bytes());
        let (tx, _rx) = oneshot::channel();
        r.create(room, token, [0; 32], addr(), offer(), tx, now)
            .map(|_| ())
    }

    #[test]
    fn create_join_is_one_shot() {
        let mut r = Rooms::default();
        let t = Instant::now();
        let (tx, _rx) = oneshot::channel();
        r.create([9; 32], "ali", [1; 32], addr(), offer(), tx, t)
            .unwrap();
        let (p, _n) = r.join(&[9; 32], t).unwrap();
        assert_eq!(p.sender_token, "ali");
        assert_eq!(p.sender_offer, offer());
        assert!(r.join(&[9; 32], t).is_none());
        assert!(r.is_empty());
    }

    #[test]
    fn per_token_concurrency_cap() {
        let mut r = Rooms::default();
        let t = Instant::now();
        for i in 0..3 {
            create(&mut r, i, "ali", t).unwrap();
        }
        assert_eq!(create(&mut r, 3, "ali", t), Err(ErrorCode::RateLimited));
        create(&mut r, 4, "veli", t).unwrap();
    }

    #[test]
    fn duplicate_room_busy() {
        let mut r = Rooms::default();
        let t = Instant::now();
        create(&mut r, 1, "ali", t).unwrap();
        assert_eq!(create(&mut r, 1, "veli", t), Err(ErrorCode::Busy));
    }

    #[test]
    fn global_cap() {
        let mut r = Rooms::default();
        let t = Instant::now();
        for i in 0..1000u32 {
            create(&mut r, i, &format!("t{}", i / 3), t).unwrap();
        }
        assert_eq!(create(&mut r, 5000, "new", t), Err(ErrorCode::Busy));
    }

    #[test]
    fn ttl_expiry() {
        let mut r = Rooms::default();
        let t = Instant::now();
        let (tx, _rx) = oneshot::channel();
        r.create([9; 32], "ali", [1; 32], addr(), offer(), tx, t)
            .unwrap();
        let later = t + Duration::from_secs(601);
        assert_eq!(r.expire(later), 1);
        assert!(r.join(&[9; 32], later).is_none());
        create(&mut r, 1, "ali", later).unwrap();
    }

    #[test]
    fn join_after_ttl_without_expire_fails() {
        let mut r = Rooms::default();
        let t = Instant::now();
        let (tx, _rx) = oneshot::channel();
        r.create([9; 32], "ali", [1; 32], addr(), offer(), tx, t)
            .unwrap();
        assert!(r.join(&[9; 32], t + Duration::from_secs(601)).is_none());
    }

    #[test]
    fn cancel_only_own_instance() {
        let mut r = Rooms::default();
        let t = Instant::now();
        let (tx, _rx) = oneshot::channel();
        let old = r
            .create([9; 32], "ali", [1; 32], addr(), offer(), tx, t)
            .unwrap();
        let later = t + Duration::from_secs(601);
        r.expire(later);
        let (tx, _rx) = oneshot::channel();
        let new = r
            .create([9; 32], "ali", [1; 32], addr(), offer(), tx, later)
            .unwrap();
        r.cancel(&[9; 32], old);
        assert_eq!(r.len(), 1);
        r.cancel(&[9; 32], new);
        assert!(r.is_empty());
    }

    #[test]
    fn revoke_drops_rooms_and_notifies() {
        let mut r = Rooms::default();
        let (tx, mut rx) = oneshot::channel();
        r.create([9; 32], "ali", [1; 32], addr(), offer(), tx, Instant::now())
            .unwrap();
        let (tx2, _rx2) = oneshot::channel();
        r.create(
            [8; 32],
            "ali",
            [2; 32],
            addr(),
            offer(),
            tx2,
            Instant::now(),
        )
        .unwrap();
        assert_eq!(r.retain_owners(|o| *o != [1; 32]), 1);
        assert_eq!(rx.try_recv(), Err(oneshot::error::TryRecvError::Closed));
        assert_eq!(r.len(), 1);
    }
}
