use std::{
    collections::HashMap,
    net::{IpAddr, SocketAddr},
    time::{Duration, Instant},
};

use p2ps_proto::{ErrorCode, PeerOffer};
use tokio::sync::mpsc;

pub const ROOM_TTL: Duration = Duration::from_secs(600);
pub const ROOMS_PER_TOKEN: usize = 3;
pub const MAX_ROOMS: usize = 1000;

pub type Notify = mpsc::UnboundedSender<(Vec<SocketAddr>, PeerOffer)>;

#[derive(Clone)]
pub struct Pairing {
    pub sender_token: String,
    /// The address of the sender's session comes first.
    pub sender_observed: Vec<SocketAddr>,
    pub sender_offer: PeerOffer,
}

/// How many receivers a room admits in total and from one address group.
#[derive(Clone, Copy)]
pub struct Capacity {
    pub receivers: u8,
    pub per_ip: u8,
}

struct Room {
    pairing: Pairing,
    owner: [u8; 32],
    id: u64,
    notify: Notify,
    created: Instant,
    capacity: Capacity,
    joined: HashMap<IpAddr, u8>,
}

impl Room {
    fn alive(&self, now: Instant) -> bool {
        now.saturating_duration_since(self.created) < ROOM_TTL && !self.notify.is_closed()
    }

    fn admitted(&self) -> u8 {
        self.joined.values().sum()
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
        observed: Vec<SocketAddr>,
        offer: PeerOffer,
        capacity: Capacity,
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
                capacity,
                joined: HashMap::new(),
            },
        );
        Ok(self.next_id)
    }

    /// Hands the receiver's offer to the sender; `group` is the receiver's address group.
    /// The room closes once its last receiver has joined.
    pub fn join(
        &mut self,
        room: &[u8; 32],
        group: IpAddr,
        observed: Vec<SocketAddr>,
        offer: PeerOffer,
        now: Instant,
    ) -> Result<Pairing, ErrorCode> {
        let r = self.rooms.get_mut(room).ok_or(ErrorCode::NoRoom)?;
        if !r.alive(now) {
            self.rooms.remove(room);
            return Err(ErrorCode::NoRoom);
        }
        if r.joined.get(&group).copied().unwrap_or(0) >= r.capacity.per_ip {
            return Err(ErrorCode::Full);
        }
        if r.notify.send((observed, offer)).is_err() {
            self.rooms.remove(room);
            return Err(ErrorCode::NoRoom);
        }
        *r.joined.entry(group).or_default() += 1;
        let pairing = r.pairing.clone();
        if r.admitted() >= r.capacity.receivers {
            self.rooms.remove(room);
        }
        Ok(pairing)
    }

    pub fn expire(&mut self, now: Instant) -> usize {
        let before = self.rooms.len();
        self.rooms.retain(|_, r| r.alive(now));
        before - self.rooms.len()
    }

    /// Open rooms, oldest first.
    #[cfg(unix)]
    pub fn list(&self, now: Instant) -> Vec<crate::status::RoomInfo> {
        let mut v: Vec<_> = self
            .rooms
            .values()
            .filter(|r| r.alive(now))
            .map(|r| crate::status::RoomInfo {
                token: r.pairing.sender_token.clone(),
                ip: r.pairing.sender_observed[0].ip(),
                admitted: r.admitted(),
                receivers: r.capacity.receivers,
                per_ip: r.capacity.per_ip,
                age: now.saturating_duration_since(r.created),
            })
            .collect();
        v.sort_by_key(|r| std::cmp::Reverse(r.age));
        v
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

    fn addr() -> Vec<SocketAddr> {
        vec!["203.0.113.1:5000".parse().unwrap()]
    }

    fn ip(n: u8) -> IpAddr {
        IpAddr::from([198, 51, 100, n])
    }

    const ONE: Capacity = Capacity {
        receivers: 1,
        per_ip: 1,
    };

    fn open(
        r: &mut Rooms,
        room: [u8; 32],
        cap: Capacity,
        now: Instant,
    ) -> (u64, mpsc::UnboundedReceiver<(Vec<SocketAddr>, PeerOffer)>) {
        let (tx, rx) = mpsc::unbounded_channel();
        let id = r
            .create(room, "ali", [1; 32], addr(), offer(), cap, tx, now)
            .unwrap();
        (id, rx)
    }

    fn create(r: &mut Rooms, id: u32, token: &str, now: Instant) -> Result<(), ErrorCode> {
        let mut room = [0u8; 32];
        room[..4].copy_from_slice(&id.to_be_bytes());
        let (tx, rx) = mpsc::unbounded_channel();
        std::mem::forget(rx);
        r.create(room, token, [0; 32], addr(), offer(), ONE, tx, now)
            .map(|_| ())
    }

    fn join(
        r: &mut Rooms,
        room: [u8; 32],
        from: IpAddr,
        now: Instant,
    ) -> Result<Pairing, ErrorCode> {
        r.join(&room, from, addr(), offer(), now)
    }

    #[test]
    fn single_receiver_room_closes_after_join() {
        let mut r = Rooms::default();
        let t = Instant::now();
        let (_, mut rx) = open(&mut r, [9; 32], ONE, t);
        let p = join(&mut r, [9; 32], ip(1), t).unwrap();
        assert_eq!(p.sender_token, "ali");
        assert_eq!(p.sender_offer, offer());
        assert!(rx.try_recv().is_ok());
        assert_eq!(
            join(&mut r, [9; 32], ip(2), t).err(),
            Some(ErrorCode::NoRoom)
        );
        assert!(r.is_empty());
    }

    #[test]
    fn capacity_counts_receivers_and_address_groups() {
        let mut r = Rooms::default();
        let t = Instant::now();
        let cap = Capacity {
            receivers: 3,
            per_ip: 2,
        };
        let (_, mut rx) = open(&mut r, [9; 32], cap, t);
        join(&mut r, [9; 32], ip(1), t).unwrap();
        join(&mut r, [9; 32], ip(1), t).unwrap();
        assert_eq!(join(&mut r, [9; 32], ip(1), t).err(), Some(ErrorCode::Full));
        join(&mut r, [9; 32], ip(2), t).unwrap();
        assert!(r.is_empty());
        for _ in 0..3 {
            assert!(rx.try_recv().is_ok());
        }
    }

    #[test]
    fn closed_sender_means_no_room() {
        let mut r = Rooms::default();
        let t = Instant::now();
        let (_, rx) = open(&mut r, [9; 32], ONE, t);
        drop(rx);
        assert_eq!(
            join(&mut r, [9; 32], ip(1), t).err(),
            Some(ErrorCode::NoRoom)
        );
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
        let (_, _rx) = open(&mut r, [9; 32], ONE, t);
        let later = t + Duration::from_secs(601);
        assert_eq!(
            join(&mut r, [9; 32], ip(1), later).err(),
            Some(ErrorCode::NoRoom)
        );
        let (_, _rx2) = open(&mut r, [8; 32], ONE, t);
        assert_eq!(r.expire(later), 1);
        create(&mut r, 1, "ali", later).unwrap();
    }

    #[test]
    fn cancel_only_own_instance() {
        let mut r = Rooms::default();
        let t = Instant::now();
        let (old, _rx) = open(&mut r, [9; 32], ONE, t);
        let later = t + Duration::from_secs(601);
        r.expire(later);
        let (new, _rx2) = open(&mut r, [9; 32], ONE, later);
        r.cancel(&[9; 32], old);
        assert_eq!(r.len(), 1);
        r.cancel(&[9; 32], new);
        assert!(r.is_empty());
    }

    #[test]
    fn revoke_drops_rooms_and_notifies() {
        let mut r = Rooms::default();
        let t = Instant::now();
        let (tx, mut rx) = mpsc::unbounded_channel();
        r.create([9; 32], "ali", [1; 32], addr(), offer(), ONE, tx, t)
            .unwrap();
        let (tx2, _rx2) = mpsc::unbounded_channel();
        r.create([8; 32], "ali", [2; 32], addr(), offer(), ONE, tx2, t)
            .unwrap();
        assert_eq!(r.retain_owners(|o| *o != [1; 32]), 1);
        assert_eq!(rx.try_recv(), Err(mpsc::error::TryRecvError::Disconnected));
        assert_eq!(r.len(), 1);
    }
}
