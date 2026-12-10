use std::{
    collections::HashMap,
    net::IpAddr,
    time::{Duration, Instant},
};

pub const MAX_KEYS: usize = 100_000;
/// Address groups that do not fit in a full table share this one entry, as in the nftables rules.
const UNTRACKED: IpAddr = IpAddr::V6(std::net::Ipv6Addr::UNSPECIFIED);
const HOUR: Duration = Duration::from_secs(3600);
const MINUTE: Duration = Duration::from_secs(60);
pub const ROOMS_PER_HOUR: u32 = 30;
pub const FAILED_JOINS_PER_HOUR: u32 = 20;
pub const HANDSHAKES_PER_MIN: u32 = 30;
pub const FAILED_HELLO_PER_MIN: u32 = 10;
pub const UNAUTH_PER_KEY: u32 = 5;

#[derive(Default, Clone, Copy)]
pub struct Window {
    start: Option<Instant>,
    count: u32,
}

impl Window {
    pub fn hit(&mut self, now: Instant, period: Duration, max: u32) -> bool {
        if self.expired(now, period) {
            *self = Self {
                start: Some(now),
                count: 0,
            };
        }
        if self.count >= max {
            return false;
        }
        self.count += 1;
        true
    }

    fn exceeded(&self, now: Instant, period: Duration, max: u32) -> bool {
        !self.expired(now, period) && self.count >= max
    }

    fn expired(&self, now: Instant, period: Duration) -> bool {
        self.start
            .is_none_or(|s| now.saturating_duration_since(s) >= period)
    }
}

pub fn limit_key(ip: IpAddr) -> IpAddr {
    match ip.to_canonical() {
        IpAddr::V6(v6) => {
            let s = v6.segments();
            IpAddr::V6([s[0], s[1], s[2], s[3], 0, 0, 0, 0].into())
        }
        v4 => v4,
    }
}

#[derive(Default)]
struct KeyState {
    handshakes: Window,
    failed_hello: Window,
    failed_joins: Window,
    unauth: u32,
}

#[derive(Default)]
struct TokenState {
    rooms: Window,
}

#[derive(Default)]
pub struct Limits {
    keys: HashMap<IpAddr, KeyState>,
    tokens: HashMap<String, TokenState>,
}

impl Limits {
    pub fn allow_create(&mut self, token: &str, now: Instant) -> bool {
        self.token(token).rooms.hit(now, HOUR, ROOMS_PER_HOUR)
    }

    /// Counts a join that named no live room; false once the address group is over its quota.
    pub fn note_failed_join(&mut self, ip: IpAddr, now: Instant) -> bool {
        self.key(ip)
            .1
            .failed_joins
            .hit(now, HOUR, FAILED_JOINS_PER_HOUR)
    }

    pub fn join_blocked(&mut self, ip: IpAddr, now: Instant) -> bool {
        self.key(ip)
            .1
            .failed_joins
            .exceeded(now, HOUR, FAILED_JOINS_PER_HOUR)
    }

    pub fn allow_handshake(&mut self, ip: IpAddr, now: Instant) -> bool {
        let k = self.key(ip).1;
        !k.failed_hello.exceeded(now, MINUTE, FAILED_HELLO_PER_MIN)
            && k.handshakes.hit(now, MINUTE, HANDSHAKES_PER_MIN)
    }

    pub fn note_failed_hello(&mut self, ip: IpAddr, now: Instant) -> bool {
        self.key(ip)
            .1
            .failed_hello
            .hit(now, MINUTE, FAILED_HELLO_PER_MIN)
    }

    /// Returns the entry charged, to be passed back to `end_unauth`.
    pub fn begin_unauth(&mut self, ip: IpAddr) -> Option<IpAddr> {
        let (slot, k) = self.key(ip);
        if k.unauth >= UNAUTH_PER_KEY {
            return None;
        }
        k.unauth += 1;
        Some(slot)
    }

    pub fn end_unauth(&mut self, slot: IpAddr) {
        if let Some(k) = self.keys.get_mut(&slot) {
            k.unauth = k.unauth.saturating_sub(1);
        }
    }

    pub fn gc(&mut self, now: Instant) {
        self.keys.retain(|_, k| {
            k.unauth > 0
                || !k.handshakes.expired(now, MINUTE)
                || !k.failed_hello.expired(now, MINUTE)
                || !k.failed_joins.expired(now, HOUR)
        });
        self.tokens.retain(|_, t| !t.rooms.expired(now, HOUR));
    }

    fn key(&mut self, ip: IpAddr) -> (IpAddr, &mut KeyState) {
        let mut key = limit_key(ip);
        if !self.keys.contains_key(&key) && self.keys.len() >= MAX_KEYS {
            key = UNTRACKED;
        }
        (key, self.keys.entry(key).or_default())
    }

    fn token(&mut self, token: &str) -> &mut TokenState {
        self.tokens.entry(token.to_string()).or_default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hourly_create_limit() {
        let mut l = Limits::default();
        let t = Instant::now();
        for _ in 0..30 {
            assert!(l.allow_create("ali", t));
        }
        assert!(!l.allow_create("ali", t));
        assert!(l.allow_create("veli", t));
        assert!(l.allow_create("ali", t + Duration::from_secs(3601)));
    }

    #[test]
    fn failed_join_limit_per_address_group() {
        let mut l = Limits::default();
        let t = Instant::now();
        let ip: IpAddr = "203.0.113.1".parse().unwrap();
        for _ in 0..20 {
            assert!(!l.join_blocked(ip, t));
            assert!(l.note_failed_join(ip, t));
        }
        assert!(l.join_blocked(ip, t));
        assert!(!l.note_failed_join(ip, t));
        assert!(!l.join_blocked("203.0.113.2".parse().unwrap(), t));
        assert!(!l.join_blocked(ip, t + Duration::from_secs(3601)));
    }

    #[test]
    fn failed_hello_limit() {
        let mut l = Limits::default();
        let t = Instant::now();
        let ip: IpAddr = "203.0.113.1".parse().unwrap();
        for _ in 0..10 {
            assert!(l.note_failed_hello(ip, t));
        }
        assert!(!l.note_failed_hello(ip, t));
        assert!(!l.allow_handshake(ip, t));
    }

    #[test]
    fn ipv6_grouped_by_64() {
        let a: IpAddr = "2001:db8:1:2::1".parse().unwrap();
        let b: IpAddr = "2001:db8:1:2:ffff::9".parse().unwrap();
        let c: IpAddr = "2001:db8:1:3::1".parse().unwrap();
        assert_eq!(limit_key(a), limit_key(b));
        assert_ne!(limit_key(a), limit_key(c));
        assert_eq!(
            limit_key("::ffff:10.0.0.1".parse().unwrap()),
            "10.0.0.1".parse::<IpAddr>().unwrap()
        );
        let mut l = Limits::default();
        let t = Instant::now();
        for i in 0..30u16 {
            let ip: IpAddr = format!("2001:db8:1:2::{:x}", i + 1).parse().unwrap();
            assert!(l.allow_handshake(ip, t));
        }
        assert!(!l.allow_handshake("2001:db8:1:2::ffff".parse().unwrap(), t));
        assert!(l.allow_handshake(c, t));
    }

    #[test]
    fn key_table_is_capped() {
        let mut l = Limits::default();
        let t = Instant::now();
        for i in 0..MAX_KEYS as u32 {
            assert!(l.note_failed_join(IpAddr::V4(i.into()), t));
        }
        // Untracked groups share one quota instead of being locked out for the hour.
        let late = |i: u32| IpAddr::V4((u32::MAX - i).into());
        for i in 0..FAILED_JOINS_PER_HOUR {
            assert!(!l.join_blocked(late(i), t));
            assert!(l.note_failed_join(late(i), t));
        }
        assert!(l.join_blocked(late(99), t));
        assert!(!l.join_blocked(IpAddr::V4(0u32.into()), t));
        assert_eq!(l.keys.len(), MAX_KEYS + 1);
        let slot = l.begin_unauth(late(1)).unwrap();
        assert_eq!(slot, UNTRACKED);
        l.gc(t + Duration::from_secs(3601));
        l.end_unauth(slot);
        assert!(!l.join_blocked(late(0), t + Duration::from_secs(3601)));
    }

    #[test]
    fn unauth_concurrency_per_key() {
        let mut l = Limits::default();
        let ip: IpAddr = "203.0.113.1".parse().unwrap();
        let mut slot = None;
        for _ in 0..5 {
            slot = l.begin_unauth(ip);
            assert!(slot.is_some());
        }
        assert!(l.begin_unauth(ip).is_none());
        l.end_unauth(slot.unwrap());
        assert!(l.begin_unauth(ip).is_some());
    }
}
