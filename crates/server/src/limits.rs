use std::{
    collections::HashMap,
    net::IpAddr,
    time::{Duration, Instant},
};

pub const MAX_KEYS: usize = 100_000;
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
            .is_some_and(|k| k.failed_joins.hit(now, HOUR, FAILED_JOINS_PER_HOUR))
    }

    pub fn join_blocked(&mut self, ip: IpAddr, now: Instant) -> bool {
        self.key(ip)
            .is_none_or(|k| k.failed_joins.exceeded(now, HOUR, FAILED_JOINS_PER_HOUR))
    }

    pub fn allow_handshake(&mut self, ip: IpAddr, now: Instant) -> bool {
        let Some(k) = self.key(ip) else { return false };
        !k.failed_hello.exceeded(now, MINUTE, FAILED_HELLO_PER_MIN)
            && k.handshakes.hit(now, MINUTE, HANDSHAKES_PER_MIN)
    }

    pub fn note_failed_hello(&mut self, ip: IpAddr, now: Instant) -> bool {
        self.key(ip)
            .is_some_and(|k| k.failed_hello.hit(now, MINUTE, FAILED_HELLO_PER_MIN))
    }

    pub fn begin_unauth(&mut self, ip: IpAddr) -> bool {
        let Some(k) = self.key(ip) else { return false };
        if k.unauth >= UNAUTH_PER_KEY {
            return false;
        }
        k.unauth += 1;
        true
    }

    pub fn end_unauth(&mut self, ip: IpAddr) {
        if let Some(k) = self.keys.get_mut(&limit_key(ip)) {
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

    fn key(&mut self, ip: IpAddr) -> Option<&mut KeyState> {
        let key = limit_key(ip);
        if !self.keys.contains_key(&key) && self.keys.len() >= MAX_KEYS {
            return None;
        }
        Some(self.keys.entry(key).or_default())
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
            assert!(l.allow_handshake(IpAddr::V4(i.into()), t));
        }
        assert!(!l.allow_handshake(IpAddr::V4(u32::MAX.into()), t));
        assert!(l.allow_handshake(IpAddr::V4(0u32.into()), t));
        l.gc(t + Duration::from_secs(120));
        assert!(l.allow_handshake(IpAddr::V4(u32::MAX.into()), t + Duration::from_secs(120)));
    }

    #[test]
    fn unauth_concurrency_per_key() {
        let mut l = Limits::default();
        let ip: IpAddr = "203.0.113.1".parse().unwrap();
        for _ in 0..5 {
            assert!(l.begin_unauth(ip));
        }
        assert!(!l.begin_unauth(ip));
        l.end_unauth(ip);
        assert!(l.begin_unauth(ip));
    }
}
