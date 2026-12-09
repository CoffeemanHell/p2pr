use std::sync::LazyLock;

use data_encoding::Encoding;
use ring::rand::{SecureRandom, SystemRandom};

pub struct RoomSecret(pub [u8; 16]);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Role {
    Sender = 0,
    Receiver = 1,
}

const CODE_LEN: usize = 26;

static CROCKFORD: LazyLock<Encoding> = LazyLock::new(|| {
    let mut spec = data_encoding::Specification::new();
    spec.symbols.push_str("0123456789ABCDEFGHJKMNPQRSTVWXYZ");
    spec.translate.from.push_str("abcdefghjkmnpqrstvwxyzoOiIlL");
    spec.translate.to.push_str("ABCDEFGHJKMNPQRSTVWXYZ001111");
    spec.check_trailing_bits = true;
    spec.encoding().expect("valid base32 spec")
});

impl RoomSecret {
    pub fn random() -> Self {
        let mut b = [0u8; 16];
        SystemRandom::new().fill(&mut b).expect("system RNG");
        Self(b)
    }

    pub fn to_code(&self) -> String {
        let s = CROCKFORD.encode(&self.0);
        [&s[0..5], &s[5..10], &s[10..15], &s[15..20], &s[20..]].join("-")
    }

    pub fn parse_code(s: &str) -> Option<Self> {
        let clean: String = s
            .chars()
            .filter(|c| !c.is_whitespace() && *c != '-')
            .collect();
        if clean.len() != CODE_LEN {
            return None;
        }
        CROCKFORD
            .decode(clean.as_bytes())
            .ok()?
            .try_into()
            .ok()
            .map(Self)
    }

    pub fn room_id(&self) -> [u8; 32] {
        blake3::derive_key("p2ps v1 room", &self.0)
    }

    pub fn key(&self) -> [u8; 32] {
        blake3::derive_key("p2ps v1 key", &self.0)
    }
}

pub fn peer_mac(key: &[u8; 32], role: Role, fp: &[u8; 32]) -> [u8; 32] {
    let mut h = blake3::Hasher::new_keyed(key);
    h.update(&[role as u8]);
    h.update(fp);
    *h.finalize().as_bytes()
}

pub fn verify_peer_mac(key: &[u8; 32], role: Role, fp: &[u8; 32], mac: &[u8; 32]) -> bool {
    blake3::Hash::from(peer_mac(key, role, fp)) == blake3::Hash::from(*mac)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn code_roundtrip() {
        let s = RoomSecret::random();
        let c = s.to_code();
        assert_eq!(c.len(), 30);
        assert_eq!(c.matches('-').count(), 4);
        assert_eq!(RoomSecret::parse_code(&c).unwrap().room_id(), s.room_id());
    }

    #[test]
    fn code_parse_is_forgiving() {
        let s = RoomSecret([0u8; 16]);
        let c = s.to_code();
        let messy = format!(
            "  {} ",
            c.replace('0', "o").replace('-', " ").to_lowercase()
        );
        assert_eq!(RoomSecret::parse_code(&messy).unwrap().0, [0u8; 16]);
        let s = RoomSecret([0xff; 16]);
        let c = s.to_code().replace('1', "l");
        assert_eq!(RoomSecret::parse_code(&c).map(|r| r.0), Some([0xff; 16]));
        assert!(RoomSecret::parse_code("ABC").is_none());
        assert!(RoomSecret::parse_code(&"U".repeat(26)).is_none());
    }

    #[test]
    fn room_id_and_key_differ_and_are_stable() {
        let s = RoomSecret([7u8; 16]);
        assert_ne!(s.room_id(), s.key());
        assert_eq!(s.room_id(), blake3::derive_key("p2ps v1 room", &[7u8; 16]));
    }

    #[test]
    fn mac_binds_role_and_fp() {
        let k = [1u8; 32];
        let fp = [2u8; 32];
        let m = peer_mac(&k, Role::Sender, &fp);
        assert!(verify_peer_mac(&k, Role::Sender, &fp, &m));
        assert!(!verify_peer_mac(&k, Role::Receiver, &fp, &m));
        assert!(!verify_peer_mac(&[9u8; 32], Role::Sender, &fp, &m));
    }
}
