use ring::rand::{SecureRandom, SystemRandom};

pub struct RoomSecret(pub [u8; 16]);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Role {
    Sender = 0,
    Receiver = 1,
}

impl RoomSecret {
    pub fn random() -> Self {
        let mut b = [0u8; 16];
        SystemRandom::new().fill(&mut b).expect("system RNG");
        Self(b)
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
