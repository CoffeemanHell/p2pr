use data_encoding::BASE32_NOPAD;
use serde::{Deserialize, Serialize};

const PREFIX: &str = "p2ps1:";
const TICKET_PREFIX: &str = "p2ps-room:";

fn encode<T: Serialize>(prefix: &str, v: &T) -> String {
    let body = postcard::to_stdvec(v).expect("serializes");
    format!("{prefix}{}", BASE32_NOPAD.encode(&body))
}

fn decode<T: for<'a> Deserialize<'a>>(prefix: &str, s: &str) -> Option<T> {
    let body = s.trim().strip_prefix(prefix)?.to_ascii_uppercase();
    postcard::from_bytes(&BASE32_NOPAD.decode(body.as_bytes()).ok()?).ok()
}

fn valid_server(s: &str) -> bool {
    !s.is_empty() && s.len() <= 255
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct Invite {
    pub server: String,
    pub pin: [u8; 32],
    pub token: [u8; 32],
}

impl Invite {
    pub fn encode(&self) -> String {
        encode(PREFIX, self)
    }

    pub fn decode(s: &str) -> Option<Self> {
        decode::<Self>(PREFIX, s).filter(|i| valid_server(&i.server))
    }
}

/// Everything a receiver needs to join one room: where the server is, how to trust it, the room
/// secret, and the sender's certificate fingerprint.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct Ticket {
    pub server: String,
    pub pin: [u8; 32],
    pub secret: [u8; 16],
    /// Every receiver knows the room secret, so only this proves which offer is the sender's.
    pub sender: [u8; 32],
}

impl Ticket {
    pub fn encode(&self) -> String {
        encode(TICKET_PREFIX, self)
    }

    pub fn decode(s: &str) -> Option<Self> {
        decode::<Self>(TICKET_PREFIX, s).filter(|t| valid_server(&t.server))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn invite_roundtrip() {
        let i = Invite {
            server: "p2p.example.org:7700".into(),
            pin: [4; 32],
            token: [5; 32],
        };
        let s = i.encode();
        assert!(s.starts_with("p2ps1:"));
        assert_eq!(Invite::decode(&format!(" {s}\n")).unwrap().token, [5; 32]);
        assert!(Invite::decode("p2ps1:garbage").is_none());
    }

    #[test]
    fn ticket_roundtrip_and_prefixes_do_not_mix() {
        let t = Ticket {
            server: "p2p.example.org:7700".into(),
            pin: [4; 32],
            secret: [6; 16],
            sender: [7; 32],
        };
        let s = t.encode();
        let body = s.strip_prefix("p2ps-room:").unwrap();
        assert_eq!(
            Ticket::decode(&format!(" p2ps-room:{} ", body.to_lowercase())),
            Some(t)
        );
        assert!(Invite::decode(&s).is_none());
        let inv = Invite {
            server: "x:1".into(),
            pin: [0; 32],
            token: [0; 32],
        };
        assert!(Ticket::decode(&inv.encode()).is_none());
    }
}
