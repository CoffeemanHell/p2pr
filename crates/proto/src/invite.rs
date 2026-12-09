use data_encoding::BASE32_NOPAD;
use serde::{Deserialize, Serialize};

const PREFIX: &str = "p2ps1:";

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct Invite {
    pub server: String,
    pub pin: [u8; 32],
    pub token: [u8; 32],
}

impl Invite {
    pub fn encode(&self) -> String {
        let body = postcard::to_stdvec(self).expect("invite serializes");
        format!("{PREFIX}{}", BASE32_NOPAD.encode(&body))
    }

    pub fn decode(s: &str) -> Option<Self> {
        let body = s.trim().strip_prefix(PREFIX)?.to_ascii_uppercase();
        let bytes = BASE32_NOPAD.decode(body.as_bytes()).ok()?;
        let inv: Self = postcard::from_bytes(&bytes).ok()?;
        (!inv.server.is_empty() && inv.server.len() <= 255).then_some(inv)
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
}
