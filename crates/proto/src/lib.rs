pub mod addr;
pub mod invite;
pub mod msg;
pub mod room;
pub mod tls;

pub use addr::{canonical, filter_local, is_allowed_local};
pub use invite::{Invite, Ticket};
pub use msg::*;
pub use room::{Role, RoomSecret, peer_mac, verify_peer_mac};
pub use tls::{Identity, client_config, peer_transport, server_config, spki_fingerprint};

pub const PROTO_VERSION: u16 = 2;
pub const ALPN_SERVER: &[u8] = b"p2ps/2";
pub const ALPN_PEER: &[u8] = b"p2ps-peer/1";
