pub mod addr;
pub mod invite;
pub mod msg;
pub mod room;
pub mod tls;

pub use addr::{canonical, filter_local, is_allowed_local};
pub use invite::{Invite, Ticket};
pub use msg::*;
pub use room::{Role, RoomSecret, peer_mac, verify_peer_mac};
pub use tls::{
    ClientFilter, Identity, client_config, peer_fingerprint, peer_transport, server_config,
    server_config_with, spki_fingerprint,
};

pub const PROTO_VERSION: u16 = 4;
pub const ALPN_SERVER: &[u8] = b"p2ps/2";
pub const ALPN_PEER: &[u8] = b"p2ps-peer/2";
/// Streams that carry one file at the same time.
pub const LANES: usize = 16;
