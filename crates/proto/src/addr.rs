use std::net::{IpAddr, SocketAddr};

pub const MAX_LOCAL: usize = 4;

pub fn is_allowed_local(a: &SocketAddr) -> bool {
    match canonical(*a).ip() {
        IpAddr::V4(v4) => v4.is_private(),
        IpAddr::V6(v6) => {
            let s = v6.segments()[0];
            s & 0xfe00 == 0xfc00 || s & 0xffc0 == 0xfe80
        }
    }
}

pub fn filter_local(v: Vec<SocketAddr>) -> Vec<SocketAddr> {
    v.into_iter()
        .filter(is_allowed_local)
        .take(MAX_LOCAL)
        .collect()
}

pub fn canonical(a: SocketAddr) -> SocketAddr {
    SocketAddr::new(a.ip().to_canonical(), a.port())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn local_filter() {
        let ok: SocketAddr = "192.168.1.5:4000".parse().unwrap();
        let ula: SocketAddr = "[fd00::1]:4000".parse().unwrap();
        let ll: SocketAddr = "[fe80::1]:4000".parse().unwrap();
        let public: SocketAddr = "8.8.8.8:53".parse().unwrap();
        let lo: SocketAddr = "127.0.0.1:1".parse().unwrap();
        let mapped: SocketAddr = "[::ffff:10.0.0.1]:5".parse().unwrap();
        assert!(is_allowed_local(&ok) && is_allowed_local(&ula) && is_allowed_local(&ll));
        assert!(is_allowed_local(&mapped));
        assert!(!is_allowed_local(&public) && !is_allowed_local(&lo));
        assert_eq!(filter_local(vec![ok; 9]).len(), 4);
        assert_eq!(filter_local(vec![public, ok]), vec![ok]);
        assert_eq!(canonical(mapped), "10.0.0.1:5".parse().unwrap());
    }
}
