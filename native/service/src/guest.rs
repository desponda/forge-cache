//! Isolated three-link Linux guest experiment. No discovery or routed peers.
use std::net::{Ipv4Addr, SocketAddr};

pub fn owner(port: u16) -> Option<Ipv4Addr> {
    match port {
        19101..=19103 => Some(Ipv4Addr::new(192, 0, 2, 2 + 4 * (port - 19101) as u8)),
        _ => None,
    }
}

pub fn accepts(local: SocketAddr, peer: SocketAddr) -> bool {
    owner(local.port()).is_some_and(|ip| {
        local.ip() == ip && peer.ip() == Ipv4Addr::new(192, 0, 2, ip.octets()[3] - 1)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn distinct_point_to_point_links() {
        for (port, octet) in [(19101, 2), (19102, 6), (19103, 10)] {
            let local = SocketAddr::from(([192, 0, 2, octet], port));
            for sender in 0..=11 {
                assert_eq!(
                    accepts(local, ([192, 0, 2, sender], 40000).into()),
                    sender == octet - 1
                );
            }
            assert!(!accepts(
                ([127, 0, 0, 1], port).into(),
                ([192, 0, 2, octet - 1], 40000).into()
            ));
        }
        assert!(owner(19100).is_none() && owner(19104).is_none());
    }
}
