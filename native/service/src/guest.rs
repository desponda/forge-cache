//! Isolated point-to-point Linux guest experiment. No discovery or routed peers.
use std::net::{Ipv4Addr, SocketAddr};

// The existing membership format stores ordered port triples. The lab
// pins a distinct point-to-point link to each port for every restart.
const PORTS: [[u16; 3]; 4] = [
    [19101, 19102, 19103],
    [19104, 19105, 19106],
    [19107, 19108, 19109],
    [19110, 19111, 19112],
];

pub fn layout(count: &[String]) -> Result<Vec<String>, &'static str> {
    let count = match count {
        [] => 1,
        [n] if n == "1" => 1,
        [n] if n == "2" => 2,
        [n] if n == "3" => 3,
        [n] if n == "4" => 4,
        _ => return Err("expected 1, 2, 3 or 4 guest groups"),
    };
    Ok(PORTS[..count]
        .iter()
        .map(|[a, b, c]| format!("{a},{b},{c}"))
        .collect())
}

pub fn owner(port: u16) -> Option<Ipv4Addr> {
    match port {
        19101..=19112 => Some(Ipv4Addr::new(192, 0, 2, 2 + 4 * (port - 19101) as u8)),
        _ => None,
    }
}

pub fn accepts(local: SocketAddr, peer: SocketAddr) -> bool {
    owner(local.port()).is_some_and(|ip| {
        local.ip() == ip && peer.ip() == Ipv4Addr::new(192, 0, 2, ip.octets()[3] - 1)
    })
}

// The explicitly selected guest profile must match the durable bootstrap.
// None keeps the ordinary loopback path even in a guest-lab build.
static ROUTER: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
const VOTERS: [u16; 3] = [19201, 19202, 19203];

pub fn validate_catalog(endpoints: [u16; 3], groups: &[[u16; 3]]) -> Result<(), &'static str> {
    if ROUTER.get().is_some() && (endpoints != VOTERS || groups != &PORTS[..1]) {
        return Err("expected one guest owner triple and three fixed guest voters");
    }
    Ok(())
}

pub fn validate_catalog_profile(large: bool) -> Result<(), &'static str> {
    if ROUTER.get().is_some_and(|&expected| expected != large) {
        return Err(if large {
            "large guest catalog requires explicit --large"
        } else {
            "--large requires a dedicated large guest catalog"
        });
    }
    Ok(())
}

pub fn metadata(port: u16) -> Ipv4Addr {
    if ROUTER.get().is_none() {
        return Ipv4Addr::LOCALHOST;
    }
    // Both guest catalog commands check the complete ordered voter set
    // before constructing any channels. This LAN is separate from owners.
    let index = VOTERS
        .iter()
        .position(|&expected| expected == port)
        .expect("validated guest voter");
    Ipv4Addr::new(198, 51, 100, index as u8 + 2)
}

pub fn router_active() -> bool {
    ROUTER.get().is_some()
}

pub fn router(large: bool) {
    ROUTER.set(large).expect("one command per process");
}

pub fn validate(groups: &[[u16; 3]]) -> Result<(), &'static str> {
    match ROUTER.get() {
        None => Ok(()),
        Some(true) if groups.len() > 2 => Err("large guest layout supports only two owner triples"),
        Some(_) => validate_links(groups),
    }
}

fn validate_links(groups: &[[u16; 3]]) -> Result<(), &'static str> {
    // A committed history can grow to three groups. Initial placement
    // eligibility is checked separately by the cluster before enrollment.
    if groups.is_empty() || PORTS.get(..groups.len()) != Some(groups) {
        return Err("expected consecutive guest triples in link order");
    }
    Ok(())
}

pub fn destination(port: u16) -> std::io::Result<Ipv4Addr> {
    if ROUTER.get().is_none() {
        return Ok(Ipv4Addr::LOCALHOST);
    }
    owner(port).ok_or_else(|| std::io::Error::other("unknown guest port"))
}
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stable_layout_through_growth() {
        assert_eq!(layout(&[]).unwrap(), ["19101,19102,19103"]);
        for n in 1..=4 {
            assert!(validate_links(&PORTS[..n]).is_ok());
            let args = layout(&[n.to_string()]).unwrap();
            assert_eq!(args.len(), n);
            for (index, triple) in args.iter().enumerate() {
                let first = 19101 + 3 * index;
                assert_eq!(triple, &format!("{first},{},{}", first + 1, first + 2));
            }
        }
        assert!(validate_links(&[]).is_err());
        assert!(validate_links(&[PORTS[0], PORTS[1], PORTS[3]]).is_err());
        assert!(validate_links(&[PORTS[0], PORTS[2], PORTS[1]]).is_err());
        assert!(validate_links(&[PORTS[0], PORTS[0]]).is_err());
        assert!(validate_links(&[PORTS[1], PORTS[0]]).is_err());
        assert!(layout(&["1".into(), "2".into()]).is_err());
    }

    #[test]
    fn distinct_point_to_point_links() {
        assert!(validate_links(&[[19101, 19102, 19103]]).is_ok());
        assert!(validate_links(&[[19102, 19101, 19103]]).is_err());
        assert!(validate_links(&[[19101, 19102, 19103], [1, 2, 3]]).is_err());
        assert_eq!(destination(19101).unwrap(), Ipv4Addr::LOCALHOST);
        for (port, octet) in (19101..=19112).zip((2..=46).step_by(4)) {
            let local = SocketAddr::from(([192, 0, 2, octet], port));
            for sender in 0..=47 {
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
        assert!(owner(19100).is_none() && owner(19113).is_none());
    }
}
