//! Test-only endpoint selection for Linux process outages.
use std::{
    collections::BTreeSet,
    fs, io,
    net::{Ipv4Addr, Shutdown, TcpListener, TcpStream},
    os::fd::OwnedFd,
    sync::Mutex,
};

fn stable_candidates(
    first: u16,
    last: u16,
    issued: &BTreeSet<u16>,
) -> impl Iterator<Item = u16> + '_ {
    // Bound bind attempts per reservation. A prior fixture may still need
    // to restart at its original port after its listener has gone away.
    let unused = |port: &u16| !issued.contains(port);
    (1024..first)
        .rev()
        .filter(unused)
        .take(32)
        .chain((last.max(1023)..=u16::MAX).skip(1).filter(unused).take(32))
}

fn parse_range(range: &str) -> io::Result<(u16, u16)> {
    let invalid = || {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid Linux ephemeral port range",
        )
    };
    let mut bounds = range.split_ascii_whitespace();
    let first = bounds
        .next()
        .and_then(|value| value.parse().ok())
        .ok_or_else(invalid)?;
    let last = bounds
        .next()
        .and_then(|value| value.parse().ok())
        .ok_or_else(invalid)?;
    if first == 0 || first > last || bounds.next().is_some() {
        return Err(invalid());
    }

    Ok((first, last))
}

/// Reserve before launching a child, then release its listener just before
/// spawn. The kernel and sibling port-zero binds cannot claim these ports
/// while a real process is stopped. Sibling fixtures in the same binary
/// never select a previously issued port, even after its listener is gone.
pub(crate) fn reserve<const N: usize>() -> io::Result<[TcpListener; N]> {
    static ISSUED: Mutex<BTreeSet<u16>> = Mutex::new(BTreeSet::new());
    let (first, last) = parse_range(&fs::read_to_string(
        "/proc/sys/net/ipv4/ip_local_port_range",
    )?)?;
    let mut issued = ISSUED.lock().unwrap();
    let mut reservations = Vec::with_capacity(N);
    let candidates: Vec<_> = stable_candidates(first, last, &issued).collect();
    for port in candidates {
        match TcpListener::bind((Ipv4Addr::LOCALHOST, port)) {
            Ok(listener) => reservations.push(listener),
            Err(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::AddrInUse | io::ErrorKind::PermissionDenied
                ) =>
            {
                continue;
            }
            Err(error) => return Err(error),
        }
        issued.insert(port);
        if reservations.len() == N {
            break;
        }
    }
    reservations.try_into().map_err(|_| {
        io::Error::new(
            io::ErrorKind::AddrNotAvailable,
            format!("could not reserve {N} loopback ports outside {first}..={last}"),
        )
    })
}

pub(crate) fn release(reservation: TcpListener) -> u16 {
    let port = reservation.local_addr().unwrap().port();
    // Close the Linux listener itself. A concurrent child can hold a copy
    // of the descriptor until exec, even when it is marked close-on-exec.
    TcpStream::from(OwnedFd::from(reservation))
        .shutdown(Shutdown::Both)
        .expect("stop listening on the reserved endpoint");
    port
}

#[test]
fn stable_endpoint_candidates_avoid_the_configured_ephemeral_range() {
    let issued = BTreeSet::new();
    assert_eq!(stable_candidates(32768, 60999, &issued).next(), Some(32767));
    assert_eq!(stable_candidates(1024, 32000, &issued).next(), Some(32001));
    assert_eq!(stable_candidates(32000, u16::MAX, &issued).count(), 32);
    assert_eq!(stable_candidates(1024, u16::MAX, &issued).count(), 0);
    for (first, last) in [(32768, 60999), (1024, 32000), (32000, u16::MAX)] {
        let candidates: Vec<_> = stable_candidates(first, last, &issued).collect();
        assert!(candidates.len() <= 64);
        assert!(
            candidates
                .iter()
                .all(|port| *port >= 1024 && !(first..=last).contains(port))
        );
    }
}

#[test]
fn previously_issued_ports_do_not_consume_the_next_reservation_budget() {
    for (first, last, count) in [(32768, 60999, 64), (1024, 32000, 32), (32000, u16::MAX, 32)] {
        let mut issued = BTreeSet::new();
        for _ in 0..4 {
            let candidates: Vec<_> = stable_candidates(first, last, &issued).collect();
            assert_eq!(candidates.len(), count);
            for port in candidates {
                assert!(port >= 1024 && !(first..=last).contains(&port));
                assert!(issued.insert(port));
            }
        }
    }
}

#[test]
fn range_parsing_refuses_ambiguous_input() {
    assert_eq!(parse_range("32768\t60999\n").unwrap(), (32768, 60999));
    for input in ["", "0 1", "1024 65536", "4000 3999", "1024", "1024 8000 2"] {
        assert!(parse_range(input).is_err(), "{input}");
    }
}

#[test]
fn sibling_does_not_select_the_offline_endpoint() {
    let (first, last) =
        parse_range(&fs::read_to_string("/proc/sys/net/ipv4/ip_local_port_range").unwrap())
            .unwrap();
    let [owner, router] = reserve().unwrap();
    let endpoint = owner.local_addr().unwrap();
    // A concurrent child can retain the listener between fork and exec.
    let inherited = owner.try_clone().unwrap();
    let owner = release(owner);
    let [sibling] = reserve().unwrap();
    let sibling = release(sibling);
    let router = release(router);
    for port in [owner, router, sibling] {
        assert!(!(first..=last).contains(&port));
    }
    assert_eq!(BTreeSet::from([owner, router, sibling]).len(), 3);
    let restored = TcpListener::bind((Ipv4Addr::LOCALHOST, owner)).unwrap();
    assert_eq!(restored.local_addr().unwrap(), endpoint);
    drop(inherited);
    // A different live listener must still prevent a second bind.
    assert_eq!(
        TcpListener::bind(endpoint).unwrap_err().kind(),
        io::ErrorKind::AddrInUse
    );
}
