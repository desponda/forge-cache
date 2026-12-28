//! Resolve owner ports for serving and pinned maintenance probes.
use std::{io, net::SocketAddrV4};

#[cfg(not(feature = "guest-lab"))]
use std::net::Ipv4Addr;

pub(super) fn resolve(port: u16) -> io::Result<SocketAddrV4> {
    #[cfg(not(feature = "guest-lab"))]
    let ip = Ipv4Addr::LOCALHOST;
    #[cfg(feature = "guest-lab")]
    let ip = crate::guest::destination(port)?;
    Ok(SocketAddrV4::new(ip, port))
}
