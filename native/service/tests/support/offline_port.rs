use std::net::Ipv4Addr;
use tokio::net::TcpSocket;

pub(super) fn reserve_offline_port(port: u16) -> TcpSocket {
    let socket = TcpSocket::new_v4().unwrap();
    // Match the owner's SO_REUSEADDR while binding across TIME_WAIT, then
    // exclude other reuse-enabled listeners for the duration of the outage.
    socket.set_reuseaddr(true).unwrap();
    socket.bind((Ipv4Addr::LOCALHOST, port).into()).unwrap();
    socket.set_reuseaddr(false).unwrap();
    socket
}
