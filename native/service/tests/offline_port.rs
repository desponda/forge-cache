//! Loopback socket regression in its own test process.
//! A concurrent fork can retain the old listener until exec, even with CLOEXEC.
#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

#[path = "support/offline_port.rs"]
mod reservation;

use reservation::reserve_offline_port;
use std::{io, net::Ipv4Addr};
use tokio::{
    io::AsyncReadExt,
    net::{TcpListener, TcpStream},
};

#[tokio::test]
async fn offline_port_survives_owner_active_close_and_excludes_listeners() {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let addr = listener.local_addr().unwrap();
    let mut client = TcpStream::connect(addr).await.unwrap();
    let (server, _) = listener.accept().await.unwrap();
    drop(listener);
    drop(server);
    // The owner sends the first FIN, leaving its local endpoint in TIME_WAIT.
    assert_eq!(client.read(&mut [0]).await.unwrap(), 0);
    drop(client);

    let reserved = reserve_offline_port(addr.port());
    assert_eq!(
        TcpListener::bind(addr).await.unwrap_err().kind(),
        io::ErrorKind::AddrInUse
    );
    assert_eq!(
        TcpStream::connect(addr).await.unwrap_err().kind(),
        io::ErrorKind::ConnectionRefused
    );
    drop(reserved);
    let _restarted = TcpListener::bind(addr).await.unwrap();
}
