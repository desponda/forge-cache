//! Fixed listener for the repair fixture. Parking its socket bound without a
//! listener lets the seed router observe a real connection refusal on rejoin's
//! exact catalog port. Count bytes after each successful socket write.
use std::{
    io,
    net::Ipv4Addr,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::{TcpListener, TcpSocket, TcpStream},
    task::{JoinHandle, JoinSet},
    time::timeout,
};

pub(super) fn reserve(port: u16) -> io::Result<TcpSocket> {
    let socket = TcpSocket::new_v4()?;
    socket.set_reuseaddr(true)?;
    socket.bind((Ipv4Addr::LOCALHOST, port).into())?;
    Ok(socket)
}

pub(super) struct Relay {
    counts: Arc<[AtomicU64; 2]>,
    task: JoinHandle<io::Result<()>>,
}

impl Relay {
    pub(super) fn start(socket: TcpSocket, owner: u16) -> io::Result<Self> {
        let listener = socket.listen(16)?;
        let counts = Arc::new([AtomicU64::new(0), AtomicU64::new(0)]);
        Ok(Self {
            counts: counts.clone(),
            task: tokio::spawn(forward(listener, owner, counts)),
        })
    }

    pub(super) fn snapshot(&self) -> io::Result<[u64; 2]> {
        if self.task.is_finished() {
            return Err(io::Error::other("repair relay listener stopped"));
        }
        Ok(self.counts.each_ref().map(|bytes| bytes.load(Relaxed)))
    }

    pub(super) async fn stop(mut self) -> io::Result<()> {
        self.task.abort();
        match (&mut self.task).await {
            Err(error) if error.is_cancelled() => Ok(()),
            result => result.map_err(io::Error::other)?,
        }
    }
}

impl Drop for Relay {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn forward(listener: TcpListener, owner: u16, counts: Arc<[AtomicU64; 2]>) -> io::Result<()> {
    let mut tunnels = JoinSet::new();
    loop {
        tokio::select! {
            biased;
            finished = tunnels.join_next(), if !tunnels.is_empty() => {
                if let Some(Err(error)) = finished { return Err(io::Error::other(error)); }
            }
            accepted = listener.accept() => {
                let (mut client, _) = accepted?;
                if tunnels.len() >= 16 {
                    return Err(io::Error::other("repair relay exceeded 16 connections"));
                }
                let counts = counts.clone();
                tunnels.spawn(async move {
                    let run = async {
                        let mut owner = timeout(Duration::from_secs(2),
                            TcpStream::connect((Ipv4Addr::LOCALHOST, owner))).await??;
                        client.set_nodelay(true)?;
                        owner.set_nodelay(true)?;
                        let (client_read, client_write) = client.split();
                        let (owner_read, owner_write) = owner.split();
                        tokio::try_join!(
                            pump(client_read, owner_write, &counts[0]),
                            pump(owner_read, client_write, &counts[1]),
                        )?;
                        Ok::<_, io::Error>(())
                    };
                    // Router restarts can reset an established tunnel. Bytes
                    // already written remain accounted across that boundary.
                    let _ = run.await;
                });
            }
        }
    }
}

async fn pump(
    mut from: impl AsyncRead + Unpin,
    mut to: impl AsyncWrite + Unpin,
    count: &AtomicU64,
) -> io::Result<()> {
    let mut buffer = vec![0; 64 << 10];
    loop {
        let read = from.read(&mut buffer).await?;
        if read == 0 {
            return to.shutdown().await;
        }
        let mut pending = &buffer[..read];
        while !pending.is_empty() {
            let sent = to.write(pending).await?;
            if sent == 0 {
                return Err(io::ErrorKind::WriteZero.into());
            }
            count.fetch_add(sent as u64, Relaxed);
            pending = &pending[sent..];
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn parked_port_refuses_then_counts_only_forwarded_bytes() {
        timeout(Duration::from_secs(5), async {
            let owner = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
            let backend = owner.local_addr().unwrap().port();
            let socket = reserve(0).unwrap();
            let address = socket.local_addr().unwrap();
            assert_eq!(
                TcpStream::connect(address).await.unwrap_err().kind(),
                io::ErrorKind::ConnectionRefused
            );
            let relay = Relay::start(socket, backend).unwrap();
            let mut client = TcpStream::connect(address).await.unwrap();
            let (mut server, _) = owner.accept().await.unwrap();
            client.write_all(b"upload").await.unwrap();
            let mut request = [0; 6];
            server.read_exact(&mut request).await.unwrap();
            assert_eq!(&request, b"upload");
            server.write_all(b"proof").await.unwrap();
            let mut response = [0; 5];
            client.read_exact(&mut response).await.unwrap();
            assert_eq!(&response, b"proof");
            while relay.snapshot().unwrap() != [6, 5] {
                tokio::task::yield_now().await;
            }
            relay.stop().await.unwrap();
            let rebound = reserve(address.port()).unwrap();
            assert_eq!(rebound.local_addr().unwrap(), address);
            assert_eq!(
                TcpStream::connect(address).await.unwrap_err().kind(),
                io::ErrorKind::ConnectionRefused
            );
        })
        .await
        .expect("fixed repair relay deadline");
    }
}
