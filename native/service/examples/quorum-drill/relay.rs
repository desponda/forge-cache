//! Loopback TCP relay for the failover drill. One worker thread owns a
//! current-thread runtime and at most eight tunnels (including connects).
//! Each tunnel uses two 4 KiB copy buffers plus kernel socket buffers.
//! Accepted sockets keep their selected destination until teardown. There
//! is no request parsing, failover replay, or upstream connection pool.
//! Mid-read mode caps downstream writes on its sole primary tunnel.
use std::{
    io,
    net::{Ipv4Addr, SocketAddrV4, TcpListener as StdListener},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering::Relaxed},
        mpsc::{self, RecvTimeoutError, SyncSender},
    },
    thread::{self, JoinHandle},
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{
        TcpListener, TcpStream,
        tcp::{ReadHalf, WriteHalf},
    },
    runtime::Builder,
    sync::{mpsc as control, oneshot},
    task::{JoinHandle as TunnelTask, JoinSet},
    time::timeout,
};

const CONNECTIONS: usize = 8;
const COPY_BYTES: usize = 4096;
pub(super) const MID_READ_CAP: u64 = 96 << 10;
const CONNECT_TIMEOUT: Duration = Duration::from_secs(2);
const CONTROL_TIMEOUT: Duration = Duration::from_secs(5);

type Ack = SyncSender<io::Result<()>>;

enum Command {
    Switch(Ack),
    CutPrimary(Ack),
}

#[derive(Default)]
struct Counts {
    connected: AtomicU64,
    to_router: AtomicU64,
    to_client: AtomicU64,
}

pub(super) struct Relay {
    port: u16,
    counts: Arc<[Counts; 2]>,
    control: Option<control::Sender<Command>>,
    worker: Option<JoinHandle<()>>,
}

#[derive(Clone, Copy)]
enum Mode {
    Forward,
    MidRead,
    CountBytesNoDelay,
}

impl Relay {
    pub(super) fn start(primary: u16, standby: u16) -> io::Result<Self> {
        Self::start_mode(primary, standby, Mode::Forward)
    }

    pub(super) fn start_mid_read(primary: u16, standby: u16) -> io::Result<Self> {
        Self::start_mode(primary, standby, Mode::MidRead)
    }

    /// Same relay and copy buffers, with Nagle disabled on both relay legs.
    #[allow(dead_code)] // Used by the verify-load example which also imports this module.
    pub(super) fn start_nodelay(primary: u16, standby: u16) -> io::Result<Self> {
        Self::start_mode(primary, standby, Mode::CountBytesNoDelay)
    }

    fn start_mode(primary: u16, standby: u16, mode: Mode) -> io::Result<Self> {
        if primary == 0 || standby == 0 || primary == standby {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "relay needs distinct nonzero router ports",
            ));
        }
        let listener = StdListener::bind(loopback(0))?;
        let port = listener.local_addr()?.port();
        if port == primary || port == standby {
            return Err(io::Error::new(
                io::ErrorKind::AddrInUse,
                "relay listener overlaps a router port",
            ));
        }
        listener.set_nonblocking(true)?;
        let counts = Arc::new([Counts::default(), Counts::default()]);
        let worker_counts = counts.clone();
        let (control, changes) = control::channel(1);
        let (ready, started) = mpsc::sync_channel(1);
        let worker = thread::Builder::new()
            .name("quorum-relay".into())
            .spawn(move || {
                let runtime = match Builder::new_current_thread().enable_all().build() {
                    Ok(runtime) => runtime,
                    Err(error) => {
                        let _ = ready.send(Err(error));
                        return;
                    }
                };
                runtime.block_on(async move {
                    match TcpListener::from_std(listener) {
                        Ok(listener) => {
                            if ready.send(Ok(())).is_ok() {
                                serve(listener, [primary, standby], changes, worker_counts, mode)
                                    .await;
                            }
                        }
                        Err(error) => {
                            let _ = ready.send(Err(error));
                        }
                    }
                });
            })?;
        let relay = Self {
            port,
            counts,
            control: Some(control),
            worker: Some(worker),
        };
        started
            .recv_timeout(CONTROL_TIMEOUT)
            .map_err(control_error)??;
        Ok(relay)
    }

    pub(super) fn port(&self) -> u16 {
        self.port
    }

    pub(super) fn switch(&mut self) -> io::Result<()> {
        self.command(Command::Switch)
    }

    /// After switching, reset the capped primary connection and join its
    /// task. Any data that has yet to reach the client socket is discarded.
    pub(super) fn cut_primary(&mut self) -> io::Result<()> {
        self.command(Command::CutPrimary)
    }

    fn command(&mut self, command: impl FnOnce(Ack) -> Command) -> io::Result<()> {
        let (applied, done) = mpsc::sync_channel(1);
        self.control
            .as_ref()
            .ok_or_else(|| io::Error::new(io::ErrorKind::BrokenPipe, "relay stopped"))?
            .try_send(command(applied))
            .map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "relay control unavailable"))?;
        match done.recv_timeout(CONTROL_TIMEOUT) {
            Ok(result) => result,
            Err(error) => {
                // A missing acknowledgement leaves the control outcome unknown.
                self.stop();
                Err(control_error(error))
            }
        }
    }

    /// Cumulative TCP writes accepted by the destination sockets, including
    /// bytes on tunnels that later fail. Sample after draining for final
    /// totals. Independently read counters can change during a live scrape.
    pub(super) fn totals(&self) -> [(u64, u64, u64); 2] {
        self.counts.each_ref().map(|counts| {
            (
                counts.connected.load(Relaxed),
                counts.to_router.load(Relaxed),
                counts.to_client.load(Relaxed),
            )
        })
    }

    fn stop(&mut self) {
        // Closing the controller wakes the listener, which aborts and joins
        // every tunnel before this thread join returns.
        drop(self.control.take());
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

impl Drop for Relay {
    fn drop(&mut self) {
        self.stop();
    }
}

fn control_error(error: RecvTimeoutError) -> io::Error {
    let kind = match error {
        RecvTimeoutError::Timeout => io::ErrorKind::TimedOut,
        RecvTimeoutError::Disconnected => io::ErrorKind::BrokenPipe,
    };
    io::Error::new(kind, error)
}

fn loopback(port: u16) -> SocketAddrV4 {
    SocketAddrV4::new(Ipv4Addr::LOCALHOST, port)
}

async fn serve(
    listener: TcpListener,
    ports: [u16; 2],
    mut changes: control::Receiver<Command>,
    counts: Arc<[Counts; 2]>,
    mode: Mode,
) {
    let mut selected = 0;
    let mut tunnels = JoinSet::new();
    let mut primary: Option<CappedTunnel> = None;
    loop {
        tokio::select! {
            biased;
            command = changes.recv() => match command {
                Some(Command::Switch(acknowledge)) => {
                    selected = 1;
                    let _ = acknowledge.send(Ok(()));
                }
                Some(Command::CutPrimary(acknowledge)) => {
                    let result = if selected == 0 {
                        Err(io::Error::new(io::ErrorKind::InvalidInput, "switch before cutting primary"))
                    } else if let Some(tunnel) = primary.take() {
                        tunnel.cut().await
                    } else {
                        Err(io::Error::new(io::ErrorKind::NotFound, "no capped primary tunnel"))
                    };
                    let _ = acknowledge.send(result);
                }
                None => break,
            },
            _ = tunnels.join_next(), if !tunnels.is_empty() => {},
            accepted = listener.accept() => {
                let Ok((client, _)) = accepted else { break };
                if tunnels.len() + usize::from(primary.is_some()) >= CONNECTIONS {
                    // Close overflow sockets promptly rather than queuing them
                    // across a switch or starting another upstream connect.
                    continue;
                }
                if matches!(mode, Mode::MidRead) && selected == 0 {
                    // Keep this slot reserved until cut or shutdown, even if A
                    // closes early. A second socket cannot reuse the prefix.
                    if primary.is_none() {
                        primary = Some(CappedTunnel::start(client, ports[0], counts.clone()));
                    }
                    continue;
                }
                let router = selected;
                let counts = counts.clone();
                tunnels.spawn(async move {
                    let _ = tunnel(client, ports[router], &counts[router], mode).await;
                });
            }
        }
    }
    drop(listener);
    if let Some(primary) = primary {
        primary.task.abort();
        let _ = primary.task.await;
    }
    tunnels.shutdown().await;
}

struct CappedTunnel {
    cut: oneshot::Sender<()>,
    task: TunnelTask<io::Result<()>>,
}

impl CappedTunnel {
    fn start(mut client: TcpStream, port: u16, counts: Arc<[Counts; 2]>) -> Self {
        let (cut, mut requested) = oneshot::channel();
        let task = tokio::spawn(async move {
            let mut router = connect_router(port, &counts[0]).await?;
            let cut = tokio::select! {
                biased;
                cut = &mut requested => cut,
                _ = pump(&mut client, &mut router, &counts[0], Some(MID_READ_CAP)) => {
                    // Router shutdown can end either pump before cut arrives.
                    // Retain the downstream socket for the explicit reset.
                    requested.await
                }
            };
            cut.map_err(|_| {
                io::Error::new(io::ErrorKind::BrokenPipe, "capped tunnel control lost")
            })?;
            client.set_zero_linger()
        });
        Self { cut, task }
    }

    async fn cut(self) -> io::Result<()> {
        let _ = self.cut.send(());
        // The result also reports a failed upstream connect or reset. Join
        // before acknowledging so no pump can advance the counters afterward.
        self.task.await.map_err(io::Error::other)?
    }
}

async fn tunnel(mut client: TcpStream, port: u16, counts: &Counts, mode: Mode) -> io::Result<()> {
    let mut router = connect_router(port, counts).await?;
    if matches!(mode, Mode::CountBytesNoDelay) {
        client.set_nodelay(true)?;
        router.set_nodelay(true)?;
    }
    pump(&mut client, &mut router, counts, None).await
}

async fn connect_router(port: u16, counts: &Counts) -> io::Result<TcpStream> {
    let router = timeout(CONNECT_TIMEOUT, TcpStream::connect(loopback(port))).await??;
    counts.connected.fetch_add(1, Relaxed);
    Ok(router)
}

async fn pump(
    client: &mut TcpStream,
    router: &mut TcpStream,
    counts: &Counts,
    downstream_cap: Option<u64>,
) -> io::Result<()> {
    let (from_client, to_client) = client.split();
    let (from_router, to_router) = router.split();
    tokio::try_join!(
        copy(from_client, to_router, &counts.to_router, None),
        copy(from_router, to_client, &counts.to_client, downstream_cap),
    )?;
    Ok(())
}

async fn copy(
    mut reader: ReadHalf<'_>,
    mut writer: WriteHalf<'_>,
    counter: &AtomicU64,
    cap: Option<u64>,
) -> io::Result<()> {
    let mut buffer = [0; COPY_BYTES];
    let mut remaining = cap.unwrap_or(u64::MAX);
    while remaining != 0 {
        let capacity = remaining.min(COPY_BYTES as u64) as usize;
        let length = reader.read(&mut buffer[..capacity]).await?;
        if length == 0 {
            break;
        }
        let mut pending = &buffer[..length];
        while !pending.is_empty() {
            let written = writer.write(pending).await?;
            if written == 0 {
                return Err(io::ErrorKind::WriteZero.into());
            }
            counter.fetch_add(written as u64, Relaxed);
            if cap.is_some() {
                remaining -= written as u64;
            }
            pending = &pending[written..];
        }
    }
    if cap.is_none() {
        writer.shutdown().await?;
    }
    // A capped downstream pump never half-closes the socket. Only cut or
    // shutdown of the relay releases it, including when upstream hits EOF.
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        io::{Read, Write},
        net::{Shutdown, TcpStream as StdStream},
        time::Instant,
    };

    const WAIT: Duration = Duration::from_secs(3);

    fn backend() -> StdListener {
        let listener = StdListener::bind(loopback(0)).unwrap();
        listener.set_nonblocking(true).unwrap();
        listener
    }

    fn connect(relay: &Relay) -> StdStream {
        deadlines(StdStream::connect_timeout(&loopback(relay.port()).into(), WAIT).unwrap())
    }

    fn deadlines(stream: StdStream) -> StdStream {
        stream.set_read_timeout(Some(WAIT)).unwrap();
        stream.set_write_timeout(Some(WAIT)).unwrap();
        stream
    }

    fn accept(listener: &StdListener) -> StdStream {
        let deadline = Instant::now() + WAIT;
        loop {
            match listener.accept() {
                Ok((stream, _)) => return deadlines(stream),
                Err(err) if err.kind() == io::ErrorKind::WouldBlock => {
                    assert!(Instant::now() < deadline, "missing upstream connection");
                    thread::sleep(Duration::from_millis(1));
                }
                Err(error) => panic!("{error}"),
            }
        }
    }

    fn send(from: &mut StdStream, to: &mut StdStream, bytes: &[u8]) {
        from.write_all(bytes).unwrap();
        let mut received = vec![0; bytes.len()];
        to.read_exact(&mut received).unwrap();
        assert_eq!(received, bytes);
    }

    fn closed(stream: &mut StdStream) {
        match stream.read(&mut [0]) {
            Ok(0) => {}
            Err(err) if err.kind() == io::ErrorKind::ConnectionReset => {}
            other => panic!("expected EOF or socket reset, got {other:?}"),
        }
    }

    fn check_totals(relay: &Relay, expected: [(u64, u64, u64); 2]) {
        let deadline = Instant::now() + WAIT;
        while relay.totals() != expected {
            assert!(Instant::now() < deadline, "totals: {:?}", relay.totals());
            thread::sleep(Duration::from_millis(1));
        }
    }

    #[test]
    fn switch_pins_existing_sockets_and_primary_death_reaches_its_client() {
        let primary = backend();
        let standby = backend();
        let mut relay = Relay::start(
            primary.local_addr().unwrap().port(),
            standby.local_addr().unwrap().port(),
        )
        .unwrap();
        let mut original_client = connect(&relay);
        let mut original_router = accept(&primary);
        send(&mut original_client, &mut original_router, b"before");

        relay.switch().unwrap();
        let mut new_client = connect(&relay);
        let mut new_router = accept(&standby);
        send(&mut original_client, &mut original_router, b"still primary");
        send(&mut original_router, &mut original_client, b"primary reply");
        send(&mut new_client, &mut new_router, b"now standby");
        original_router.shutdown(Shutdown::Both).unwrap();
        drop(original_router);
        closed(&mut original_client);
        send(&mut new_router, &mut new_client, b"standby reply");

        check_totals(&relay, [(1, 19, 13), (1, 11, 13)]);
        drop(relay);
        closed(&mut new_client);
        closed(&mut new_router);
    }

    #[test]
    fn overflow_does_not_dispatch_and_drop_closes_all_active_peers() {
        let primary = backend();
        let standby = backend();
        let relay = Relay::start(
            primary.local_addr().unwrap().port(),
            standby.local_addr().unwrap().port(),
        )
        .unwrap();
        let (mut clients, mut routers): (Vec<_>, Vec<_>) = (0..CONNECTIONS)
            .map(|_| (connect(&relay), accept(&primary)))
            .unzip();
        let mut extra = connect(&relay);
        closed(&mut extra);
        check_totals(&relay, [(8, 0, 0), (0, 0, 0)]);
        drop(relay);
        for stream in clients.iter_mut().chain(&mut routers) {
            closed(stream);
        }
    }

    #[test]
    fn mid_read_caps_one_primary_and_cut_keeps_the_standby_uncapped() {
        let primary = backend();
        let standby = backend();
        let mut relay = Relay::start_mid_read(
            primary.local_addr().unwrap().port(),
            standby.local_addr().unwrap().port(),
        )
        .unwrap();
        let mut old_client = connect(&relay);
        let mut old_router = accept(&primary);
        let cap = MID_READ_CAP as usize;
        let response = vec![b'a'; cap + 17];
        old_router.write_all(&response).unwrap();
        let mut prefix = vec![0; cap];
        old_client.read_exact(&mut prefix).unwrap();
        assert_eq!(prefix, response[..cap]);
        assert_eq!(
            relay.cut_primary().unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );

        let mut extra = connect(&relay);
        closed(&mut extra);
        send(&mut old_client, &mut old_router, b"primary");
        check_totals(&relay, [(1, 7, MID_READ_CAP), (0, 0, 0)]);

        relay.switch().unwrap();
        let mut new_client = connect(&relay);
        let mut new_router = accept(&standby);
        send(&mut new_client, &mut new_router, b"standby");
        old_router.shutdown(Shutdown::Both).unwrap();
        drop(old_router);
        relay.cut_primary().unwrap();
        assert_eq!(
            old_client.read(&mut [0]).unwrap_err().kind(),
            io::ErrorKind::ConnectionReset,
        );
        assert_eq!(
            relay.cut_primary().unwrap_err().kind(),
            io::ErrorKind::NotFound
        );
        send(&mut new_router, &mut new_client, &response);
        check_totals(&relay, [(1, 7, MID_READ_CAP), (1, 7, MID_READ_CAP + 17)]);
    }

    #[test]
    fn dropping_mid_read_relay_discards_the_unsent_primary_tail() {
        let primary = backend();
        let standby = backend();
        let relay = Relay::start_mid_read(
            primary.local_addr().unwrap().port(),
            standby.local_addr().unwrap().port(),
        )
        .unwrap();
        let mut client = connect(&relay);
        let mut router = accept(&primary);
        let cap = MID_READ_CAP as usize;
        router.write_all(&vec![b'b'; cap + 1]).unwrap();
        let mut prefix = vec![0; cap];
        client.read_exact(&mut prefix).unwrap();
        assert!(prefix.iter().all(|&byte| byte == b'b'));
        check_totals(&relay, [(1, 0, MID_READ_CAP), (0, 0, 0)]);
        drop(relay);
        closed(&mut client);
        closed(&mut router);
    }

    #[test]
    fn primary_eof_below_cap_still_allows_an_explicit_reset() {
        let primary = backend();
        let standby = backend();
        let mut relay = Relay::start_mid_read(
            primary.local_addr().unwrap().port(),
            standby.local_addr().unwrap().port(),
        )
        .unwrap();
        let mut client = connect(&relay);
        let mut router = accept(&primary);
        send(&mut router, &mut client, b"prefix");
        router.shutdown(Shutdown::Write).unwrap();
        // Wait for EOF to be sent upstream before cutting. A's clean EOF
        // cannot make the downstream read complete normally.
        client.shutdown(Shutdown::Write).unwrap();
        assert_eq!(router.read(&mut [0]).unwrap(), 0);
        relay.switch().unwrap();
        relay.cut_primary().unwrap();
        assert_eq!(
            client.read(&mut [0]).unwrap_err().kind(),
            io::ErrorKind::ConnectionReset,
        );
        check_totals(&relay, [(1, 0, 6), (0, 0, 0)]);
    }
}
