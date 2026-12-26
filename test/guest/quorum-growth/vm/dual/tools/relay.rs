//! Fixed TCP pass-through for the isolated dual-router guest lab.
//! No addresses come from the environment, CLI, clients, or a mutable route file.
#![forbid(unsafe_code)]

use std::{
    io::{self, Read, Write},
    net::{Ipv4Addr, Shutdown, SocketAddrV4, TcpListener, TcpStream},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

const BACKEND: u16 = 19000;
const OWNER4_PORT: u16 = 19104;
const CANDIDATE_READY: &str = "/host/candidate-ready";
const OWNER4_CUT: &str = "/host/owner4-cut";
const OWNER4_WARM_BYTES: usize = 1 << 20;
const OWNER4_DRAIN_LIMIT: Duration = Duration::from_secs(2);
const CONTROL: Ipv4Addr = Ipv4Addr::new(203, 0, 113, 10);
const ROUTER_A: Ipv4Addr = Ipv4Addr::new(203, 0, 113, 11);
const ROUTER_B: Ipv4Addr = Ipv4Addr::new(203, 0, 113, 12);
const LOCAL: Ipv4Addr = Ipv4Addr::LOCALHOST;
const OWNERS: std::ops::RangeInclusive<u16> = 19101..=19106;
const VOTERS: std::ops::RangeInclusive<u16> = 19201..=19203;
const CONNECT_LIMIT: Duration = Duration::from_millis(450);
const SESSION_LIMIT: Duration = Duration::from_secs(90);
const PROCESS_LIMIT: Duration = Duration::from_secs(300);
const READY_LIMIT: usize = 32;
const ACCEPT_LIMIT: usize = 512;
const FRONT_LIMIT: usize = 96;

#[derive(Clone, Debug)]
struct Route {
    listen: SocketAddrV4,
    first: SocketAddrV4,
    fallback: Option<SocketAddrV4>,
    witness: bool,
}

fn route(listen_ip: Ipv4Addr, dial_ip: Ipv4Addr, port: u16) -> Route {
    Route {
        listen: SocketAddrV4::new(listen_ip, port),
        first: SocketAddrV4::new(dial_ip, port),
        fallback: None,
        witness: false,
    }
}

fn routes(role: &str) -> io::Result<Vec<Route>> {
    let mut routes = Vec::new();
    match role {
        "control" => {
            let mut front = route(LOCAL, ROUTER_B, BACKEND);
            front.fallback = Some(SocketAddrV4::new(ROUTER_A, BACKEND));
            front.witness = true;
            routes.push(front);
            for port in OWNERS {
                let addr = Ipv4Addr::new(192, 0, 2, 2 + 4 * (port - 19101) as u8);
                routes.push(route(CONTROL, addr, port));
            }
            for port in VOTERS {
                let addr = Ipv4Addr::new(198, 51, 100, 2 + (port - 19201) as u8);
                routes.push(route(CONTROL, addr, port));
            }
        }
        "router-a" | "router-b" => {
            let ip = if role == "router-a" {
                ROUTER_A
            } else {
                ROUTER_B
            };
            routes.push(route(ip, LOCAL, BACKEND));
            for port in OWNERS.chain(VOTERS) {
                routes.push(route(LOCAL, CONTROL, port));
            }
        }
        _ => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "usage: relay control|router-a|router-b",
            ));
        }
    }
    Ok(routes)
}

fn dial(route: &Route) -> io::Result<(TcpStream, SocketAddrV4)> {
    let connect = |addr: SocketAddrV4| {
        TcpStream::connect_timeout(&addr.into(), CONNECT_LIMIT).map(|stream| (stream, addr))
    };
    match (connect(route.first), route.fallback) {
        (Err(_), Some(standby)) => connect(standby),
        (result, _) => result,
    }
}

struct Direction {
    bytes: [u8; 8192],
    first: usize,
    last: usize,
    eof: bool,
}

impl Direction {
    fn new() -> Self {
        Self {
            bytes: [0; 8192],
            first: 0,
            last: 0,
            eof: false,
        }
    }

    fn poll(
        &mut self,
        input: &mut TcpStream,
        output: &mut TcpStream,
        written: impl FnOnce(usize),
    ) -> io::Result<bool> {
        if self.eof {
            return Ok(false);
        }
        if self.first == self.last {
            let count = match input.read(&mut self.bytes) {
                Ok(0) => {
                    self.eof = true;
                    output.shutdown(Shutdown::Write)?;
                    return Ok(true);
                }
                Ok(count) => count,
                Err(error) if retry(&error) => return Ok(false),
                Err(error) => return Err(error),
            };
            self.first = 0;
            self.last = count;
        }
        match output.write(&self.bytes[self.first..self.last]) {
            Ok(0) => Err(io::ErrorKind::WriteZero.into()),
            Ok(count) => {
                self.first += count;
                written(count);
                Ok(true)
            }
            Err(error) if retry(&error) => Ok(false),
            Err(error) => Err(error),
        }
    }
}

fn retry(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
    )
}

#[derive(Debug, PartialEq, Eq)]
enum PumpEnd {
    Eof,
    Fenced,
}

fn pump(
    client: &mut TcpStream,
    server: &mut TcpStream,
    deadline: Instant,
    stopped: impl Fn() -> bool,
    return_bytes: impl Fn(usize),
) -> io::Result<PumpEnd> {
    client.set_nodelay(true)?;
    server.set_nodelay(true)?;
    client.set_nonblocking(true)?;
    server.set_nonblocking(true)?;
    let (mut request, mut response) = (Direction::new(), Direction::new());
    while !(request.eof && response.eof) {
        if stopped() {
            return Ok(PumpEnd::Fenced);
        }
        if Instant::now() >= deadline {
            return Err(io::ErrorKind::TimedOut.into());
        }
        let sent = request.poll(client, server, |_| {})?;
        let returned = response.poll(server, client, &return_bytes)?;
        if !sent && !returned {
            thread::sleep(Duration::from_millis(1));
        }
    }
    Ok(PumpEnd::Eof)
}

fn bind_route(route: Route) -> io::Result<(TcpListener, Route)> {
    let socket = TcpListener::bind(route.listen)?;
    if socket.local_addr()? != route.listen.into() {
        return Err(io::Error::other("relay bound the wrong address"));
    }
    socket.set_nonblocking(true)?;
    Ok((socket, route))
}

fn withhold_route(routes: &mut Vec<Route>, address: SocketAddrV4) -> io::Result<Route> {
    let index = routes
        .iter()
        .position(|route| route.listen == address)
        .ok_or_else(|| io::Error::other("missing gated owner relay route"))?;
    require_refused(address, CONNECT_LIMIT)?;
    Ok(routes.remove(index))
}

fn require_refused(address: SocketAddrV4, limit: Duration) -> io::Result<()> {
    match TcpStream::connect_timeout(&address.into(), limit) {
        Err(error) if error.kind() == io::ErrorKind::ConnectionRefused => Ok(()),
        Err(error) => Err(error),
        Ok(_) => Err(io::Error::other(
            "gated owner relay port already accepts connections",
        )),
    }
}

fn empty_marker(path: &str, invalid: &str) -> io::Result<bool> {
    match std::fs::symlink_metadata(path) {
        Ok(metadata) if metadata.is_file() && metadata.len() == 0 => Ok(true),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error),
        Ok(_) => Err(io::Error::other(invalid)),
    }
}

fn candidate_ready() -> io::Result<bool> {
    empty_marker(CANDIDATE_READY, "invalid owner candidate readiness marker")
}

fn owner4_cut() -> io::Result<bool> {
    empty_marker(OWNER4_CUT, "invalid owner4 cut marker")
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Owner4Mode {
    Normal,
    Gated,
    Live,
}

#[derive(Default)]
struct Owner4Witness {
    fenced: AtomicBool,
    bytes: AtomicUsize,
}

impl Owner4Witness {
    fn fenced(&self) -> bool {
        self.fenced.load(Ordering::Acquire)
    }

    fn record(&self, count: usize) {
        // This is a lower bound on successful downstream TCP writes. Once
        // the proof threshold is reached no further accounting is needed.
        let mut seen = self.bytes.load(Ordering::Relaxed);
        while seen < OWNER4_WARM_BYTES {
            let next = seen.saturating_add(count).min(OWNER4_WARM_BYTES);
            match self
                .bytes
                .compare_exchange(seen, next, Ordering::Relaxed, Ordering::Relaxed)
            {
                Ok(_) => break,
                Err(current) => seen = current,
            }
        }
    }
}

struct Session {
    owner4: bool,
    task: JoinHandle<()>,
}

fn reap_finished(running: &mut Vec<Session>) -> io::Result<()> {
    let mut index = 0;
    while index < running.len() {
        if running[index].task.is_finished() {
            running
                .swap_remove(index)
                .task
                .join()
                .map_err(|_| io::Error::other("lab relay worker panicked"))?;
        } else {
            index += 1;
        }
    }
    Ok(())
}

enum LiveCut {
    Open,
    Draining(Instant),
    Closed,
}

impl LiveCut {
    fn poll(
        &mut self,
        cut: bool,
        witness: &Owner4Witness,
        address: SocketAddrV4,
        listeners: &mut Vec<(TcpListener, Route)>,
        running: &[Session],
        deadline: Instant,
    ) -> io::Result<bool> {
        if matches!(self, Self::Open) && cut {
            // The accept loop owns the listener. After removal, only
            // already accepted sessions can touch the retiring route.
            let index = listeners
                .iter()
                .position(|(_, route)| route.listen == address)
                .ok_or_else(|| io::Error::other("missing live owner4 listener"))?;
            drop(listeners.swap_remove(index));
            witness.fenced.store(true, Ordering::Release);
            *self = Self::Draining(deadline.min(Instant::now() + OWNER4_DRAIN_LIMIT));
        }
        if let Self::Draining(until) = self {
            let remaining = until.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "owner4 relay drain",
                ));
            }
            if !running.iter().any(|session| session.owner4) {
                require_refused(address, remaining.min(CONNECT_LIMIT))?;
                *self = Self::Closed;
                return Ok(true);
            }
        }
        Ok(false)
    }
}

fn serve(role: &str, mode: Owner4Mode) -> io::Result<()> {
    let mut routes = routes(role)?;
    if mode != Owner4Mode::Normal && role == "control" {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "owner4 mode requires a router relay",
        ));
    }
    let owner4_address = SocketAddrV4::new(LOCAL, OWNER4_PORT);
    let live_owner4 = if mode == Owner4Mode::Live {
        if owner4_cut()? {
            return Err(io::Error::other("stale owner4 cut marker"));
        }
        Some(Arc::new(Owner4Witness::default()))
    } else {
        None
    };
    let mut pending_owner4 = if mode == Owner4Mode::Gated {
        if candidate_ready()? {
            return Err(io::Error::other("stale owner candidate readiness marker"));
        }
        Some(withhold_route(&mut routes, owner4_address)?)
    } else {
        None
    };
    let mut listeners = routes
        .into_iter()
        .map(bind_route)
        .collect::<io::Result<Vec<_>>>()?;
    if pending_owner4.is_some() {
        println!("LAB_RELAY_OWNER4 role={role} state=closed");
    } else if live_owner4.is_some() {
        println!("LAB_RELAY_OWNER4 role={role} state=open");
    }
    println!("LAB_RELAY_READY role={role}");
    let until = Instant::now() + PROCESS_LIMIT;
    let mut running: Vec<Session> = Vec::new();
    let mut live_cut = LiveCut::Open;
    let mut warm_reported = false;
    let router_b_stopped = Arc::new(AtomicBool::new(false));
    let mut accepted = 0;
    let mut witnessed = 0;
    while Instant::now() < until {
        if pending_owner4.is_some() && candidate_ready()? {
            let route = pending_owner4.take().expect("withheld owner4 route");
            listeners.push(bind_route(route)?);
            println!("LAB_RELAY_OWNER4 role={role} state=open");
        }
        if role == "control" && !router_b_stopped.load(Ordering::Relaxed) {
            match std::fs::symlink_metadata("/host/router-b-stopped") {
                Ok(metadata) if metadata.is_file() && metadata.len() == 0 => {
                    router_b_stopped.store(true, Ordering::Release);
                }
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                _ => return Err(io::Error::other("invalid router stop marker")),
            }
        }

        reap_finished(&mut running)?;
        if let Some(owner4) = &live_owner4 {
            let cut = matches!(live_cut, LiveCut::Open) && owner4_cut()?;
            if live_cut.poll(cut, owner4, owner4_address, &mut listeners, &running, until)? {
                println!("LAB_RELAY_OWNER4 role={role} state=closed");
            }
            if matches!(live_cut, LiveCut::Open)
                && !warm_reported
                && owner4.bytes.load(Ordering::Relaxed) == OWNER4_WARM_BYTES
            {
                println!("LAB_RELAY_OWNER4 role={role} state=warm bytes={OWNER4_WARM_BYTES}");
                warm_reported = true;
            }
        }
        for (listener, route) in &listeners {
            let (mut client, peer) = match listener.accept() {
                Ok(pair) => pair,
                Err(error) if retry(&error) => continue,
                Err(error) => return Err(error),
            };
            // Each router-side ingress and control-side backend is private
            // to the fixed peer list. This is a fixture boundary check.
            let allowed = matches!(
                (role, route.listen.ip(), peer.ip()),
                (_, &LOCAL, std::net::IpAddr::V4(LOCAL))
                    | (
                        "control",
                        &CONTROL,
                        std::net::IpAddr::V4(ROUTER_A | ROUTER_B)
                    )
                    | ("router-a", &ROUTER_A, std::net::IpAddr::V4(CONTROL))
                    | ("router-b", &ROUTER_B, std::net::IpAddr::V4(CONTROL))
            );
            if !allowed {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "unexpected lab relay peer",
                ));
            }
            accepted += 1;
            witnessed += usize::from(route.witness);
            if accepted > ACCEPT_LIMIT || witnessed > FRONT_LIMIT || running.len() >= READY_LIMIT {
                return Err(io::Error::other("lab relay connection budget exhausted"));
            }
            if route.witness {
                println!("LAB_RELAY_ACCEPT id={witnessed} client={peer}");
            }
            let mut route = route.clone();
            let stopped = Arc::clone(&router_b_stopped);
            let owner4 = live_owner4
                .as_ref()
                .filter(|_| route.listen == owner4_address)
                .cloned();
            running.push(Session {
                owner4: owner4.is_some(),
                task: thread::Builder::new()
                    .stack_size(128 << 10)
                    .spawn(move || {
                        let owner4_fenced = || owner4.as_deref().is_some_and(Owner4Witness::fenced);
                        if owner4_fenced() {
                            return;
                        }
                        if route.witness && stopped.load(Ordering::Acquire) {
                            route.first = route.fallback.take().expect("control fallback");
                        }
                        let connected = dial(&route);
                        if route.witness {
                            match &connected {
                                Ok((_, target)) => println!(
                                    "LAB_RELAY_CONNECT id={witnessed} client={peer} backend={target}"
                                ),
                                Err(error) => println!(
                                    "LAB_RELAY_REFUSED id={witnessed} client={peer} kind={:?}",
                                    error.kind()
                                ),
                            }
                        }
                        if !route.witness && let Err(error) = &connected {
                            eprintln!("LAB_RELAY_BACKEND_REFUSED id={accepted} listen={} target={} kind={:?}",
                                route.listen, route.first, error.kind());
                        }
                        if let Ok((mut server, target)) = connected {
                            // A failed transport never replays caller bytes.
                            let result = pump(
                                &mut client,
                                &mut server,
                                until.min(Instant::now() + SESSION_LIMIT),
                                || {
                                    owner4_fenced()
                                        || (route.witness
                                            && target.ip() == &ROUTER_B
                                            && stopped.load(Ordering::Acquire))
                                },
                                |count| {
                                    if let Some(owner4) = &owner4 {
                                        owner4.record(count);
                                    }
                                },
                            );
                            if route.witness {
                                // Emit the fence receipt before the socket
                                // drops and the reader can start a retry.
                                let terminal = match &result {
                                    Ok(end) => format!("{end:?}"),
                                    Err(error) => format!("{:?}", error.kind()),
                                };
                                println!("LAB_RELAY_CLOSED id={witnessed} kind={terminal}");
                            } else if result.is_err_and(|error| error.kind() == io::ErrorKind::TimedOut) {
                                eprintln!("LAB_RELAY_BACKEND_TIMEOUT id={accepted}");
                            }
                        }
                    })?,
            });
        }
        thread::sleep(Duration::from_millis(2));
    }
    Err(io::Error::new(
        io::ErrorKind::TimedOut,
        "lab relay process deadline",
    ))
}

fn main() -> io::Result<()> {
    let mut args = std::env::args().skip(1);
    let role = args.next().unwrap_or_default();
    let mode = match args.next().as_deref() {
        None => Owner4Mode::Normal,
        Some("--owner4-gated") if args.next().is_none() => Owner4Mode::Gated,
        Some("--owner4-live") if args.next().is_none() => Owner4Mode::Live,
        _ => return Err(io::ErrorKind::InvalidInput.into()),
    };
    serve(&role, mode)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::SocketAddr;

    fn bind() -> TcpListener {
        TcpListener::bind(SocketAddrV4::new(LOCAL, 0)).unwrap()
    }

    fn addr(socket: &TcpListener) -> SocketAddrV4 {
        match socket.local_addr().unwrap() {
            SocketAddr::V4(value) => value,
            _ => unreachable!(),
        }
    }

    fn short() -> Instant {
        Instant::now() + Duration::from_secs(2)
    }

    #[test]
    fn gated_route_is_unbound_and_accepts_only_a_fresh_connection_after_open() {
        let reserved = bind();
        let withheld_address = addr(&reserved);
        let other = bind();
        let other_address = addr(&other);
        let mut routes = vec![
            route(LOCAL, CONTROL, withheld_address.port()),
            route(LOCAL, CONTROL, other_address.port()),
        ];
        assert!(withhold_route(&mut routes, withheld_address).is_err());
        assert_eq!(routes.len(), 2);
        drop(reserved);
        let withheld = withhold_route(&mut routes, withheld_address).unwrap();
        assert_eq!(routes.len(), 1);
        assert_eq!(routes[0].listen, other_address);
        let dial = || TcpStream::connect_timeout(&withheld_address.into(), CONNECT_LIMIT);
        assert_eq!(dial().unwrap_err().kind(), io::ErrorKind::ConnectionRefused);

        let (socket, restored) = bind_route(withheld).unwrap();
        assert_eq!(restored.listen, withheld_address);
        assert_eq!(
            restored.first,
            SocketAddrV4::new(CONTROL, withheld_address.port())
        );
        assert_eq!(
            socket.accept().unwrap_err().kind(),
            io::ErrorKind::WouldBlock
        );

        let fresh = dial().unwrap();
        let until = short();
        let client = loop {
            match socket.accept() {
                Ok((_, client)) => break client,
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                    assert!(Instant::now() < until, "fresh accept deadline");
                    thread::yield_now();
                }
                Err(error) => panic!("fresh accept: {error}"),
            }
        };
        assert_eq!(client, fresh.local_addr().unwrap());
    }

    #[test]
    fn live_cut_counts_only_downstream_bytes_and_closes_before_acknowledging() {
        let ingress = bind();
        let address = addr(&ingress);
        let upstream = bind();
        let other = bind();
        let other_address = addr(&other);
        let mut client = TcpStream::connect(address).unwrap();
        let (mut input, _) = ingress.accept().unwrap();
        let mut output = TcpStream::connect(addr(&upstream)).unwrap();
        let (mut server, _) = upstream.accept().unwrap();
        for peer in [&client, &server] {
            peer.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
            peer.set_write_timeout(Some(Duration::from_secs(2)))
                .unwrap();
        }
        let mut listeners = vec![
            (ingress, route(LOCAL, CONTROL, address.port())),
            (other, route(LOCAL, CONTROL, other_address.port())),
        ];
        let witness = Arc::new(Owner4Witness::default());
        let worker_witness = Arc::clone(&witness);
        let until = Instant::now() + Duration::from_secs(8);
        let mut running = vec![Session {
            owner4: true,
            task: thread::spawn(move || {
                assert_eq!(
                    pump(
                        &mut input,
                        &mut output,
                        until,
                        || worker_witness.fenced(),
                        |count| worker_witness.record(count),
                    )
                    .unwrap(),
                    PumpEnd::Fenced,
                );
            }),
        }];
        let payload = [0xa9; 8192];
        let mut received = [0; 8192];
        for _ in 0..OWNER4_WARM_BYTES / payload.len() {
            client.write_all(&payload).unwrap();
            server.read_exact(&mut received).unwrap();
            assert_eq!(received, payload);
        }
        assert_eq!(witness.bytes.load(Ordering::Relaxed), 0);
        for _ in 0..=OWNER4_WARM_BYTES / payload.len() {
            server.write_all(&payload).unwrap();
            client.read_exact(&mut received).unwrap();
            assert_eq!(received, payload);
        }
        while witness.bytes.load(Ordering::Relaxed) != OWNER4_WARM_BYTES {
            assert!(Instant::now() < until);
            thread::yield_now();
        }

        let mut cut = LiveCut::Open;
        assert!(
            !cut.poll(true, &witness, address, &mut listeners, &running, until)
                .unwrap()
        );
        assert!(witness.fenced());
        require_refused(address, CONNECT_LIMIT).unwrap();
        // Both ends of the established pump must see closure before the
        // route can be reported closed, and the selected handle must be joined.
        assert_eq!(client.read(&mut received).unwrap(), 0);
        assert_eq!(server.read(&mut received).unwrap(), 0);
        assert!(
            !cut.poll(false, &witness, address, &mut listeners, &running, until)
                .unwrap()
        );
        let drain = short();
        while !running.is_empty() {
            assert!(Instant::now() < drain);
            reap_finished(&mut running).unwrap();
            thread::yield_now();
        }
        assert!(
            cut.poll(false, &witness, address, &mut listeners, &running, until)
                .unwrap()
        );
        assert!(
            !cut.poll(true, &witness, address, &mut listeners, &running, until)
                .unwrap()
        );
        assert_eq!(listeners.len(), 1);
        let _other_client =
            TcpStream::connect_timeout(&other_address.into(), CONNECT_LIMIT).unwrap();
        listeners[0].0.accept().unwrap();
    }

    #[test]
    fn idle_nonblocking_reads_do_not_replay_drained_bytes() {
        let ingress = bind();
        let mut client = TcpStream::connect(ingress.local_addr().unwrap()).unwrap();
        let (mut input, _) = ingress.accept().unwrap();
        let egress = bind();
        let mut output = TcpStream::connect(egress.local_addr().unwrap()).unwrap();
        let (mut server, _) = egress.accept().unwrap();
        input.set_nonblocking(true).unwrap();
        server
            .set_read_timeout(Some(Duration::from_secs(1)))
            .unwrap();
        let mut transfer = Direction::new();
        client.write_all(b"first").unwrap();
        let until = Instant::now() + Duration::from_secs(1);
        while !transfer.poll(&mut input, &mut output, |_| {}).unwrap() {
            assert!(Instant::now() < until);
            thread::yield_now();
        }
        let mut seen = [0; 5];
        server.read_exact(&mut seen).unwrap();
        assert_eq!(&seen, b"first");
        assert!(!transfer.poll(&mut input, &mut output, |_| {}).unwrap());
        assert!(!transfer.poll(&mut input, &mut output, |_| {}).unwrap());
        client.write_all(b"fresh").unwrap();
        while !transfer.poll(&mut input, &mut output, |_| {}).unwrap() {
            assert!(Instant::now() < until);
            thread::yield_now();
        }
        server.read_exact(&mut seen).unwrap();
        assert_eq!(&seen, b"fresh");
    }

    #[test]
    fn fixed_routes_keep_only_the_client_endpoint_on_fallback() {
        let control = routes("control").unwrap();
        assert_eq!(control.len(), 10);
        assert_eq!(control[0].first, SocketAddrV4::new(ROUTER_B, 19000));
        assert_eq!(
            control[0].fallback,
            Some(SocketAddrV4::new(ROUTER_A, 19000))
        );
        assert!(control[1..].iter().all(|route| route.fallback.is_none()));
        for role in ["router-a", "router-b"] {
            let router = routes(role).unwrap();
            assert_eq!(router.len(), 10);
            assert!(
                router
                    .iter()
                    .all(|route| route.fallback.is_none() && !route.witness)
            );
            for (source, gateway) in router[1..].iter().zip(&control[1..]) {
                assert_eq!(source.first, gateway.listen);
                assert_eq!(source.listen.ip(), &LOCAL);
            }
        }
        assert!(routes("anything-else").is_err());
    }

    #[test]
    fn fallback_is_available_only_before_the_first_byte() {
        let primary = bind();
        let standby = bind();
        let client_side = bind();
        let route = Route {
            listen: addr(&client_side),
            first: addr(&primary),
            fallback: Some(addr(&standby)),
            witness: true,
        };

        let (mut server, selected) = dial(&route).unwrap();
        assert_eq!(selected, addr(&primary));
        let (mut accepted, _) = primary.accept().unwrap();
        accepted
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        let mut client = TcpStream::connect(addr(&client_side)).unwrap();
        client
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        let (mut relay, _) = client_side.accept().unwrap();
        let task = thread::spawn(move || pump(&mut relay, &mut server, short(), || false, |_| {}));
        client.write_all(b"attempt").unwrap();
        let mut expected = [0; 7];
        accepted.read_exact(&mut expected).unwrap();
        assert_eq!(&expected, b"attempt");
        accepted.shutdown(Shutdown::Both).unwrap();
        drop(accepted);
        let mut response = Vec::new();
        client.read_to_end(&mut response).unwrap();
        assert!(response.is_empty());
        drop(client);
        if let Err(error) = task.join().unwrap() {
            assert!(
                matches!(
                    error.kind(),
                    io::ErrorKind::BrokenPipe
                        | io::ErrorKind::ConnectionReset
                        | io::ErrorKind::NotConnected
                ),
                "{error}"
            );
        }
        standby.set_nonblocking(true).unwrap();
        assert_eq!(
            standby.accept().unwrap_err().kind(),
            io::ErrorKind::WouldBlock
        );
        drop(primary);

        let (_, selected) = dial(&route).unwrap();
        assert_eq!(selected, addr(&standby));
    }

    #[test]
    fn separates_fence_from_socket_io_and_leaves_retirement_to_caller() {
        let ingress = bind();
        let upstream = bind();
        let mut downstream_peer = TcpStream::connect(addr(&ingress)).unwrap();
        let (mut downstream, _) = ingress.accept().unwrap();
        let mut server = TcpStream::connect(addr(&upstream)).unwrap();
        let (_upstream_peer, _) = upstream.accept().unwrap();
        assert_eq!(
            pump(&mut downstream, &mut server, short(), || true, |_| {}).unwrap(),
            PumpEnd::Fenced,
        );
        // The relay can publish the fence while it still owns the socket.
        downstream_peer.set_nonblocking(true).unwrap();
        let mut buffer = [0];
        assert_eq!(
            downstream_peer.read(&mut buffer).unwrap_err().kind(),
            io::ErrorKind::WouldBlock,
        );
        drop(downstream);
        downstream_peer.set_nonblocking(false).unwrap();
        downstream_peer
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        assert_eq!(downstream_peer.read(&mut buffer).unwrap(), 0);
    }

    #[test]
    fn half_close_allows_a_complete_reply() {
        let server_side = bind();
        let client_side = bind();
        let mut server = TcpStream::connect(addr(&server_side)).unwrap();
        let mut client = TcpStream::connect(addr(&client_side)).unwrap();
        let (mut peer, _) = server_side.accept().unwrap();
        let (mut relay, _) = client_side.accept().unwrap();
        let task = thread::spawn(move || pump(&mut relay, &mut server, short(), || false, |_| {}));
        for socket in [&peer, &client] {
            socket
                .set_read_timeout(Some(Duration::from_secs(2)))
                .unwrap();
        }

        client.write_all(b"question").unwrap();
        client.shutdown(Shutdown::Write).unwrap();
        let mut received = Vec::new();
        peer.read_to_end(&mut received).unwrap();
        assert_eq!(received, b"question");
        peer.write_all(b"answer").unwrap();
        peer.shutdown(Shutdown::Write).unwrap();
        received.clear();
        client.read_to_end(&mut received).unwrap();
        assert_eq!(received, b"answer");
        task.join().unwrap().unwrap();
    }
}
