//! Fixed IPv4 TCP relay for the isolated disposable cache trials.
#![forbid(unsafe_code)]

use std::{
    io::{self, Read, Write},
    net::{IpAddr, Ipv4Addr, Shutdown, SocketAddr, SocketAddrV4, TcpListener, TcpStream},
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

const LOCAL: Ipv4Addr = Ipv4Addr::LOCALHOST;
const PORTS: [u16; 5] = [19101, 19102, 19201, 19202, 19103];
const AC0: SocketAddrV4 = SocketAddrV4::new(LOCAL, PORTS[2]);
const CAS0: SocketAddrV4 = SocketAddrV4::new(LOCAL, PORTS[0]);
const CONNECT: Duration = Duration::from_millis(450);
const SESSION: Duration = Duration::from_secs(90);
const PROCESS: Duration = Duration::from_secs(300);
const DRAIN: Duration = Duration::from_secs(2);
const POLL: Duration = Duration::from_millis(2);
const MAX_ACTIVE: usize = 32;
const MAX_ACCEPTS: usize = 512;

const fn lan(slot: u8) -> Ipv4Addr {
    Ipv4Addr::new(203, 0, 113, 10 + slot)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Route {
    listen: SocketAddrV4,
    target: SocketAddrV4,
    peers: [Ipv4Addr; 2],
}

impl Route {
    fn local(port: u16, target: SocketAddrV4) -> Self {
        Self {
            listen: SocketAddrV4::new(LOCAL, port),
            target,
            peers: [LOCAL; 2],
        }
    }

    fn allows(self, peer: IpAddr) -> bool {
        matches!(peer, IpAddr::V4(ip) if self.peers.contains(&ip))
    }
}

fn last_slot(fleet: bool) -> u8 {
    if fleet { 7 } else { 6 }
}

fn routes(slot: u8, fleet: bool) -> Vec<Route> {
    if slot <= 2 {
        let mut routes: Vec<_> = PORTS
            .into_iter()
            .zip(3..=last_slot(fleet))
            .map(|(port, owner)| Route::local(port, SocketAddrV4::new(lan(owner), port)))
            .collect();
        routes.push(if slot == 1 {
            Route::local(19001, SocketAddrV4::new(lan(2), 19000))
        } else {
            Route {
                listen: SocketAddrV4::new(lan(2), 19000),
                target: SocketAddrV4::new(LOCAL, 19000),
                peers: [lan(1); 2],
            }
        });
        routes
    } else {
        let port = PORTS[usize::from(slot - 3)];
        vec![Route {
            listen: SocketAddrV4::new(lan(slot), port),
            target: SocketAddrV4::new(LOCAL, port),
            peers: [lan(1), lan(2)],
        }]
    }
}

// The Bazel client talks only to the two public edge ports. Storage
// routes and their edge peers are unchanged from the ordinary trial.
fn bazel_routes(slot: u8, live: bool) -> Vec<Route> {
    match slot {
        7 => [1, 2]
            .map(|edge| Route::local(18999 + u16::from(edge), SocketAddrV4::new(lan(edge), 19000)))
            .into(),
        1 | 2 => {
            let mut mapped = routes(slot, false);
            mapped.pop();
            if live {
                for (port, owner) in [(19103, 8), (19104, 9)] {
                    mapped.push(Route::local(port, SocketAddrV4::new(lan(owner), port)));
                }
            }
            mapped.push(Route {
                listen: SocketAddrV4::new(lan(slot), 19000),
                target: SocketAddrV4::new(LOCAL, 19000),
                peers: [lan(7); 2],
            });
            mapped
        }
        8 | 9 if live => {
            let port = 19095 + u16::from(slot);
            vec![Route {
                listen: SocketAddrV4::new(lan(slot), port),
                target: SocketAddrV4::new(LOCAL, port),
                peers: [lan(1), lan(2)],
            }]
        }
        _ => routes(slot, false),
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Trial {
    Action,
    Fleet,
    Bazel,
    LiveBazel,
    Replacement,
    Steady,
}

impl Trial {
    fn fleet(self) -> bool {
        matches!(self, Self::Fleet | Self::Replacement | Self::Steady)
    }

    fn paths(self, slot: u8) -> Vec<Route> {
        let mut paths = if matches!(self, Self::Bazel | Self::LiveBazel) {
            bazel_routes(slot, self == Self::LiveBazel)
        } else {
            routes(slot, self.fleet())
        };
        if self == Self::Steady {
            // No listener may claim the retired slot after the cold boot.
            paths.retain(|route| route.listen != CAS0);
        }
        paths
    }

    fn outage(self) -> Option<(&'static Path, SocketAddrV4)> {
        match self {
            Self::Action => Some((Path::new("/host/ac0-cut"), AC0)),
            Self::Bazel | Self::LiveBazel | Self::Replacement => {
                Some((Path::new("/host/cas0-cut"), CAS0))
            }
            Self::Fleet | Self::Steady => None,
        }
    }
}

fn parse_slot(mut args: impl Iterator<Item = String>) -> io::Result<(u8, Trial)> {
    let usage = || {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "usage: relay SLOT [--fleet|--bazel|--bazel-live|--rolling|--steady]",
        )
    };
    let slot = args.next().ok_or_else(usage)?;
    let trial = match args.next().as_deref() {
        None => Trial::Action,
        Some("--fleet") if args.next().is_none() => Trial::Fleet,
        Some("--bazel") if args.next().is_none() => Trial::Bazel,
        Some("--bazel-live") if args.next().is_none() => Trial::LiveBazel,
        Some("--rolling") if args.next().is_none() => Trial::Replacement,
        Some("--steady") if args.next().is_none() => Trial::Steady,
        _ => return Err(usage()),
    };
    match slot.as_bytes() {
        b"3" if trial == Trial::Steady => Err(usage()),
        [digit @ b'1'..=b'9'] if trial == Trial::LiveBazel => Ok((*digit - b'0', trial)),
        [digit @ b'1'..=b'9']
            if *digit - b'0' <= last_slot(trial.fleet() || trial == Trial::Bazel) =>
        {
            Ok((*digit - b'0', trial))
        }
        _ => Err(usage()),
    }
}

fn marked(path: &Path) -> io::Result<bool> {
    match path.symlink_metadata() {
        Ok(info) if info.is_file() && info.len() == 0 => Ok(true),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error),
        Ok(_) => Err(io::Error::other("invalid owner cut marker")),
    }
}

fn pending(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
    )
}

struct Direction {
    first: usize,
    end: usize,
    eof: bool,
    bytes: [u8; 8192],
}

impl Direction {
    fn new() -> Self {
        Self {
            first: 0,
            end: 0,
            eof: false,
            bytes: [0; 8192],
        }
    }

    fn pump(&mut self, input: &mut TcpStream, output: &mut TcpStream) -> io::Result<bool> {
        if self.eof {
            return Ok(false);
        }
        if self.first == self.end {
            self.end = match input.read(&mut self.bytes) {
                Ok(0) => {
                    self.eof = true;
                    output.shutdown(Shutdown::Write)?;
                    return Ok(true);
                }
                Ok(n) => n,
                Err(error) if pending(&error) => return Ok(false),
                Err(error) => return Err(error),
            };
            self.first = 0;
        }
        match output.write(&self.bytes[self.first..self.end]) {
            Ok(0) => Err(io::ErrorKind::WriteZero.into()),
            Ok(n) => {
                self.first += n;
                Ok(true)
            }
            Err(error) if pending(&error) => Ok(false),
            Err(error) => Err(error),
        }
    }
}

fn transfer(
    client: &mut TcpStream,
    server: &mut TcpStream,
    deadline: Instant,
    fence: &AtomicBool,
) -> io::Result<()> {
    for socket in [&*client, &*server] {
        socket.set_nonblocking(true)?;
        socket.set_nodelay(true)?;
    }
    let mut request = Direction::new();
    let mut response = Direction::new();
    while !(request.eof && response.eof)
        && !fence.load(Ordering::Acquire)
        && Instant::now() < deadline
    {
        let outbound = request.pump(client, server)?;
        let inbound = response.pump(server, client)?;
        if !outbound && !inbound {
            thread::sleep(POLL);
        }
    }
    Ok(())
}

struct Listener {
    socket: TcpListener,
    route: Route,
    fence: Arc<AtomicBool>,
}

impl Listener {
    fn bind(mut route: Route) -> io::Result<Self> {
        let socket = TcpListener::bind(route.listen)?;
        socket.set_nonblocking(true)?;
        let SocketAddr::V4(listen) = socket.local_addr()? else {
            return Err(io::Error::other("relay did not bind an IPv4 listener"));
        };
        if route.listen.port() != 0 && listen != route.listen {
            return Err(io::Error::other("relay bound the wrong address"));
        }
        // Tests use port zero to obtain listeners without racing another bind.
        route.listen = listen;
        Ok(Self {
            socket,
            route,
            fence: Arc::default(),
        })
    }
}

struct Session {
    listen: SocketAddrV4,
    worker: JoinHandle<()>,
}

struct Relay {
    listeners: Vec<Listener>,
    sessions: Vec<Session>,
    accepted: usize,
}

impl Relay {
    fn bind(routes: Vec<Route>) -> io::Result<Self> {
        Ok(Self {
            listeners: routes
                .into_iter()
                .map(Listener::bind)
                .collect::<io::Result<_>>()?,
            sessions: Vec::with_capacity(MAX_ACTIVE),
            accepted: 0,
        })
    }

    fn reap(&mut self) -> io::Result<()> {
        let mut i = 0;
        while i < self.sessions.len() {
            if self.sessions[i].worker.is_finished() {
                self.sessions
                    .swap_remove(i)
                    .worker
                    .join()
                    .map_err(|_| io::Error::other("relay session panicked"))?;
            } else {
                i += 1;
            }
        }
        Ok(())
    }

    fn accept(&mut self, until: Instant) -> io::Result<()> {
        for listener in &self.listeners {
            let (mut client, peer) = match listener.socket.accept() {
                Ok(pair) => pair,
                Err(error) if pending(&error) => continue,
                Err(error) => return Err(error),
            };
            let route = listener.route;
            if !route.allows(peer.ip()) {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "unexpected relay peer",
                ));
            }
            if self.accepted == MAX_ACCEPTS || self.sessions.len() == MAX_ACTIVE {
                return Err(io::Error::other("relay session capacity exhausted"));
            }
            self.accepted += 1;
            let fence = Arc::clone(&listener.fence);
            let deadline = until.min(Instant::now() + SESSION);
            let worker = thread::Builder::new()
                .stack_size(128 << 10)
                .spawn(move || {
                    let connect = deadline
                        .saturating_duration_since(Instant::now())
                        .min(CONNECT);
                    if connect.is_zero() || fence.load(Ordering::Acquire) {
                        return;
                    }
                    if let Ok(mut server) =
                        TcpStream::connect_timeout(&route.target.into(), connect)
                    {
                        // No replay or alternate destination, including on timeout.
                        let _ = transfer(&mut client, &mut server, deadline, &fence);
                        let _ = server.shutdown(Shutdown::Both);
                    }
                    let _ = client.shutdown(Shutdown::Both);
                })?;
            self.sessions.push(Session {
                listen: route.listen,
                worker,
            });
        }
        Ok(())
    }

    fn start_close(&mut self, address: SocketAddrV4) -> io::Result<()> {
        let index = self
            .listeners
            .iter()
            .position(|entry| entry.route.listen == address)
            .ok_or_else(|| io::Error::other("missing owner relay listener"))?;
        let listener = self.listeners.swap_remove(index);
        listener.fence.store(true, Ordering::Release);
        drop(listener);
        Ok(())
    }

    fn closed(&self, address: SocketAddrV4, deadline: Instant) -> io::Result<bool> {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "owner relay drain deadline",
            ));
        }
        if self
            .sessions
            .iter()
            .any(|session| session.listen == address)
        {
            return Ok(false);
        }
        match TcpStream::connect_timeout(&address.into(), remaining.min(CONNECT)) {
            Err(error) if error.kind() == io::ErrorKind::ConnectionRefused => {
                if Instant::now() < deadline {
                    Ok(true)
                } else {
                    Err(io::Error::new(
                        io::ErrorKind::TimedOut,
                        "owner refusal proof deadline",
                    ))
                }
            }
            Err(error) => Err(error),
            Ok(_) => Err(io::Error::other(
                "closed owner relay still accepts connections",
            )),
        }
    }
}

enum Cut {
    Open,
    Draining(Instant),
    Closed,
}

fn report(kind: &str, slot: u8) -> io::Result<()> {
    let mut stdout = io::stdout().lock();
    writeln!(stdout, "RELAY_{kind} slot={slot}")?;
    stdout.flush()
}

fn serve((slot, mode): (u8, Trial)) -> io::Result<()> {
    let outage = mode.outage().filter(|_| slot <= 2);
    if slot <= 2 && (marked(Path::new("/host/ac0-cut"))? || marked(Path::new("/host/cas0-cut"))?) {
        return Err(io::Error::other("stale cut marker at relay startup"));
    }
    let mut relay = Relay::bind(mode.paths(slot))?;
    report("READY", slot)?;
    let until = Instant::now() + PROCESS;
    let mut cut = Cut::Open;
    while Instant::now() < until {
        relay.reap()?;
        if let Some((marker, address)) = outage {
            if matches!(cut, Cut::Open) && marked(marker)? {
                relay.start_close(address)?;
                cut = Cut::Draining(until.min(Instant::now() + DRAIN));
            }
            if let Cut::Draining(deadline) = cut
                && relay.closed(address, deadline)?
            {
                cut = Cut::Closed;
                report("CLOSED", slot)?;
            }
        }
        relay.accept(until)?;
        thread::sleep(POLL);
    }
    Err(io::Error::new(
        io::ErrorKind::TimedOut,
        "relay process deadline",
    ))
}

fn main() -> std::process::ExitCode {
    match parse_slot(std::env::args().skip(1)).and_then(serve) {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("relay: {error}");
            std::process::ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fixed_routes_select_only_their_exact_guests_and_peers() {
        for edge in 1..=2 {
            let routes = routes(edge, false);
            assert_eq!(routes.len(), 5);
            for (route, (port, host)) in
                routes
                    .iter()
                    .zip([(19101, 13), (19102, 14), (19201, 15), (19202, 16)])
            {
                assert_eq!(route.listen, SocketAddrV4::new(LOCAL, port));
                assert_eq!(
                    route.target,
                    SocketAddrV4::new(Ipv4Addr::new(203, 0, 113, host), port)
                );
                assert!(route.allows(LOCAL.into()));
                assert!(!route.allows(lan(edge).into()));
            }
        }
        let opposite = routes(1, false)[4];
        assert_eq!(opposite.listen.to_string(), "127.0.0.1:19001");
        assert_eq!(opposite.target.to_string(), "203.0.113.12:19000");
        let ingress = routes(2, false)[4];
        assert_eq!(ingress.listen, opposite.target);
        assert_eq!(ingress.target.to_string(), "127.0.0.1:19000");
        assert!(ingress.allows(lan(1).into()));
        assert!(!ingress.allows(lan(2).into()));
        for (slot, port) in [(3, 19101), (4, 19102), (5, 19201), (6, 19202)] {
            let [owner]: [Route; 1] = routes(slot, false).try_into().unwrap();
            assert_eq!(owner.listen, SocketAddrV4::new(lan(slot), port));
            assert_eq!(owner.target, SocketAddrV4::new(LOCAL, port));
            assert!(owner.allows(lan(1).into()) && owner.allows(lan(2).into()));
            assert!(!owner.allows(lan(6).into()) && !owner.allows(LOCAL.into()));
        }
    }

    #[test]
    fn fleet_adds_only_the_candidate_route_between_the_edges_and_slot_seven() {
        let candidate = SocketAddrV4::new(Ipv4Addr::new(203, 0, 113, 17), 19103);
        let local = SocketAddrV4::new(LOCAL, 19103);
        for edge in 1..=2 {
            let mut expanded = routes(edge, true);
            assert_eq!(expanded.len(), 6);
            let route = expanded.remove(4);
            assert_eq!(route.listen, local);
            assert_eq!(route.target, candidate);
            assert!(route.allows(LOCAL.into()));
            assert!(!route.allows(lan(edge).into()));
            assert_eq!(expanded, routes(edge, false));
        }
        for owner in 3..=6 {
            assert_eq!(routes(owner, true), routes(owner, false));
        }
        let [owner]: [Route; 1] = routes(7, true).try_into().unwrap();
        assert_eq!(owner.listen, candidate);
        assert_eq!(owner.target, local);
        assert_eq!(owner.peers, [lan(1), lan(2)]);
        assert!(!owner.allows(lan(3).into()));
        assert!(!owner.allows(LOCAL.into()));
    }

    #[test]
    fn slot_seven_requires_an_exact_profile_and_one_cut_target() {
        let parse = |args: &[&str]| parse_slot(args.iter().copied().map(str::to_owned));
        for slot in 1..=6 {
            let text = slot.to_string();
            assert_eq!(parse(&[&text]).unwrap(), (slot, Trial::Action));
            assert_eq!(parse(&[&text, "--fleet"]).unwrap(), (slot, Trial::Fleet));
            assert_eq!(
                parse(&[&text, "--rolling"]).unwrap(),
                (slot, Trial::Replacement)
            );
        }
        assert_eq!(parse(&["7", "--fleet"]).unwrap(), (7, Trial::Fleet));
        assert_eq!(parse(&["7", "--bazel"]).unwrap(), (7, Trial::Bazel));
        assert_eq!(parse(&["7", "--rolling"]).unwrap(), (7, Trial::Replacement));
        assert_eq!(Trial::Fleet.outage(), None);
        for (mode, marker, port) in [
            (Trial::Action, "/host/ac0-cut", 19201),
            (Trial::Bazel, "/host/cas0-cut", 19101),
            (Trial::Replacement, "/host/cas0-cut", 19101),
        ] {
            assert_eq!(
                mode.outage(),
                Some((Path::new(marker), SocketAddrV4::new(LOCAL, port)))
            );
            for edge in 1..=2 {
                assert_eq!(
                    mode.paths(edge)
                        .iter()
                        .filter(|r| r.listen == SocketAddrV4::new(LOCAL, port))
                        .count(),
                    1
                );
            }
        }
        for args in [
            &[][..],
            &["0"],
            &["7"],
            &["01"],
            &["fresh"],
            &["1", "extra"],
            &["8", "--fleet"],
            &["8", "--bazel"],
            &["07", "--fleet"],
            &["--fleet", "7"],
            &["7", "--fleet=1"],
            &["7", "--fleet", "--fleet"],
            &["1", "--fleet", "--rolling"],
            &["1", "--rolling", "--fleet"],
            &["7", "--rolling", "--rolling"],
            &["8", "--rolling"],
        ] {
            assert_eq!(parse(args).unwrap_err().kind(), io::ErrorKind::InvalidInput);
        }
    }

    #[test]
    fn live_bazel_adds_only_two_edge_to_cas_routes() {
        assert_eq!(Trial::LiveBazel.paths(7), Trial::Bazel.paths(7));
        for (slot, port) in [(8, 19103), (9, 19104)] {
            assert_eq!(
                parse_slot([slot.to_string(), "--bazel-live".into()].into_iter()).unwrap(),
                (slot, Trial::LiveBazel)
            );
            let [owner]: [Route; 1] = Trial::LiveBazel.paths(slot).try_into().unwrap();
            assert_eq!(owner.target, SocketAddrV4::new(LOCAL, port));
            assert_eq!(owner.listen, SocketAddrV4::new(lan(slot), port));
            assert!(!owner.allows(lan(7).into()));
            for edge in 1..=2 {
                assert!(owner.allows(lan(edge).into()));
                let via = Trial::LiveBazel.paths(edge);
                let route = via.iter().find(|r| r.target == owner.listen).unwrap();
                assert_eq!(route.listen, owner.target);
                assert!(!route.allows(lan(7).into()));
            }
        }
        assert_eq!(Trial::LiveBazel.outage(), Trial::Bazel.outage());
    }

    #[test]
    fn bazel_client_routes_only_through_public_edges() {
        let mapped = bazel_routes(7, false);
        assert_eq!(mapped.len(), 2);
        for (edge, client) in [1, 2].into_iter().zip(mapped) {
            assert_eq!(*client.listen.ip(), LOCAL);
            assert_eq!(client.listen.port(), 18999 + u16::from(edge));
            let edge_routes = bazel_routes(edge, false);
            let (public, storage) = edge_routes.split_last().unwrap();
            assert_eq!(storage, &routes(edge, false)[..4]);
            assert_eq!(client.target, public.listen);
            assert!(public.allows(lan(7).into()));
            assert!(!public.allows(lan(3).into()));
            assert_eq!(public.target, SocketAddrV4::new(LOCAL, 19000));
        }
        for slot in 3..=6 {
            assert_eq!(bazel_routes(slot, false), routes(slot, false));
            assert!(!bazel_routes(slot, false)[0].allows(lan(7).into()));
        }
    }

    #[test]
    fn cold_reopen_has_no_retired_slot_or_route() {
        assert_eq!(Trial::Steady.outage(), None);
        for slot in 1..=7 {
            let parsed = parse_slot([slot.to_string(), "--steady".to_string()].into_iter());
            if slot == 3 {
                assert!(parsed.is_err());
                continue;
            }
            let (index, trial) = parsed.unwrap();
            assert_eq!((index, trial), (slot, Trial::Steady));
            let active = trial.paths(slot);
            assert!(
                active
                    .iter()
                    .all(|path| path.target.port() != 19101 && path.listen.port() != 19101)
            );
            let mut expected = Trial::Replacement.paths(slot);
            expected.retain(|path| path.listen.port() != 19101);
            assert_eq!(active, expected);
        }
    }

    fn eventually<T>(until: Instant, mut poll: impl FnMut() -> Option<T>) -> T {
        loop {
            if let Some(result) = poll() {
                return result;
            }
            assert!(Instant::now() < until, "relay fixture deadline");
            thread::sleep(POLL);
        }
    }

    #[test]
    fn closing_one_listener_reaps_its_stream_and_keeps_another_serving() {
        let backends = [0, 1].map(|_| {
            let socket = TcpListener::bind((LOCAL, 0)).unwrap();
            socket.set_nonblocking(true).unwrap();
            socket
        });
        let routes = backends
            .iter()
            .map(|backend| {
                let SocketAddr::V4(target) = backend.local_addr().unwrap() else {
                    unreachable!()
                };
                Route::local(0, target)
            })
            .collect();
        let mut relay = Relay::bind(routes).unwrap();
        let [cut, survivor] = [0, 1].map(|index| relay.listeners[index].route.listen);
        let until = Instant::now() + Duration::from_secs(5);
        let [mut client_cut, mut client_live] = [cut, survivor].map(|addr| {
            let socket = TcpStream::connect_timeout(&addr.into(), CONNECT).unwrap();
            socket.set_read_timeout(Some(DRAIN)).unwrap();
            socket.set_write_timeout(Some(DRAIN)).unwrap();
            socket
        });
        let [mut backend_cut, mut backend_live] = backends.map(|backend| {
            eventually(until, || {
                relay.accept(until).unwrap();
                match backend.accept() {
                    Ok((socket, _)) => {
                        socket.set_nonblocking(false).unwrap();
                        socket.set_read_timeout(Some(DRAIN)).unwrap();
                        socket.set_write_timeout(Some(DRAIN)).unwrap();
                        Some(socket)
                    }
                    Err(error) if pending(&error) => None,
                    Err(error) => panic!("{error}"),
                }
            })
        });
        let mut byte = [0];
        client_cut.write_all(b"A").unwrap();
        backend_cut.read_exact(&mut byte).unwrap();
        assert_eq!(&byte, b"A");
        relay.start_close(cut).unwrap();
        let drain = Instant::now() + DRAIN;
        assert!(
            !relay.closed(cut, drain).unwrap(),
            "unjoined worker counted as closed"
        );
        eventually(drain, || {
            relay.reap().unwrap();
            relay.closed(cut, drain).unwrap().then_some(())
        });
        assert_eq!(client_cut.read(&mut byte).unwrap(), 0);
        assert_eq!(backend_cut.read(&mut byte).unwrap(), 0);
        assert_eq!(relay.sessions.len(), 1);
        client_live.write_all(b"B").unwrap();
        client_live.shutdown(Shutdown::Write).unwrap();
        backend_live.read_exact(&mut byte).unwrap();
        assert_eq!(&byte, b"B");
        assert_eq!(backend_live.read(&mut byte).unwrap(), 0);
        backend_live.write_all(b"C").unwrap();
        backend_live.shutdown(Shutdown::Write).unwrap();
        client_live.read_exact(&mut byte).unwrap();
        assert_eq!(&byte, b"C");
        assert_eq!(client_live.read(&mut byte).unwrap(), 0);
        eventually(until, || {
            relay.reap().unwrap();
            relay.sessions.is_empty().then_some(())
        });
    }
}
