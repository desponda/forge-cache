#[path = "process.rs"]
mod process;
#[cfg(test)]
#[path = "tests.rs"]
mod tests;

use self::process::{Fleet, Result, invalid, owns_listener};
use std::{
    ffi::OsString,
    fs::{self, DirBuilder},
    io,
    net::{Ipv4Addr, TcpListener},
    os::unix::fs::{DirBuilderExt, PermissionsExt},
    path::{Path, PathBuf},
    process::Command,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

const USAGE: &str = "quorum-drill ETCD ETCDCTL FORGE PROBE";
const RUN: Duration = Duration::from_secs(180);
const READY: Duration = Duration::from_secs(15);
const COMMAND: Duration = Duration::from_secs(30);
const HEALTH: Duration = Duration::from_secs(20);
const ROUTER_A: usize = 6;
const ROUTER_B: usize = 7;

struct Tools {
    etcd: PathBuf,
    etcdctl: PathBuf,
    forge: PathBuf,
    probe: PathBuf,
}

fn paths(args: impl IntoIterator<Item = OsString>) -> Result<[PathBuf; 4]> {
    let mut args = args.into_iter();
    let mut paths = [const { PathBuf::new() }; 4];
    for path in &mut paths {
        *path = args
            .next()
            .map(PathBuf::from)
            .ok_or_else(|| invalid(USAGE))?;
        if path.as_os_str().is_empty() {
            return Err(invalid(USAGE));
        }
    }
    if args.next().is_some() {
        return Err(invalid(USAGE));
    }
    Ok(paths)
}

impl Tools {
    fn resolve(args: impl IntoIterator<Item = OsString>) -> Result<Self> {
        fn executable(path: PathBuf) -> Result<PathBuf> {
            let canonical = path.canonicalize()?;
            let metadata = canonical.metadata()?;
            if !metadata.is_file() || metadata.permissions().mode() & 0o111 == 0 {
                return Err(invalid(format!(
                    "expected an executable file: {}",
                    path.display()
                )));
            }
            Ok(canonical)
        }
        let [etcd, etcdctl, forge, probe] = paths(args)?;
        Ok(Self {
            etcd: executable(etcd)?,
            etcdctl: executable(etcdctl)?,
            forge: executable(forge)?,
            probe: executable(probe)?,
        })
    }
}

struct Root(PathBuf);

impl Root {
    fn new() -> Result<Self> {
        let stamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(io::Error::other)?;
        let path = std::env::temp_dir().canonicalize()?.join(format!(
            "forge-quorum-drill-{}-{}",
            std::process::id(),
            stamp.as_nanos()
        ));
        DirBuilder::new().mode(0o700).create(&path)?;
        Ok(Self(path))
    }

    fn store(&self, name: &str) -> Result<PathBuf> {
        let path = self.0.join(name);
        DirBuilder::new().mode(0o700).create(&path)?;
        Ok(path)
    }

    fn command(&self, executable: &Path) -> Command {
        let mut command = Command::new(executable);
        command
            .env_clear()
            .env("TMPDIR", &self.0)
            .current_dir(&self.0);
        command
    }
}

impl Drop for Root {
    fn drop(&mut self) {
        if let Err(error) = fs::remove_dir_all(&self.0) {
            if error.kind() != io::ErrorKind::NotFound {
                eprintln!("quorum-drill: cleanup {}: {error}", self.0.display());
            }
        }
    }
}

#[derive(Clone, Copy)]
struct Member {
    name: &'static str,
    client: u16,
    peer: u16,
}

fn endpoint(port: u16) -> String {
    format!("http://127.0.0.1:{port}")
}
fn bind(port: u16) -> Result<TcpListener> {
    TcpListener::bind((Ipv4Addr::LOCALHOST, port))
}
fn ports(ports: [u16; 3]) -> String {
    ports.map(|port| port.to_string()).join(",")
}

fn bootstrap_members() -> Result<([Member; 3], [[TcpListener; 2]; 3])> {
    let mut reserve = Vec::with_capacity(3);
    let mut members = Vec::with_capacity(3);
    for name in ["m1", "m2", "m3"] {
        let client = bind(0)?;
        let peer = bind(0)?;
        members.push(Member {
            name,
            client: client.local_addr()?.port(),
            peer: peer.local_addr()?.port(),
        });
        reserve.push([client, peer]);
    }
    Ok((
        members
            .try_into()
            .map_err(|_| invalid("expected three etcd members"))?,
        reserve
            .try_into()
            .map_err(|_| invalid("expected three port reservations"))?,
    ))
}

fn etcd_args(member: Member, all: [Member; 3], data: &Path, token: &str) -> Vec<OsString> {
    let topology = all
        .map(|m| format!("{}={}", m.name, endpoint(m.peer)))
        .join(",");
    let peer = endpoint(member.peer);
    let client = endpoint(member.client);
    [
        "--name",
        member.name,
        "--listen-peer-urls",
        &peer,
        "--initial-advertise-peer-urls",
        &peer,
        "--listen-client-urls",
        &client,
        "--advertise-client-urls",
        &client,
        "--initial-cluster",
        &topology,
        "--initial-cluster-state",
        "new",
        "--initial-cluster-token",
        token,
        "--log-level",
        "warn",
        "--quota-backend-bytes",
        "16777216",
        "--max-wals",
        "2",
        "--max-snapshots",
        "2",
        "--data-dir",
    ]
    .into_iter()
    .map(OsString::from)
    .chain([data.as_os_str().to_owned()])
    .collect()
}

fn health_args(client: u16) -> [String; 5] {
    [
        format!("--endpoints={}", endpoint(client)),
        "--dial-timeout=1s".into(),
        "--command-timeout=2s".into(),
        "endpoint".into(),
        "health".into(),
    ]
}

fn init_args(config: &Path, clients: [u16; 3], owners: [u16; 3]) -> [OsString; 4] {
    [
        "quorum-init".into(),
        config.as_os_str().to_owned(),
        ports(clients).into(),
        ports(owners).into(),
    ]
}

fn owner_args(data: &Path) -> [OsString; 2] {
    [data.as_os_str().to_owned(), "0".into()]
}

fn router_args(config: &Path) -> [OsString; 3] {
    [
        "quorum-router".into(),
        config.as_os_str().to_owned(),
        "0".into(),
    ]
}

#[derive(Clone, Copy)]
enum Probe {
    Seed,
    Verify,
    Unavailable,
    ReadOnly,
}

impl Probe {
    fn args(self, port: u16, first: u8, count: u8) -> [String; 4] {
        let mode = match self {
            Self::Seed => "seed",
            Self::Verify => "verify",
            Self::Unavailable => "unavailable",
            Self::ReadOnly => "read-only",
        };
        [
            mode.into(),
            port.to_string(),
            first.to_string(),
            count.to_string(),
        ]
    }
}

struct Drill<'a> {
    fleet: Fleet,
    root: &'a Root,
    tools: Tools,
    members: [Member; 3],
    etcd_dirs: [PathBuf; 3],
    config: PathBuf,
}

impl Drill<'_> {
    fn start_member(&mut self, index: usize, reserve: [TcpListener; 2]) -> Result<()> {
        let member = self.members[index];
        let mut command = self.root.command(&self.tools.etcd);
        let token = self
            .root
            .0
            .file_name()
            .and_then(|name| name.to_str())
            .ok_or_else(|| invalid("missing drill token"))?;
        command.args(etcd_args(
            member,
            self.members,
            &self.etcd_dirs[index],
            token,
        ));
        drop(reserve);
        self.fleet.start(index, member.name, command, false)
    }

    fn restart_member(&mut self, index: usize) -> Result<()> {
        let member = self.members[index];
        self.start_member(index, [bind(member.client)?, bind(member.peer)?])
    }

    fn health(&mut self, indexes: &[usize]) -> Result<()> {
        let until = Instant::now() + HEALTH;
        for &index in indexes {
            let member = self.members[index];
            let mut last = invalid("etcd listeners have not bound yet");
            loop {
                self.fleet.check()?;
                if Instant::now() >= until {
                    return Err(io::Error::other(format!(
                        "health deadline for {}: {last}",
                        member.name
                    )));
                }
                let pid = self.fleet.pid(index)?;
                if owns_listener(pid, member.client)? && owns_listener(pid, member.peer)? {
                    let mut command = self.root.command(&self.tools.etcdctl);
                    command.args(health_args(member.client));
                    let mut report = self.fleet.command(
                        "etcdctl endpoint health",
                        command,
                        Duration::from_secs(3),
                    )?;
                    if report.success() {
                        break;
                    }
                    last = report.failure();
                }
                self.fleet.pause()?;
            }
        }
        Ok(())
    }

    fn forge_listener(&mut self, slot: usize, name: &str, args: &[OsString]) -> Result<u16> {
        let mut command = self.root.command(&self.tools.forge);
        command
            .args(args)
            .env("FORGE_MAX_BYTES", (16 << 20).to_string())
            .env("FORGE_MAX_OBJECTS", "1024")
            .env("FORGE_MAX_PARTS", "4096");
        self.fleet.start(slot, name, command, true)?;
        let port = self.fleet.readiness(slot, READY)?;
        if !owns_listener(self.fleet.pid(slot)?, port)? {
            return Err(invalid(format!(
                "{name} does not own announced port {port}"
            )));
        }
        Ok(port)
    }

    fn router(&mut self, slot: usize, name: &str) -> Result<u16> {
        self.forge_listener(slot, name, &router_args(&self.config))
    }

    fn probe(&mut self, mode: Probe, slot: usize, port: u16, first: u8, count: u8) -> Result<()> {
        self.fleet.check()?;
        if !owns_listener(self.fleet.pid(slot)?, port)? {
            return Err(invalid(
                "probe destination is not the expected router child",
            ));
        }
        let args = mode.args(port, first, count);
        let mut command = self.root.command(&self.tools.probe);
        command.args(&args);
        self.fleet
            .command(&format!("probe {}", args.join(" ")), command, COMMAND)?
            .require_success()?;
        println!(
            "probe {} first={first} count={count} router={}",
            args[0],
            if slot == ROUTER_A { "a" } else { "b" }
        );
        Ok(())
    }

    fn exercise(&mut self, reservation: [[TcpListener; 2]; 3]) -> Result<()> {
        for (index, pair) in reservation.into_iter().enumerate() {
            self.start_member(index, pair)?;
        }
        self.health(&[0, 1, 2])?;
        let mut owners = [0; 3];
        for (index, port) in owners.iter_mut().enumerate() {
            let name = format!("owner-{}", index + 1);
            let data = self.root.store(&name)?;
            *port = self.forge_listener(3 + index, &name, &owner_args(&data))?;
        }
        let mut init = self.root.command(&self.tools.forge);
        init.args(init_args(
            &self.config,
            self.members.map(|member| member.client),
            owners,
        ));
        self.fleet
            .command("forge quorum-init", init, COMMAND)?
            .require_success()?;

        let a = self.router(ROUTER_A, "router-a")?;
        let b = self.router(ROUTER_B, "router-b")?;
        self.probe(Probe::Seed, ROUTER_A, a, 0, 12)?;
        self.probe(Probe::Verify, ROUTER_B, b, 0, 12)?;

        self.fleet.stop(0)?;
        println!("fault etcd=m1 stopped");
        self.health(&[1, 2])?;
        self.probe(Probe::Seed, ROUTER_A, a, 12, 12)?;
        self.probe(Probe::Verify, ROUTER_B, b, 0, 24)?;

        self.fleet.stop(ROUTER_A)?;
        let a = self.router(ROUTER_A, "router-a-restarted")?;
        self.probe(Probe::Verify, ROUTER_A, a, 0, 24)?;
        self.fleet.stop(1)?;
        println!("fault etcd=m1,m2 stopped");
        self.probe(Probe::Unavailable, ROUTER_A, a, 24, 4)?;

        self.restart_member(0)?;
        self.restart_member(1)?;
        self.health(&[0, 1, 2])?;
        self.probe(Probe::Verify, ROUTER_B, b, 0, 24)?;
        self.fleet.stop(3)?;
        println!("fault owner=1 stopped");
        self.probe(Probe::ReadOnly, ROUTER_A, a, 0, 24)?;
        self.fleet.check()
    }
}

pub fn run(args: impl IntoIterator<Item = OsString>) -> Result<()> {
    let tools = Tools::resolve(args)?;
    let root = Root::new()?;
    let (members, reservation) = bootstrap_members()?;
    let mut drill = Drill {
        fleet: Fleet::new(RUN),
        root: &root,
        tools,
        members,
        etcd_dirs: [
            root.store("etcd-1")?,
            root.store("etcd-2")?,
            root.store("etcd-3")?,
        ],
        config: root.0.join("quorum.conf"),
    };
    drill.exercise(reservation)?;
    drop(drill);
    fs::remove_dir_all(&root.0)?;
    println!("PASS quorum-drill acknowledged=24 minority_rejected=4 read_only_verified=24");
    Ok(())
}
