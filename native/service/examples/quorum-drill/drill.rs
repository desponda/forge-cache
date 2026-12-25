#[path = "endpoint.rs"]
mod endpoint;
#[path = "endpoint_check.rs"]
mod endpoint_check;
#[path = "../support/evidence_json.rs"]
mod evidence_json;
#[path = "health_check.rs"]
mod health_check;
#[path = "mid_check.rs"]
mod mid_check;
#[path = "probe.rs"]
mod probe;
#[path = "process.rs"]
mod process;
#[path = "relay.rs"]
mod relay;
#[cfg(test)]
#[path = "tests.rs"]
mod tests;

use self::probe::{COMPANION_FIRST, Probe};
use self::process::{Fleet, Result, invalid, owns_listener};
use std::{
    ffi::OsString,
    fs::{self, DirBuilder, File},
    io::{self, Read},
    net::{Ipv4Addr, TcpListener},
    os::unix::fs::{DirBuilderExt, MetadataExt, PermissionsExt},
    path::{Path, PathBuf},
    process::Command,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

const USAGE: &str = "quorum-drill ETCD ETCDCTL FORGE PROBE [--cold-recovery|--endpoint-failover|--endpoint-mid-read]";
const RUN: Duration = Duration::from_secs(180);
const COLD_RUN: Duration = Duration::from_secs(270);
const READY: Duration = Duration::from_secs(15);
const COMMAND: Duration = Duration::from_secs(30);
const HEALTH: Duration = Duration::from_secs(20);
const ROUTER_A: usize = 6;
const ROUTER_B: usize = 7;
const SEED_BATCH: u8 = 12;
const ACKNOWLEDGED: u8 = 2 * SEED_BATCH;
const MINORITY_FIRST: u32 = ACKNOWLEDGED as u32;
const MINORITY_COUNT: u8 = 4;
const OUTAGE_COUNT: u8 = 2;

struct Tools {
    etcd: PathBuf,
    etcdctl: PathBuf,
    forge: PathBuf,
    probe: PathBuf,
}

#[derive(Debug, PartialEq, Eq, Clone, Copy)]
enum Mode {
    Basic,
    Cold,
    Endpoint,
    MidRead,
}

fn invocation(args: impl IntoIterator<Item = OsString>) -> Result<([PathBuf; 4], Mode)> {
    let mut args = args.into_iter();
    let mut paths: [PathBuf; 4] = Default::default();
    for path in &mut paths {
        *path = args
            .next()
            .map(PathBuf::from)
            .ok_or_else(|| invalid(USAGE))?;
        if path.as_os_str().is_empty() {
            return Err(invalid(USAGE));
        }
    }
    let mode = match (args.next(), args.next()) {
        (None, None) => Mode::Basic,
        (Some(flag), None) if flag == "--cold-recovery" => Mode::Cold,
        (Some(flag), None) if flag == "--endpoint-failover" => Mode::Endpoint,
        (Some(flag), None) if flag == "--endpoint-mid-read" => Mode::MidRead,
        _ => return Err(invalid(USAGE)),
    };
    Ok((paths, mode))
}

impl Tools {
    fn resolve([etcd, etcdctl, forge, probe]: [PathBuf; 4]) -> Result<Self> {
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
        if let Err(error) = fs::remove_dir_all(&self.0)
            && error.kind() != io::ErrorKind::NotFound
        {
            eprintln!("quorum-drill: cleanup {}: {error}", self.0.display());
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
    TcpListener::bind((Ipv4Addr::LOCALHOST, port)).map_err(|error| {
        io::Error::new(
            error.kind(),
            format!("reserve loopback port {port}: {error}"),
        )
    })
}
fn reserve_member(member: Member) -> Result<[TcpListener; 2]> {
    Ok([bind(member.client)?, bind(member.peer)?])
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

fn owner_args(data: &Path, port: u16) -> [OsString; 2] {
    [data.as_os_str().to_owned(), port.to_string().into()]
}

fn router_args(config: &Path, port: u16) -> [OsString; 3] {
    [
        "quorum-router".into(),
        config.as_os_str().to_owned(),
        port.to_string().into(),
    ]
}

struct Drill<'a> {
    fleet: Fleet,
    root: &'a Root,
    tools: Tools,
    members: [Member; 3],
    etcd_dirs: [PathBuf; 3],
    owner_dirs: [PathBuf; 3],
    config: PathBuf,
}

fn config_bytes(path: &Path) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    File::open(path)?.take(4097).read_to_end(&mut bytes)?;
    if bytes.is_empty() || bytes.len() > 4096 {
        return Err(invalid(
            "expected a populated quorum configuration of at most 4096 bytes",
        ));
    }
    Ok(bytes)
}

fn owner_files(directory: &Path) -> Result<[(u64, u64); 3]> {
    let directory_meta = directory.symlink_metadata()?;
    let index = directory.join("index.v1.redb").symlink_metadata()?;
    let payload = directory.join("payload.v1.seg").symlink_metadata()?;
    if !directory_meta.is_dir() || !index.is_file() || !payload.is_file() {
        return Err(invalid(format!(
            "expected native store files in {}",
            directory.display()
        )));
    }
    Ok([directory_meta, index, payload].map(|metadata| (metadata.dev(), metadata.ino())))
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
        self.start_member(index, reserve_member(self.members[index])?)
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

    fn forge_listener(
        &mut self,
        slot: usize,
        name: &str,
        args: &[OsString],
        reservation: Option<TcpListener>,
    ) -> Result<u16> {
        let mut command = self.root.command(&self.tools.forge);
        command
            .args(args)
            .env("FORGE_MAX_BYTES", (16 << 20).to_string())
            .env("FORGE_MAX_OBJECTS", "1024")
            .env("FORGE_MAX_PARTS", "4096");
        let fixed_port = reservation
            .as_ref()
            .map(TcpListener::local_addr)
            .transpose()?
            .map(|address| address.port());
        if fixed_port.is_some() && slot < ROUTER_A {
            command.env("FORGE_REQUIRE_EXISTING_STORE", "1");
        }
        drop(reservation);
        self.fleet.start(slot, name, command, true)?;
        let port = self.fleet.readiness(slot, READY)?;
        if let Some(expected) = fixed_port
            && port != expected
        {
            return Err(invalid(format!(
                "{name} reopened on {port}, expected {expected}"
            )));
        }
        if !owns_listener(self.fleet.pid(slot)?, port)? {
            return Err(invalid(format!(
                "{name} does not own announced port {port}"
            )));
        }
        Ok(port)
    }

    fn router(&mut self, slot: usize, name: &str) -> Result<u16> {
        self.forge_listener(slot, name, &router_args(&self.config, 0), None)
    }

    fn probe(&mut self, mode: Probe, slot: usize, port: u16, first: u32, count: u8) -> Result<()> {
        self.fleet.check()?;
        if !owns_listener(self.fleet.pid(slot)?, port)? {
            return Err(invalid(
                "probe destination is not the expected router child",
            ));
        }
        let args = mode.args(port, first, count);
        let mut command = self.root.command(&self.tools.probe);
        command.args(&args);
        let label = format!("probe {}", args.join(" "));
        let receipt = self
            .fleet
            .command(&label, command, COMMAND)?
            .success_stdout()?;
        let receipt = mode
            .receipt(&receipt, port, first, count)
            .map_err(|error| invalid(format!("{label}: {error}")))?;
        println!("quorum-probe-receipt {receipt}");
        println!(
            "probe {} first={first} count={count} router={}",
            args[0],
            if slot == ROUTER_A { "a" } else { "b" }
        );
        Ok(())
    }

    fn exercise(&mut self, reservation: [[TcpListener; 2]; 3], mode: Mode) -> Result<()> {
        for (index, pair) in reservation.into_iter().enumerate() {
            self.start_member(index, pair)?;
        }
        self.health(&[0, 1, 2])?;
        let mut owners = [0; 3];
        for (index, port) in owners.iter_mut().enumerate() {
            let name = format!("owner-{}", index + 1);
            let args = owner_args(&self.owner_dirs[index], 0);
            *port = self.forge_listener(3 + index, &name, &args, None)?;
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
        let original_config = (mode != Mode::Basic)
            .then(|| config_bytes(&self.config))
            .transpose()?;

        let a = self.router(ROUTER_A, "router-a")?;
        let b = self.router(ROUTER_B, "router-b")?;
        let a = if matches!(mode, Mode::MidRead | Mode::Endpoint) {
            self.check_owners(owners, None)?;
            self.probe(Probe::Seed, ROUTER_A, a, 0, 1)?;
            let mid_read = mode == Mode::MidRead;
            self.switch_endpoint(a, b, mid_read)?;
            let replacement = self.router(ROUTER_A, "router-a-returned")?;
            // Only the between-request case also publishes ID 1 through B.
            let written = if mid_read { 1 } else { 2 };
            self.probe(Probe::Verify, ROUTER_A, replacement, 0, written)?;
            self.probe(
                Probe::Seed,
                ROUTER_A,
                replacement,
                written.into(),
                SEED_BATCH - written,
            )?;
            replacement
        } else {
            self.probe(Probe::Seed, ROUTER_A, a, 0, SEED_BATCH)?;
            a
        };
        self.probe(Probe::Verify, ROUTER_B, b, 0, SEED_BATCH)?;

        self.fleet.stop(0)?;
        println!("fault etcd=m1 stopped");
        self.health(&[1, 2])?;
        self.probe(Probe::Seed, ROUTER_A, a, SEED_BATCH.into(), SEED_BATCH)?;
        self.probe(Probe::Verify, ROUTER_B, b, 0, ACKNOWLEDGED)?;

        self.fleet.stop(ROUTER_A)?;
        let a = self.router(ROUTER_A, "router-a-restarted")?;
        self.probe(Probe::Verify, ROUTER_A, a, 0, ACKNOWLEDGED)?;
        self.fleet.stop(1)?;
        println!("fault etcd=m1,m2 stopped");
        self.probe(
            Probe::Unavailable,
            ROUTER_A,
            a,
            MINORITY_FIRST,
            MINORITY_COUNT,
        )?;

        self.restart_member(0)?;
        self.restart_member(1)?;
        self.health(&[0, 1, 2])?;
        self.probe(Probe::Missing, ROUTER_B, b, MINORITY_FIRST, MINORITY_COUNT)?;
        self.probe(Probe::Verify, ROUTER_B, b, 0, ACKNOWLEDGED)?;
        self.fleet.stop(3)?;
        println!("fault owner=1 stopped");
        if matches!(mode, Mode::MidRead | Mode::Endpoint) {
            self.check_owners(owners, Some(0))?;
        }
        self.probe(Probe::ReadOnly, ROUTER_A, a, 0, ACKNOWLEDGED)?;
        if let Some(config) = original_config {
            self.fleet.stop(4)?;
            self.fleet.stop(5)?;
            println!("fault all payload owners stopped");
            self.health(&[0, 1, 2])?;
            self.probe(Probe::OwnerOutage, ROUTER_A, a, 0, OUTAGE_COUNT)?;
            self.cold_recovery(owners, [a, b], &config)?;
        }
        self.fleet.check()
    }

    fn cold_recovery(&mut self, owners: [u16; 3], routers: [u16; 2], config: &[u8]) -> Result<()> {
        let stores = self
            .owner_dirs
            .iter()
            .map(|path| owner_files(path))
            .collect::<Result<Vec<_>>>()?;
        // The total outage phase already killed and reaped all owners.
        for slot in [ROUTER_A, ROUTER_B, 0, 1, 2] {
            self.fleet.stop(slot)?;
        }
        self.fleet.require_empty()?;
        println!("fault cold-cluster all children stopped");
        if config_bytes(&self.config)? != config {
            return Err(invalid("quorum configuration changed before cold reopen"));
        }

        // Hold every original port until its replacement is ready to spawn.
        let [m1, m2, m3] = self.members.map(reserve_member);
        let etcd_ports = [m1?, m2?, m3?];
        let [owner_1, owner_2, owner_3] = owners.map(bind);
        let owner_ports = [owner_1?, owner_2?, owner_3?];
        let [router_a, router_b] = routers.map(bind);
        let (router_a, router_b) = (router_a?, router_b?);
        for (index, reserve) in etcd_ports.into_iter().enumerate() {
            self.start_member(index, reserve)?;
        }
        self.health(&[0, 1, 2])?;
        for (index, reserve) in owner_ports.into_iter().enumerate() {
            let data = &self.owner_dirs[index];
            let args = owner_args(data, owners[index]);
            self.forge_listener(
                3 + index,
                &format!("owner-{}-cold", index + 1),
                &args,
                Some(reserve),
            )?;
            if owner_files(&self.owner_dirs[index])? != stores[index] {
                return Err(invalid(format!(
                    "owner {} store files changed identity",
                    index + 1
                )));
            }
        }
        for (slot, name, port, reserve) in [
            (ROUTER_A, "router-a-cold", routers[0], router_a),
            (ROUTER_B, "router-b-cold", routers[1], router_b),
        ] {
            let args = router_args(&self.config, port);
            self.forge_listener(slot, name, &args, Some(reserve))?;
        }
        for (slot, port) in [(ROUTER_A, routers[0]), (ROUTER_B, routers[1])] {
            self.probe(Probe::Missing, slot, port, COMPANION_FIRST, ACKNOWLEDGED)?;
            self.probe(Probe::Verify, slot, port, 0, ACKNOWLEDGED)?;
        }
        if config_bytes(&self.config)? != config {
            return Err(invalid("quorum configuration changed during cold recovery"));
        }
        Ok(())
    }
}

pub fn run(args: impl IntoIterator<Item = OsString>) -> Result<()> {
    let (paths, mode) = invocation(args)?;
    let tools = Tools::resolve(paths)?;
    let root = Root::new()?;
    let (members, reservation) = bootstrap_members()?;
    let mut drill = Drill {
        fleet: Fleet::new(if mode != Mode::Basic { COLD_RUN } else { RUN }),
        root: &root,
        tools,
        members,
        etcd_dirs: [
            root.store("etcd-1")?,
            root.store("etcd-2")?,
            root.store("etcd-3")?,
        ],
        owner_dirs: [
            root.store("owner-1")?,
            root.store("owner-2")?,
            root.store("owner-3")?,
        ],
        config: root.0.join("quorum.conf"),
    };
    drill.exercise(reservation, mode)?;
    drop(drill);
    fs::remove_dir_all(&root.0)?;
    let cold_result = match mode {
        Mode::Basic => "",
        Mode::Cold => " cold_verified_per_router=24",
        Mode::Endpoint => " cold_verified_per_router=24 endpoint_failover=verified",
        Mode::MidRead => " cold_verified_per_router=24 endpoint_mid_read=verified",
    };
    println!(
        "PASS quorum-drill acknowledged=24 minority_rejected=4 read_only_verified=24{cold_result}"
    );
    Ok(())
}
