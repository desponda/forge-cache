use crate::{evidence::Result, process::with_log};
use serde_json::{Value, json};
use std::{
    ffi::OsString,
    fs::{self, DirBuilder, Metadata},
    io::{self, Write},
    net::{Ipv4Addr, TcpListener},
    os::unix::{
        fs::{DirBuilderExt, MetadataExt, PermissionsExt},
        process::ExitStatusExt,
    },
    path::{Path, PathBuf},
    process::{Command, ExitStatus},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

#[path = "../quorum-load/corpus.rs"]
mod corpus;

#[path = "fleet.rs"]
mod fleet;
use fleet::{Fleet, parse};

#[path = "receipts.rs"]
mod receipts;

const USAGE: &str = "quorum-pressure [--striped] ETCD ETCDCTL FORGE LOAD NEW_ROOT healthy|owner-down receipts|singletons 1|4|16 [FIRST COUNT]\nDefaults: FIRST=100000 COUNT=1024. Reserve loopback 19000–19001, 19101–19106, 19201–19203 and 19301–19303 in a disposable Linux guest.";
const OWNERS: [[u16; 3]; 2] = [[19101, 19102, 19103], [19104, 19105, 19106]];
const ROUTERS: [u16; 2] = [19000, 19001];
const CLIENTS: [u16; 3] = [19201, 19202, 19203];
const PEERS: [u16; 3] = [19301, 19302, 19303];
const DOWN: u16 = OWNERS[0][0];
const TOTAL: Duration = Duration::from_secs(300);
const ADMIN: Duration = Duration::from_secs(8);
const ACKS: u8 = 2;

#[derive(Debug)]
pub(super) struct Run {
    root: PathBuf,
    tools: Tools,
    outage: bool,
    striped: bool,
    mode: String,
    clients: usize,
    first: u64,
    count: usize,
    affected_ids: Vec<u64>,
}

#[derive(Debug)]
#[cfg_attr(test, derive(Default))]
struct Tools {
    etcd: PathBuf,
    etcdctl: PathBuf,
    forge: PathBuf,
    load: PathBuf,
}

fn number<T: std::str::FromStr + ToString>(raw: &OsString) -> Result<T> {
    raw.to_str()
        .and_then(|s| s.parse::<T>().ok().filter(|n| n.to_string() == s))
        .ok_or_else(|| USAGE.into())
}

fn args(args: &[OsString]) -> Result<Run> {
    let (striped, args) = match args.split_first() {
        Some((flag, rest)) if flag == "--striped" => (true, rest),
        _ => (false, args),
    };
    let [
        etcd,
        etcdctl,
        forge,
        load,
        root,
        arm,
        mode,
        clients,
        extra @ ..,
    ] = args
    else {
        return Err(USAGE.into());
    };
    let (first, count) = match extra {
        [] => (100000u64, 1024usize),
        [first, count] => (number(first)?, number(count)?),
        _ => return Err(USAGE.into()),
    };
    let clients = number(clients)?;
    let outage = match arm.to_str() {
        Some("healthy") => false,
        Some("owner-down") => true,
        _ => return Err(USAGE.into()),
    };
    let mode = mode
        .to_str()
        .filter(|mode| matches!(*mode, "receipts" | "singletons"))
        .ok_or(USAGE)?;
    if !matches!(clients, 1 | 4 | 16)
        || !(clients..=corpus::MAX_ITEMS).contains(&count)
        || first.checked_add(count as u64 - 1).is_none()
        || [etcd, etcdctl, forge, load, root]
            .iter()
            .any(|p| p.is_empty())
    {
        return Err(USAGE.into());
    }
    let affected_ids = if outage {
        let affected: Vec<_> = corpus::affected_ids(first, count).collect();
        if affected.is_empty() {
            return Err("outage corpus has no keys assigned to group 0".into());
        }
        affected
    } else {
        Vec::new()
    };
    Ok(Run {
        root: root.into(),
        tools: Tools {
            etcd: etcd.into(),
            etcdctl: etcdctl.into(),
            forge: forge.into(),
            load: load.into(),
        },
        outage,
        striped,
        mode: mode.to_owned(),
        clients,
        first,
        count,
        affected_ids,
    })
}

fn setup(mut run: Run) -> Result<Run> {
    for tool in [
        &mut run.tools.etcd,
        &mut run.tools.etcdctl,
        &mut run.tools.forge,
        &mut run.tools.load,
    ] {
        *tool = tool
            .canonicalize()
            .map_err(|error| format!("{}: {error}", tool.display()))?;
        let meta = tool.metadata().map_err(|error| error.to_string())?;
        if !meta.is_file() || meta.permissions().mode() & 0o111 == 0 {
            return Err(format!("expected an executable: {}", tool.display()));
        }
    }
    let leaf = run
        .root
        .file_name()
        .ok_or("NEW_ROOT needs a directory name")?;
    let parent = run
        .root
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    run.root = parent
        .canonicalize()
        .map_err(|error| error.to_string())?
        .join(leaf);
    if run.root.to_str().is_none() || run.tools.forge.to_str().is_none() {
        return Err("NEW_ROOT and FORGE paths must be valid UTF-8".into());
    }
    private_dir(&run.root)?;
    eprintln!("quorum-pressure evidence: {}", run.root.display());
    Ok(run)
}

fn private_dir(path: &Path) -> Result<()> {
    DirBuilder::new()
        .mode(0o700)
        .create(path)
        .map_err(|error| format!("create {}: {error}", path.display()))
}

fn csv(ports: [u16; 3]) -> String {
    ports.map(|p| p.to_string()).join(",")
}

fn endpoint(port: u16) -> String {
    format!("http://127.0.0.1:{port}")
}

fn reserve(port: u16) -> Result<TcpListener> {
    TcpListener::bind((Ipv4Addr::LOCALHOST, port))
        .map_err(|error| format!("reserve loopback port {port}: {error}"))
}

fn owner_identity(dir: &Path) -> Result<[(u64, u64); 3]> {
    let metadata = |path: &Path, kind: fn(&Metadata) -> bool| {
        let meta =
            fs::symlink_metadata(path).map_err(|error| format!("{}: {error}", path.display()))?;
        kind(&meta)
            .then_some((meta.dev(), meta.ino()))
            .ok_or_else(|| format!("unexpected owner file type: {}", path.display()))
    };
    Ok([
        metadata(dir, Metadata::is_dir)?,
        metadata(&dir.join("index.v1.redb"), Metadata::is_file)?,
        metadata(&dir.join("payload.v1.seg"), Metadata::is_file)?,
    ])
}

struct Lab {
    run: Run,
    fleet: Fleet,
    raw: Option<String>,
    load_status: Option<ExitStatus>,
    load_seconds: Option<f64>,
    debt: Option<u64>,
    convergence_seconds: Option<f64>,
    restored_owner: Option<Value>,
    final_status: Option<Value>,
    final_inventory_revision: Option<i64>,
}

impl Lab {
    fn command(&self, executable: &Path) -> Command {
        let mut command = Command::new(executable);
        command
            .env_clear()
            .env("LC_ALL", "C")
            .env("TMPDIR", &self.run.root)
            .env("TOKIO_WORKER_THREADS", "2")
            .current_dir(&self.run.root);
        command
    }

    fn catalog_command(&self, verb: &str) -> Command {
        let mut command = self.command(&self.run.tools.forge);
        command
            .env("FORGE_MIRROR_ACKS", ACKS.to_string())
            .arg(verb)
            .arg(self.run.root.join("bootstrap"));
        command
    }

    fn owner(&mut self, port: u16, hold: TcpListener, reopen: bool) -> Result<()> {
        let dir = self.run.root.join(format!("owner-{port}"));
        let mut command = self.command(&self.run.tools.forge);
        command
            .arg(&dir)
            .arg(port.to_string())
            // The pinned capacity probe captures the original volume identity
            // before an outage. Use identical owner settings in every arm.
            .env("FORGE_PREFILL_SOURCE", "1")
            .env("FORGE_MAX_BYTES", "33554432")
            .env("FORGE_MAX_OBJECTS", "4096")
            .env("FORGE_MAX_PARTS", "8192");
        if reopen {
            command.env("FORGE_REQUIRE_EXISTING_STORE", "1");
        } else {
            private_dir(&dir)?;
        }
        let suffix = if reopen { "-strict" } else { "" };
        self.fleet.start(
            port,
            vec![hold],
            &format!("owner-{port}{suffix}"),
            command,
            true,
        )
    }

    fn start_lab(&mut self) -> Result<()> {
        let mut reserved = std::collections::BTreeMap::new();
        for port in CLIENTS
            .into_iter()
            .chain(PEERS)
            .chain(OWNERS.into_iter().flatten())
            .chain(ROUTERS)
        {
            reserved.insert(port, reserve(port)?);
        }
        let url = CLIENTS.map(endpoint).join(",");
        let roster = PEERS
            .into_iter()
            .enumerate()
            .map(|(i, port)| format!("voter{}={}", i + 1, endpoint(port)))
            .collect::<Vec<_>>()
            .join(",");
        let token = self
            .run
            .root
            .file_name()
            .and_then(|name| name.to_str())
            .ok_or("invalid run name")?;
        let token = format!("forge-pressure-{}-{token}", std::process::id());
        for (i, (port, peer)) in CLIENTS.into_iter().zip(PEERS).enumerate() {
            let name = format!("voter{}", i + 1);
            let peer_url = endpoint(peer);
            let client_url = endpoint(port);
            let mut command = self.command(&self.run.tools.etcd);
            command
                .args([
                    "--name",
                    &name,
                    "--listen-peer-urls",
                    &peer_url,
                    "--initial-advertise-peer-urls",
                    &peer_url,
                    "--listen-client-urls",
                    &client_url,
                    "--advertise-client-urls",
                    &client_url,
                    "--initial-cluster",
                    &roster,
                    "--initial-cluster-state",
                    "new",
                    "--initial-cluster-token",
                    &token,
                    "--log-level",
                    "warn",
                    "--quota-backend-bytes",
                    "16777216",
                    "--max-wals",
                    "2",
                    "--max-snapshots",
                    "2",
                    "--data-dir",
                ])
                .arg(self.run.root.join(&name));
            self.fleet.start(
                port,
                vec![
                    reserved.remove(&port).unwrap(),
                    reserved.remove(&peer).unwrap(),
                ],
                &name,
                command,
                false,
            )?;
        }
        for attempt in 1..=8 {
            let mut command = self.command(&self.run.tools.etcdctl);
            command.args([
                &format!("--endpoints={url}"),
                "--dial-timeout=1s",
                "--command-timeout=2s",
                "endpoint",
                "health",
            ]);
            let name = format!("voter-health-{attempt}");
            let status = self.fleet.job(&name, command, Duration::from_secs(3))?;
            if status.success() {
                break;
            }
            if attempt == 8 || status.code() != Some(1) {
                return Err(with_log(
                    format!("voter readiness: {status}"),
                    &self.fleet.log(&name, "err"),
                ));
            }
            self.fleet.wait(Duration::from_millis(250))?;
        }
        for port in OWNERS.into_iter().flatten() {
            self.owner(port, reserved.remove(&port).unwrap(), false)?;
        }
        let verb = if self.run.striped {
            "quorum-init-striped"
        } else {
            "quorum-init"
        };
        let mut init = self.catalog_command(verb);
        init.args([csv(CLIENTS), csv(OWNERS[0]), csv(OWNERS[1])]);
        self.fleet.require_success("init", init, ADMIN)?;
        for port in ROUTERS {
            let mut command = self.catalog_command("quorum-router");
            command.arg(port.to_string());
            self.fleet.start(
                port,
                vec![reserved.remove(&port).unwrap()],
                &format!("router-{port}"),
                command,
                true,
            )?;
        }
        Ok(())
    }

    fn health(&mut self, name: &str, offline: bool, revision: i64, debt: u64) -> Result<()> {
        let report = self.fleet.report(
            name,
            self.catalog_command("quorum-health"),
            i32::from(offline),
            Duration::from_secs(22),
        )?;
        receipts::health(&report, offline, revision, debt)
    }

    fn status(
        &mut self,
        name: &str,
        objects: usize,
        revision: Option<i64>,
    ) -> Result<(Value, i64, u64)> {
        let report = self
            .fleet
            .report(name, self.catalog_command("quorum-status"), 0, ADMIN)?;
        let (revision, debt) = receipts::status(&report, objects, revision)?;
        receipts::accounting(&report, self.run.striped, self.run.first, objects, revision)?;
        Ok((report, revision, debt))
    }

    fn workload(&mut self, revision: i64) -> Result<u64> {
        let mut command = self.command(&self.run.tools.load);
        command
            .arg(&self.run.mode)
            .arg(&self.run.tools.forge)
            .arg(self.run.root.join("bootstrap"))
            .args([
                ACKS.to_string(),
                self.run.first.to_string(),
                self.run.count.to_string(),
                self.run.clients.to_string(),
            ])
            .args(ROUTERS.map(|port| port.to_string()));
        let start = Instant::now();
        let status = self.fleet.job("load", command, Duration::from_secs(185))?;
        self.load_status = Some(status);
        self.load_seconds = Some(start.elapsed().as_secs_f64());
        let raw = self.fleet.stdout("load")?;
        let report = parse(&raw).map_err(|error| {
            with_log(
                format!("load {status}: {error}"),
                &self.fleet.log("load", "err"),
            )
        })?;
        self.raw = Some(raw);
        receipts::load(&self.run, &report, status.code(), revision)
    }

    fn audit_restored_owner(&mut self, pin: &str) -> Result<()> {
        let mut command = self.command(&self.run.tools.load);
        command
            .arg("verify-restored-owner")
            .arg(DOWN.to_string())
            .arg(pin)
            .arg(self.run.first.to_string())
            .arg(self.run.count.to_string());
        let report = self
            .fleet
            .report("restored-owner", command, 0, Duration::from_secs(32))?;
        receipts::restored_owner(&self.run, &report)?;
        self.restored_owner = Some(report);
        Ok(())
    }

    fn final_inventory(&mut self, revision: i64) -> Result<()> {
        let mut scan = receipts::Inventory::new(&self.run);
        for index in 0..self.run.count.div_ceil(64) {
            let mut command = self.catalog_command("quorum-inventory");
            command.args(["receipts", "64", scan.cursor()]);
            let page =
                self.fleet
                    .report(&format!("final-inventory-{index:02}"), command, 0, ADMIN)?;
            if let Some(cut) = scan.observe(&page, revision)? {
                self.final_inventory_revision = Some(cut);
                return Ok(());
            }
        }
        Err("final receipt inventory exceeded the expected page count".into())
    }

    fn exercise(&mut self) -> Result<()> {
        self.start_lab()?;
        let (_, revision, debt) = self.status("initial-status", 0, None)?;
        if debt != 0 {
            return Err("fresh catalog has repair debt".into());
        }
        self.health("initial-health", false, revision, 0)?;
        let outage = if self.run.outage {
            let dir = self.run.root.join(format!("owner-{DOWN}"));
            let identity = owner_identity(&dir)?;
            let command = self.catalog_command("quorum-capacity");
            let capacity =
                self.fleet
                    .report("original-capacity", command, 0, Duration::from_secs(22))?;
            let pin = receipts::owner_pin(&capacity, revision)?.to_owned();
            self.fleet.stop(DOWN)?;
            self.health("outage-health", true, revision, 0)?;
            Some((dir, identity, pin))
        } else {
            None
        };

        let audited_debt = self.workload(revision)?;
        let (_, _, debt) = self.status("after-load", self.run.count, Some(revision))?;
        self.debt = Some(debt);
        if debt != audited_debt {
            return Err("repair debt differs from the load audit".into());
        }
        if let Some((dir, stopped_identity, pin)) = outage {
            let start = Instant::now();
            self.owner(DOWN, reserve(DOWN)?, true)?;
            if owner_identity(&dir)? != stopped_identity {
                return Err("strict reopen changed the owner volume identity".into());
            }
            let until = start + Duration::from_secs(60);
            let mut previous = debt;
            for attempt in 0.. {
                self.fleet.check(until)?;
                let (_, _, pending) = self.status(
                    &format!("repair-{attempt:03}"),
                    self.run.count,
                    Some(revision),
                )?;
                self.fleet.check(until)?;
                if pending > previous {
                    return Err("repair debt increased after foreground writes stopped".into());
                }
                if pending == 0 {
                    break;
                }
                previous = pending;
                self.fleet.wait(Duration::from_secs(1))?;
            }
            self.convergence_seconds = Some(start.elapsed().as_secs_f64());
            self.audit_restored_owner(&pin)?;
        }
        self.health("final-health", false, revision, 0)?;

        // Stop and reap the data plane first. Only the voters remain to
        // answer the final read-only operator inventory.
        for port in ROUTERS.into_iter().chain(OWNERS.into_iter().flatten()) {
            self.fleet.check(self.fleet.deadline)?;
            self.fleet.stop(port)?;
        }
        let (final_status, _, debt) =
            self.status("stopped-status", self.run.count, Some(revision))?;
        if debt != 0 {
            return Err("stopped data plane left repair debt".into());
        }
        self.final_inventory(revision)?;
        self.final_status = Some(final_status);
        for port in CLIENTS {
            self.fleet.check(self.fleet.deadline)?;
            self.fleet.stop(port)?;
        }
        Ok(())
    }

    fn execute(mut self) -> Result<bool> {
        let error = match (self.exercise(), self.fleet.cleanup()) {
            (Ok(()), Ok(())) => None,
            (Err(error), Ok(())) | (Ok(()), Err(error)) => Some(error),
            (Err(error), Err(cleanup)) => Some(format!("{error}; cleanup: {cleanup}")),
        };
        let passed = error.is_none();
        let report = json!({
            "schema": "forge-quorum-pressure-v1",
            "passed": passed,
            "error": error,
            "evidence_directory": self.run.root,
            "accounting": if self.run.striped { "striped" } else { "shared" },
            "arm": if self.run.outage { "owner-down" } else { "healthy" },
            "mode": self.run.mode,
            "client_lanes": self.run.clients,
            "first": self.run.first,
            "count": self.run.count,
            "owner_groups": OWNERS,
            "router_ports": ROUTERS,
            "voter_ports": CLIENTS,
            "offlined_owner": self.run.outage.then_some(DOWN),
            "load_exit": self.load_status.and_then(|s| s.code()),
            "load_signal": self.load_status.and_then(|s| s.signal()),
            "load_seconds": self.load_seconds,
            "repairs_after_load": self.debt,
            "convergence_seconds": self.convergence_seconds,
            "restored_owner": self.restored_owner,
            "stopped_status": self.final_status,
            "stopped_inventory_revision": self.final_inventory_revision,
        });
        let encoded = serde_json::to_string(&report).map_err(|error| error.to_string())?;
        let mut stdout = io::stdout().lock();
        // The validated original JSON document is embedded verbatim; the
        // newline delimiter remains in the archived load.out.
        writeln!(
            stdout,
            "{},\"load\":{}}}",
            encoded.strip_suffix('}').ok_or("invalid report object")?,
            self.raw
                .as_deref()
                .map_or("null", |raw| raw.strip_suffix('\n').unwrap_or(raw))
        )
        .map_err(|error| error.to_string())?;
        Ok(passed)
    }
}

pub(super) async fn run() -> Result<bool> {
    use tokio::signal::unix::{SignalKind, signal};

    let args_os = std::env::args_os().skip(1).take(11).collect::<Vec<_>>();
    if args_os == ["--help"] {
        println!("{USAGE}");
        return Ok(true);
    }
    let run = args(&args_os)?;
    let mut term = signal(SignalKind::terminate()).map_err(|error| error.to_string())?;
    let mut interrupt = signal(SignalKind::interrupt()).map_err(|error| error.to_string())?;
    let cancelled = Arc::new(AtomicBool::new(false));
    let worker = cancelled.clone();
    let work = tokio::task::spawn_blocking(move || {
        let run = setup(run)?;
        Lab {
            fleet: Fleet::new(run.root.clone(), worker, TOTAL),
            run,
            raw: None,
            load_status: None,
            load_seconds: None,
            debt: None,
            convergence_seconds: None,
            restored_owner: None,
            final_status: None,
            final_inventory_revision: None,
        }
        .execute()
    });
    tokio::pin!(work);
    tokio::select! {
        result = &mut work => return result.map_err(|error| error.to_string())?,
        _ = term.recv() => {},
        _ = interrupt.recv() => {},
    }
    cancelled.store(true, Ordering::Relaxed);
    work.await.map_err(|error| error.to_string())?
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn invocation_has_one_fresh_arm_and_bounded_dimensions() {
        let parse = |tail: &[&str]| {
            let invocation = ["etcd", "etcdctl", "forge", "quorum-load", "new-root"]
                .into_iter()
                .chain(tail.iter().copied())
                .map(OsString::from)
                .collect::<Vec<_>>();
            args(&invocation)
        };

        let valid = parse(&["owner-down", "receipts", "16"]).unwrap();
        assert!(valid.outage);
        assert!(!valid.striped);
        let invocation = [
            "--striped",
            "etcd",
            "etcdctl",
            "forge",
            "quorum-load",
            "new-root",
            "healthy",
            "singletons",
            "4",
        ]
        .map(OsString::from);
        let striped = args(&invocation).unwrap();
        assert!(striped.striped);
        assert!(!striped.outage);
        assert_eq!(striped.clients, 4);
        assert_eq!(
            (valid.first, valid.count, valid.clients),
            (100000, 1024, 16)
        );
        for invalid in [
            &["both", "singletons", "4"][..],
            &["healthy", "singletons", "2"],
            &["owner-down", "singletons", "1", "0", "1"],
            &["healthy", "receipts", "4", "0", "3"],
            &["healthy", "receipts", "4", "0", "4097"],
            &["healthy", "receipts", "4", "18446744073709551615", "4"],
        ] {
            assert!(parse(invalid).is_err(), "{invalid:?}");
        }
        assert_eq!(
            parse(&["owner-down", "singletons", "1", "1", "1"])
                .unwrap()
                .affected_ids,
            [1],
        );
    }

    #[test]
    fn truncated_or_duplicated_machine_receipts_are_refused() {
        assert!(parse("{\"passed\":true}\n").is_ok());
        assert!(parse("{\"passed\":true}").is_err());
        assert!(parse("{\"passed\":true,\"passed\":false}\n").is_err());
        assert!(parse("{\"passed\":true}\n{}\n").is_err());
    }
}
