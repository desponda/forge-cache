//! Supervise the local owners and router used by the Bazel replay scenarios.
use crate::{
    evidence::Result,
    process::{self, Process},
    runner::command,
};
use std::{
    collections::BTreeMap,
    fs::{self, DirBuilder, File},
    io::Read,
    net::{Ipv4Addr, SocketAddrV4},
    os::unix::fs::DirBuilderExt,
    path::{Path, PathBuf},
    process::ExitStatus,
    sync::atomic::{AtomicU64, Ordering},
    time::{Duration, Instant},
};

const STARTUP: Duration = Duration::from_secs(10);
const MAINTENANCE: Duration = Duration::from_secs(30);
const STDOUT_LIMIT: u64 = 64 * 1024;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Launch {
    Default,
    PrefillSource,
    RequireExisting,
}

pub(crate) struct Fleet<'a> {
    root: &'a Path,
    owner: &'a Path,
    running: BTreeMap<String, Server>,
    directory_outputs: bool,
}

struct Server {
    process: Process,
    ready: Ready,
    logs: Logs,
}

impl Server {
    fn stop(mut self) -> Result<()> {
        let running = self.process.require_running();
        with_cleanup(running, self.process.stop()).map_err(|error| self.logs.diagnose(error))
    }
}

#[derive(Debug)]
struct Ready {
    grpc: SocketAddrV4,
    inventory: Option<SocketAddrV4>,
}

impl Ready {
    fn endpoints(&self) -> impl Iterator<Item = SocketAddrV4> {
        [Some(self.grpc), self.inventory].into_iter().flatten()
    }
}

struct Logs {
    stdout: PathBuf,
    stderr: PathBuf,
}

impl Logs {
    fn new(root: &Path, role: &str) -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let id = NEXT.fetch_add(1, Ordering::Relaxed);
        let stem = format!("fleet-{id}-{role}");
        Self {
            stdout: root.join(format!("{stem}.stdout")),
            stderr: root.join(format!("{stem}.stderr")),
        }
    }

    fn output(&self, status: ExitStatus, expected_code: i32) -> Result<String> {
        if status.code() != Some(expected_code) {
            return Err(format!(
                "maintenance exited with {status}, expected status {expected_code}"
            ));
        }
        let stdout = read_prefix(&self.stdout, STDOUT_LIMIT + 1)?;
        if stdout.len() as u64 > STDOUT_LIMIT {
            return Err("maintenance stdout exceeds 64 KiB".into());
        }
        String::from_utf8(stdout)
            .map_err(|error| format!("maintenance stdout is not UTF-8: {error}"))
    }

    fn diagnose(&self, error: String) -> String {
        process::with_log(process::with_log(error, &self.stdout), &self.stderr)
    }
}

impl<'a> Fleet<'a> {
    pub(crate) fn new(root: &'a Path, owner: &'a Path) -> Self {
        Self {
            root,
            owner,
            running: BTreeMap::new(),
            directory_outputs: false,
        }
    }

    pub(super) fn with_directory_outputs(mut self) -> Self {
        self.directory_outputs = true;
        self
    }

    pub(crate) fn start(
        &mut self,
        name: &str,
        port: u16,
        inventory: Option<u16>,
        shards: &[String],
        two: bool,
    ) -> Result<SocketAddrV4> {
        self.launch(name, port, inventory, shards, two, Launch::Default)
    }

    pub(crate) fn start_source(
        &mut self,
        name: &str,
        port: u16,
        inventory: Option<u16>,
    ) -> Result<SocketAddrV4> {
        self.launch(name, port, inventory, &[], false, Launch::PrefillSource)
    }

    pub(crate) fn restart_existing(
        &mut self,
        name: &str,
        port: u16,
        inventory: Option<u16>,
        shards: &[String],
        two: bool,
    ) -> Result<SocketAddrV4> {
        self.launch(name, port, inventory, shards, two, Launch::RequireExisting)
    }

    fn launch(
        &mut self,
        name: &str,
        port: u16,
        inventory: Option<u16>,
        shards: &[String],
        two: bool,
        mode: Launch,
    ) -> Result<SocketAddrV4> {
        if name.is_empty()
            || name.len() > 64
            || !name
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
        {
            return Err("expected a short fleet store name".into());
        }
        let router = !shards.is_empty();
        if router != (name == "actions") || (two && !router) {
            return Err("expected a storage owner or the actions router with shard triples".into());
        }
        if mode == Launch::RequireExisting && port == 0 {
            return Err("strict reopen requires the existing nonzero RPC port".into());
        }
        if self.running.contains_key(name) {
            return Err(format!("{name} already registered in the fleet"));
        }
        self.check_running()?;
        let directory = self.root.join(name);
        if port == 0 {
            DirBuilder::new()
                .mode(0o700)
                .create(&directory)
                .map_err(|error| format!("create fresh store {}: {error}", directory.display()))?;
        } else {
            let metadata = fs::symlink_metadata(&directory)
                .map_err(|error| format!("reopen store {}: {error}", directory.display()))?;
            if !metadata.is_dir() {
                return Err(format!(
                    "expected an existing regular directory at {}",
                    directory.display()
                ));
            }
        }

        let mut child = command(self.owner, self.root);
        if self.directory_outputs {
            child.env("FORGE_DIRECTORY_OUTPUTS", "1");
        }
        if router {
            child.arg("cluster");
        }
        child.arg(directory).arg(port.to_string()).args(shards);
        if let Some(inventory) = inventory {
            child.env("FORGE_INVENTORY_PORT", inventory.to_string());
        }
        if two {
            child.env("FORGE_MIRROR_ACKS", "2");
        }
        if mode == Launch::RequireExisting {
            // The service checks the persisted owner ID or, for a router,
            // loads committed member pins and verifies the action receipt.
            child.env("FORGE_REQUIRE_EXISTING_STORE", "1");
        }
        if !router && mode != Launch::Default {
            child.env("FORGE_PREFILL_SOURCE", "1");
        }
        let logs = Logs::new(self.root, name);
        let mut child = Process::start(child, name, &logs.stdout, Some(&logs.stderr))?;
        let ready = wait_ready(&mut child, &logs.stdout, port, inventory, || {
            self.check_running()
        })
        .and_then(|ready| {
            for (other, server) in &self.running {
                if ready
                    .endpoints()
                    .any(|endpoint| server.ready.endpoints().any(|bound| bound == endpoint))
                {
                    return Err(format!("{name} reused the announced endpoint of {other}"));
                }
            }
            child.require_running()?;
            Ok(ready)
        });
        match ready {
            Ok(ready) => {
                let address = ready.grpc;
                self.running.insert(
                    name.to_owned(),
                    Server {
                        process: child,
                        ready,
                        logs,
                    },
                );
                Ok(address)
            }
            Err(error) => {
                let result = with_cleanup(Err(format!("{name}: {error}")), child.stop());
                result.map_err(|error| logs.diagnose(error))
            }
        }
    }

    pub(crate) fn stop(&mut self, name: &str) -> Result<()> {
        self.running
            .remove(name)
            .ok_or_else(|| format!("{name} is absent from the fleet"))?
            .stop()
    }

    pub(crate) fn stop_all(&mut self) -> Result<()> {
        let mut result = Ok(());
        while let Some((_name, server)) = self.running.pop_first() {
            result = with_cleanup(result, server.stop());
        }
        result
    }

    pub(crate) fn snapshot(&mut self) -> Result<BTreeMap<String, Option<SocketAddrV4>>> {
        // The layout oracle consumes gRPC endpoints. Inventory is checked
        // separately during each startup, including after a store reopens.
        self.check_running()?;
        Ok(self
            .running
            .iter()
            .map(|(name, server)| (name.clone(), Some(server.ready.grpc)))
            .collect())
    }

    pub(crate) fn maintenance(&mut self, args: &[String], expected_code: i32) -> Result<String> {
        self.maintenance_with(args, expected_code, || Ok(()))
    }

    pub(super) fn maintenance_with(
        &mut self,
        args: &[String],
        expected_code: i32,
        check: impl FnMut() -> Result<()>,
    ) -> Result<String> {
        self.run_maintenance(args, Instant::now() + MAINTENANCE, check, |logs, status| {
            logs.output(status, expected_code)
        })
    }

    /// Only the read-only repair observer can return an unsampled interval.
    /// Process failure, mixed output and cleanup errors remain terminal.
    pub(super) fn repair_sample(
        &mut self,
        actions: &str,
        deadline: Instant,
    ) -> Result<Option<String>> {
        self.run_maintenance(
            &["repair-status".into(), actions.into()],
            deadline,
            || Ok(()),
            |logs, status| {
                const BUSY: &[u8] = b"Error: \"action store busy or unavailable\"\n";
                if status.code() == Some(1)
                    && read_prefix(&logs.stdout, 1)?.is_empty()
                    && read_prefix(&logs.stderr, BUSY.len() as u64 + 1)? == BUSY
                {
                    return Ok(None);
                }
                if status.success() && !read_prefix(&logs.stderr, 1)?.is_empty() {
                    return Err("repair-status reported diagnostics on success".into());
                }
                logs.output(status, 0).map(Some)
            },
        )
    }

    fn run_maintenance<T>(
        &mut self,
        args: &[String],
        deadline: Instant,
        mut check: impl FnMut() -> Result<()>,
        finish: impl FnOnce(&Logs, ExitStatus) -> Result<T>,
    ) -> Result<T> {
        self.check_running()?;
        if Instant::now() >= deadline {
            return Err("maintenance deadline expired before startup".into());
        }
        let logs = Logs::new(self.root, "maintenance");
        let mut command = command(self.owner, self.root);
        command.args(args);
        let mut child = Process::start(
            command,
            "forge-service maintenance",
            &logs.stdout,
            Some(&logs.stderr),
        )?;
        let result = (|| {
            loop {
                self.check_running()?;
                if Instant::now() >= deadline {
                    return Err("maintenance timed out".into());
                }
                if let Some(status) = child.poll()? {
                    let result = finish(&logs, status)?;
                    self.check_running()?;
                    return Ok(result);
                }
                check()?;
                process::pause(deadline);
            }
        })();
        with_cleanup(result, child.stop()).map_err(|error| logs.diagnose(error))
    }

    fn check_running(&mut self) -> Result<()> {
        for server in self.running.values_mut() {
            server
                .process
                .require_running()
                .map_err(|error| server.logs.diagnose(error))?;
        }
        Ok(())
    }
}

pub(super) fn with_cleanup<T>(result: Result<T>, cleanup: Result<()>) -> Result<T> {
    match (result, cleanup) {
        (result, Ok(())) => result,
        (Ok(_), Err(cleanup)) => Err(cleanup),
        (Err(error), Err(cleanup)) => Err(format!("{error}; {cleanup}")),
    }
}

fn wait_ready(
    child: &mut Process,
    stdout: &Path,
    port: u16,
    inventory: Option<u16>,
    mut check: impl FnMut() -> Result<()>,
) -> Result<Ready> {
    let deadline = Instant::now() + STARTUP;
    let limit = if inventory.is_some() { 64 } else { 32 };
    loop {
        check()?;
        child.require_running()?;
        let bytes = read_prefix(stdout, limit + 1)?;
        if bytes.len() as u64 > limit {
            return Err(format!("startup acknowledgement exceeds {limit} bytes"));
        }
        if bytes.contains(&b'\n') {
            return parse_ready(&bytes, port, inventory);
        }
        if Instant::now() >= deadline {
            return Err(format!("startup timed out after {STARTUP:?}"));
        }
        process::pause(deadline);
    }
}

fn parse_ready(bytes: &[u8], port: u16, inventory: Option<u16>) -> Result<Ready> {
    let line = bytes
        .strip_suffix(b"\n")
        .and_then(|line| std::str::from_utf8(line).ok())
        .ok_or("expected a complete UTF-8 startup acknowledgement")?;
    let (grpc, dashboard) = line
        .split_once(" inventory=")
        .map_or((line, None), |(grpc, dashboard)| (grpc, Some(dashboard)));
    let grpc = endpoint(grpc, port)?;
    let inventory = match (dashboard, inventory) {
        (Some(text), Some(port)) => Some(endpoint(text, port)?),
        (None, None) => None,
        _ => return Err("startup acknowledgement has unexpected inventory presence".into()),
    };
    if inventory == Some(grpc) {
        return Err("inventory and gRPC listeners share a port".into());
    }
    Ok(Ready { grpc, inventory })
}

fn endpoint(text: &str, port: u16) -> Result<SocketAddrV4> {
    let address = text
        .parse::<SocketAddrV4>()
        .map_err(|_| format!("invalid loopback endpoint {text:?}"))?;
    if *address.ip() != Ipv4Addr::LOCALHOST || address.port() == 0 || address.to_string() != text {
        return Err(format!("invalid loopback endpoint {text:?}"));
    }
    if port != 0 && address.port() != port {
        return Err(format!(
            "expected loopback port {port}, got {}",
            address.port()
        ));
    }
    Ok(address)
}

fn read_prefix(path: &Path, limit: u64) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    File::open(path)
        .and_then(|file| file.take(limit).read_to_end(&mut bytes))
        .map_err(|error| format!("{}: {error}", path.display()))?;
    Ok(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runner::Scratch;
    use std::{
        env,
        os::unix::fs::{PermissionsExt, symlink},
    };

    const SERVICE: &str = r#"#!/bin/sh
set -eu
if [ -f expect-directory-outputs ]; then
    test "$FORGE_DIRECTORY_OUTPUTS" = 1
else
    test -z "${FORGE_DIRECTORY_OUTPUTS+x}"
fi
case "$1" in
    inspect-fixture)
        printf 'maintenance stdout\n'
        printf 'maintenance stderr\n' >&2
        exit "$2"
        ;;
    cluster)
        if [ -f expect-directory-outputs ]; then
            test -z "${FORGE_MIRROR_ACKS+x}"
        else
            test "$FORGE_MIRROR_ACKS" = 2
        fi
        test "$4" = 18181,18184,18185
        if [ -f "$2/strict-router" ] && [ ! -f expect-directory-outputs ]; then
            test "$#" -eq 5
            test "$5" = 18186,18187,18188
        else
            test "$#" -eq 4
        fi
        shift
        ;;
    *)
        test "$#" -eq 2
        test -z "${FORGE_MIRROR_ACKS-}"
        ;;
esac
test -d "$1"
case "${1##*/}" in
    source-0) test "$FORGE_PREFILL_SOURCE" = 1 ;;
    strict-owner)
        test "$FORGE_PREFILL_SOURCE" = 1
        test "$FORGE_REQUIRE_EXISTING_STORE" = 1
        test -f "$1/member-pinned"
        ;;
    *)
        test -z "${FORGE_PREFILL_SOURCE-}"
        ;;
esac
if [ -f "$1/strict-router" ]; then
    test "$FORGE_REQUIRE_EXISTING_STORE" = 1
    test -f "$1/member-pinned"
elif [ "${1##*/}" != strict-owner ]; then
    test -z "${FORGE_REQUIRE_EXISTING_STORE-}"
fi
port=$2
if [ "$port" = 0 ]; then
    case "${1##*/}" in
        owner-0) port=18181 ;;
        actions) port=18182 ;;
        owner-1) port=18184 ;;
        source-0) port=18185 ;;
        *) exit 12 ;;
    esac
fi
if [ -f "$1/bad-ready" ]; then
    printf '127.0.0.1:9\n'
elif [ -n "${FORGE_INVENTORY_PORT-}" ]; then
    inventory=$FORGE_INVENTORY_PORT
    if [ "$inventory" = 0 ]; then inventory=18183; fi
    printf '127.0.0.1:%s inventory=127.0.0.1:%s\n' "$port" "$inventory"
else
    printf '127.0.0.1:%s\n' "$port"
fi
if [ -f "$1/exit-on-marker" ]; then
    while [ ! -f "$1/exit-now" ]; do sleep .02; done
    exit 0
fi
exec sleep 60
"#;

    fn fixture() -> (Scratch, PathBuf) {
        let root = Scratch::new(&env::temp_dir()).unwrap();
        let binary = root.path().join("fixture-service");
        let _guard = process::FIXTURE_EXEC.lock().unwrap();
        fs::write(&binary, SERVICE).unwrap();
        fs::set_permissions(&binary, fs::Permissions::from_mode(0o700)).unwrap();
        (root, binary)
    }

    #[test]
    fn readiness_checks_separate_exact_loopback_listeners() {
        let ready = parse_ready(
            b"127.0.0.1:9130 inventory=127.0.0.1:9131\n",
            9130,
            Some(9131),
        )
        .unwrap();
        assert_eq!(ready.grpc.port(), 9130);
        assert_eq!(ready.inventory.unwrap().port(), 9131);
        assert!(parse_ready(b"127.0.0.1:9130 inventory=127.0.0.1:9131\n", 0, Some(0)).is_ok());
        assert!(parse_ready(b"127.0.0.1:9130\n", 0, None).is_ok());
        for (line, port, inventory) in [
            ("0.0.0.0:9130\n", 0, None),
            ("127.0.0.2:9130\n", 0, None),
            ("127.0.0.1:0\n", 0, None),
            ("127.0.0.1:09130\n", 0, None),
            ("127.0.0.1:9130\nother\n", 0, None),
            ("127.0.0.1:9130", 0, None),
            ("127.0.0.1:9130\n", 9131, None),
            ("127.0.0.1:9130\n", 0, Some(0)),
            ("127.0.0.1:9130 inventory=127.0.0.1:9131\n", 0, None),
            ("127.0.0.1:9130 inventory=127.0.0.1:9131\n", 0, Some(9132)),
            ("127.0.0.1:9130 inventory=127.0.0.1:9130\n", 0, Some(0)),
            ("127.0.0.1:9130 inventory=0.0.0.0:9131\n", 0, Some(0)),
        ] {
            assert!(
                parse_ready(line.as_bytes(), port, inventory).is_err(),
                "{line:?}"
            );
        }
    }

    #[test]
    fn fleet_reopens_owned_stores_and_keeps_separate_logs_and_maintenance_stdout() {
        let (root, binary) = fixture();
        let mut fleet = Fleet::new(root.path(), &binary);
        let source = fleet.start("owner-0", 0, Some(0), &[], false).unwrap();
        let router = fleet
            .start("actions", 0, None, &["18181,18184,18185".into()], true)
            .unwrap();
        assert_eq!(
            fleet.snapshot().unwrap(),
            BTreeMap::from([
                ("actions".into(), Some(router)),
                ("owner-0".into(), Some(source)),
            ])
        );
        let args = ["inspect-fixture".into(), "7".into()];
        assert_eq!(fleet.maintenance(&args, 7).unwrap(), "maintenance stdout\n");
        assert!(
            fleet
                .maintenance(&args, 0)
                .unwrap_err()
                .contains("maintenance stderr")
        );
        fleet.stop("owner-0").unwrap();
        assert!(fleet.start("owner-0", 0, None, &[], false).is_err());
        assert_eq!(
            fleet
                .start("owner-0", source.port(), None, &[], false)
                .unwrap(),
            source
        );
        let mut logs: Vec<_> = fs::read_dir(root.path())
            .unwrap()
            .map(|entry| entry.unwrap())
            .filter(|entry| {
                entry
                    .file_name()
                    .to_string_lossy()
                    .ends_with("-owner-0.stdout")
            })
            .map(|entry| fs::read_to_string(entry.path()).unwrap())
            .collect();
        logs.sort();
        assert_eq!(
            logs,
            [
                "127.0.0.1:18181\n",
                "127.0.0.1:18181 inventory=127.0.0.1:18183\n"
            ]
        );
        fleet.stop_all().unwrap();
        assert!(fleet.snapshot().unwrap().is_empty());
    }

    #[test]
    fn dedicated_sources_and_strict_reopen_keep_role_flags_separate() {
        let (root, binary) = fixture();
        let mut fleet = Fleet::new(root.path(), &binary);
        let source = fleet.start_source("source-0", 0, Some(0)).unwrap();
        assert_eq!(source.port(), 18185);
        fleet.stop("source-0").unwrap();

        let owner = root.path().join("strict-owner");
        assert!(
            fleet
                .restart_existing("strict-owner", 18181, None, &[], false)
                .unwrap_err()
                .contains("reopen store")
        );
        assert!(!owner.exists());
        assert!(
            fleet
                .restart_existing("strict-owner", 0, None, &[], false)
                .is_err()
        );
        assert!(!owner.exists());

        fs::create_dir(&owner).unwrap();
        assert!(
            fleet
                .restart_existing("strict-owner", 18181, None, &[], false)
                .is_err()
        );
        assert!(fleet.snapshot().unwrap().is_empty());
        fs::write(owner.join("member-pinned"), []).unwrap();
        let reopened = fleet
            .restart_existing("strict-owner", 18181, Some(18183), &[], false)
            .unwrap();
        assert_eq!(reopened.port(), 18181);

        let router = root.path().join("actions");
        fs::create_dir(&router).unwrap();
        fs::write(router.join("strict-router"), []).unwrap();
        fs::write(router.join("member-pinned"), []).unwrap();
        let router = fleet
            .restart_existing(
                "actions",
                18182,
                None,
                &["18181,18184,18185".into(), "18186,18187,18188".into()],
                true,
            )
            .unwrap();
        assert_eq!(
            fleet.snapshot().unwrap(),
            BTreeMap::from([
                ("actions".into(), Some(router)),
                ("strict-owner".into(), Some(reopened)),
            ])
        );
        fleet.stop_all().unwrap();
        assert!(fleet.snapshot().unwrap().is_empty());
    }

    #[test]
    fn directory_outputs_opt_in_applies_to_both_roles_before_and_after_strict_reopen() {
        let (root, binary) = fixture();
        fs::write(root.path().join("expect-directory-outputs"), []).unwrap();
        let mut fleet = Fleet::new(root.path(), &binary).with_directory_outputs();
        let owner = fleet.start("owner-0", 0, None, &[], false).unwrap();
        let shards = ["18181,18184,18185".into()];
        let router = fleet.start("actions", 0, None, &shards, false).unwrap();
        fleet.stop_all().unwrap();

        let strict_owner = root.path().join("strict-owner");
        fs::rename(root.path().join("owner-0"), &strict_owner).unwrap();
        fs::write(strict_owner.join("member-pinned"), []).unwrap();
        fs::write(root.path().join("actions/member-pinned"), []).unwrap();
        fs::write(root.path().join("actions/strict-router"), []).unwrap();
        fleet
            .restart_existing("strict-owner", owner.port(), None, &[], false)
            .unwrap();
        fleet
            .restart_existing("actions", router.port(), None, &shards, false)
            .unwrap();
        fleet.stop_all().unwrap();

        fs::remove_file(root.path().join("expect-directory-outputs")).unwrap();
        let mut file_only = Fleet::new(root.path(), &binary);
        let owner = file_only.start("owner-1", 0, None, &[], false).unwrap();
        assert_eq!(owner.port(), 18184);
        file_only.stop_all().unwrap();
    }

    #[test]
    fn failed_start_and_unexpected_exit_cannot_masquerade_as_live_services() {
        let (root, binary) = fixture();
        let mut fleet = Fleet::new(root.path(), &binary);
        let bad = root.path().join("bad");
        fs::create_dir(&bad).unwrap();
        fs::write(bad.join("bad-ready"), []).unwrap();
        assert!(
            fleet
                .start("bad", 18180, None, &[], false)
                .unwrap_err()
                .contains("expected loopback port 18180")
        );
        assert!(fleet.snapshot().unwrap().is_empty());
        symlink(&bad, root.path().join("linked")).unwrap();
        assert!(fleet.start("linked", 18180, None, &[], false).is_err());
        assert!(fleet.start("../outside", 0, None, &[], false).is_err());
        assert!(fleet.start("missing", 18180, None, &[], false).is_err());

        let crashing = root.path().join("owner-0");
        fs::create_dir(&crashing).unwrap();
        fs::write(crashing.join("exit-on-marker"), []).unwrap();
        fleet.start("owner-0", 18181, None, &[], false).unwrap();
        fleet.start("owner-1", 0, None, &[], false).unwrap();
        fs::write(crashing.join("exit-now"), []).unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            if let Err(error) = fleet.snapshot() {
                assert!(error.contains("owner-0 exited early"), "{error}");
                break;
            }
            assert!(
                Instant::now() < deadline,
                "clean early exit was not detected"
            );
            process::pause(deadline);
        }
        assert!(
            fleet
                .stop_all()
                .unwrap_err()
                .contains("owner-0 exited early")
        );
        assert!(fleet.snapshot().unwrap().is_empty());
    }
}
