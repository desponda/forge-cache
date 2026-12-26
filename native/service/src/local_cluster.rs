//! Supervise a standard three-owner cache on one trusted Linux host.
mod process;
mod recovery;

use forge_service::store::{
    LARGE_INDEX_FILE, LARGE_OBJECT_LIMIT, STANDARD_INDEX_FILE, STORE_SEGMENT_FILE,
};
use process::{ChildRole, Group};
pub(crate) use process::{Nonblocking, Signals};
use rustix::{
    fs::{Mode, OFlags, open},
    process::{Pid, Signal, getppid, set_parent_process_death_signal},
};
use std::{
    collections::HashSet,
    error::Error,
    ffi::{OsStr, OsString},
    fs::{DirBuilder, File, Metadata},
    io,
    net::{Ipv4Addr, TcpListener},
    os::unix::fs::{DirBuilderExt, MetadataExt},
    path::{Path, PathBuf},
    time::Duration,
};
use tokio::time::{Instant, timeout_at};

type Result<T> = std::result::Result<T, Box<dyn Error>>;

const ROLES: [&str; 4] = ["actions", "owner-1", "owner-2", "owner-3"];
const STORE_FILES: [&str; 2] = [STORE_SEGMENT_FILE, STANDARD_INDEX_FILE];
const LARGE_OWNER_FILES: [&str; 2] = [STORE_SEGMENT_FILE, LARGE_INDEX_FILE];
const SPOOL_SETTING: &str = "FORGE_CLUSTER_SPOOL_DIR";
const AUTHORITY_FILES: [&str; 2] = ["placement.v1", "members.v1"];
const STARTUP_LIMIT: Duration = Duration::from_secs(30);

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
enum RootPolicy {
    #[default]
    OpenOrCreate,
    CreateNew,
    Existing,
}

#[derive(Default)]
struct Settings {
    common: Vec<(OsString, OsString)>,
    owner: Vec<(OsString, OsString)>,
    router: Vec<(OsString, OsString)>,
    inventory: Option<u16>,
    spool: Option<PathBuf>,
    scratch_lease: Option<File>,
    root: RootPolicy,
    restart_owner: bool,
}

impl Settings {
    fn parse(vars: impl IntoIterator<Item = (OsString, OsString)>) -> Result<Self> {
        let mut settings = Self::default();
        let mut dashboard = false;
        for (name, value) in vars {
            if !name.as_os_str().as_encoded_bytes().starts_with(b"FORGE_") {
                continue;
            }
            let key = name.to_str().ok_or("invalid Forge setting name")?;
            let text = value
                .to_str()
                .ok_or_else(|| format!("{key} must be UTF-8"))?;
            let number = || {
                text.parse::<u64>()
                    .map_err(|_| format!("{key} must be an unsigned integer"))
            };
            let target = match key {
                "FORGE_MAX_BYTES" | "FORGE_MAX_OBJECTS" | "FORGE_MAX_PARTS" => {
                    let limit = number()?;
                    if limit == 0 || (key == "FORGE_MAX_BYTES" && limit > i64::MAX as u64) {
                        return Err(format!("{key} is outside the valid storage budget").into());
                    }
                    &mut settings.common
                }
                "FORGE_MIN_FREE_BYTES" => {
                    number()?;
                    &mut settings.owner
                }
                SPOOL_SETTING => {
                    let path = PathBuf::from(text);
                    if !path.is_absolute() {
                        return Err("FORGE_CLUSTER_SPOOL_DIR must be absolute".into());
                    }
                    settings.spool = Some(path);
                    continue;
                }
                "FORGE_INVENTORY_PORT" => {
                    settings.inventory =
                        Some(u16::try_from(number()?).map_err(|_| "invalid FORGE_INVENTORY_PORT")?);
                    &mut settings.router
                }
                "FORGE_CLUSTER_DASHBOARD" => {
                    dashboard = match text {
                        "0" => false,
                        "1" => true,
                        _ => return Err("FORGE_CLUSTER_DASHBOARD must be 0 or 1".into()),
                    };
                    &mut settings.router
                }
                "FORGE_FRONTEND_RAM_BYTES"
                | "FORGE_FRONTEND_RAM_ADMISSION"
                | "FORGE_FRONTEND_RAM_COALESCE" => {
                    crate::frontend::validate_ram_setting(key, &value)?;
                    &mut settings.router
                }
                "FORGE_DIRECTORY_OUTPUTS" if matches!(text, "0" | "1") => &mut settings.router,
                "FORGE_REQUIRE_EXISTING_STORE" | "FORGE_LOCAL_CREATE_NEW" => {
                    match text {
                        "0" => continue,
                        "1" => (),
                        _ => return Err(format!("{key} must be 0 or 1").into()),
                    }
                    if settings.root != RootPolicy::OpenOrCreate {
                        return Err("cannot request both a new cache and strict reopen".into());
                    }
                    settings.root = if key == "FORGE_LOCAL_CREATE_NEW" {
                        RootPolicy::CreateNew
                    } else {
                        RootPolicy::Existing
                    };
                    continue;
                }
                "FORGE_MIRROR_ACKS" if text == "3" => continue,
                "FORGE_MIRROR_ACKS" if text == "2" => {
                    settings.restart_owner = true;
                    &mut settings.router
                }
                _ => return Err(format!("{key} is unsupported by local-cluster").into()),
            };
            target.push((name, value));
        }
        if dashboard && settings.inventory.is_none() {
            return Err("FORGE_CLUSTER_DASHBOARD=1 requires FORGE_INVENTORY_PORT".into());
        }
        // Live growth needs pinned inventory pages even on a headless
        // cluster. Only the router may optionally expose an HTTP listener.
        let owner_flags = if settings.large() {
            &["FORGE_LARGE_BLOBS", "FORGE_LARGE_INVENTORY"][..]
        } else {
            &["FORGE_PREFILL_SOURCE"][..]
        };
        settings
            .owner
            .extend(owner_flags.iter().map(|&key| (key.into(), "1".into())));
        Ok(settings)
    }

    fn large(&self) -> bool {
        self.spool.is_some()
    }

    fn prepare_spool(&mut self, root: &Path) -> Result<()> {
        if let Some(path) = &self.spool {
            let path = spool_path(path, root)?;
            // Keep the flock through provisioning and the router's exec.
            // Only the router can reserve space after this startup probe.
            let lease = crate::frontend::spool_lease::SpoolLease::open(
                &path,
                2,
                2 * LARGE_OBJECT_LIMIT as u64,
            )?;
            self.scratch_lease = Some(lease.clone_directory()?);
            self.router
                .push((SPOOL_SETTING.into(), path.into_os_string()));
        }
        Ok(())
    }
}

fn ports(args: [&str; 4], inventory: Option<u16>) -> Result<[u16; 4]> {
    let mut selected = HashSet::new();
    if let Some(port) = inventory.filter(|&port| port != 0) {
        selected.insert(port);
    }
    let mut ports = [0; 4];
    for (slot, arg) in ports.iter_mut().zip(args) {
        let port = arg
            .parse()
            .map_err(|_| format!("invalid local-cluster port {arg}"))?;
        if port == 0 || !selected.insert(port) {
            return Err("local-cluster ports must be distinct and nonzero".into());
        }
        *slot = port;
    }
    Ok(ports)
}

fn prebind(port: u16) -> io::Result<TcpListener> {
    TcpListener::bind((Ipv4Addr::LOCALHOST, port))
        .map_err(|error| io::Error::new(error.kind(), format!("bind 127.0.0.1:{port}: {error}")))
}

fn metadata(path: &Path) -> io::Result<Option<Metadata>> {
    match path.symlink_metadata() {
        Ok(meta) => Ok(Some(meta)),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

struct RootLease {
    path: PathBuf,
    file: File,
    identity: (u64, u64),
}

impl RootLease {
    fn check(&self) -> Result<()> {
        // The lock belongs to the open inode. A launch uses the pathname,
        // so catch a renamed, replaced, or missing root at each handoff.
        let named = metadata(&self.path)?;
        if !named.is_some_and(|meta| meta.is_dir() && (meta.dev(), meta.ino()) == self.identity) {
            return Err(format!("local-cluster root changed: {}", self.path.display()).into());
        }
        Ok(())
    }

    fn provision(&self) -> Result<()> {
        self.check()?;
        // The root fsync below persists entries within the root. Its own
        // entry can still be unsynced after mkdir or an interrupted bootstrap.
        File::open(self.path.parent().expect("resolved local-cluster parent"))?.sync_all()?;
        for role in ROLES {
            self.check()?;
            let path = self.path.join(role);
            if metadata(&path)?.is_none() {
                DirBuilder::new().mode(0o700).create(path)?;
            }
        }
        self.check()?;
        self.file.sync_all()?;
        Ok(())
    }
}

fn root_path(path: &Path) -> Result<PathBuf> {
    // Resolve only the parent, preserving the final entry for the no-follow
    // open. Never create an absent parent or replace an existing directory.
    let path = std::path::absolute(path)?;
    let name = path
        .file_name()
        .ok_or("expected a private local-cluster directory")?;
    let parent = path
        .parent()
        .ok_or("missing local-cluster parent")?
        .canonicalize()?;
    let root = parent.join(name);
    if root.to_str().is_none() {
        return Err("local-cluster path must be UTF-8".into());
    }
    Ok(root)
}

fn spool_path(path: &Path, root: &Path) -> Result<PathBuf> {
    if !metadata(path)?.is_some_and(|meta| meta.is_dir()) {
        return Err("large local-cluster scratch must be an existing real directory".into());
    }
    let path = path.canonicalize()?;
    if path.starts_with(root) || root.starts_with(&path) || ancestor_alias(&path, root)? {
        return Err("large local-cluster scratch overlaps the cache root".into());
    }
    // Canonical paths do not identify bind aliases of the cache or its roles.
    for role in std::iter::once(root.to_path_buf()).chain(ROLES.map(|role| root.join(role))) {
        if ancestor_alias(&role, &path)? {
            return Err("large local-cluster scratch overlaps a cache volume".into());
        }
    }
    Ok(path)
}

fn ancestor_alias(directory: &Path, path: &Path) -> io::Result<bool> {
    let Some(expected) = metadata(directory)? else {
        return Ok(false);
    };
    for ancestor in path.ancestors() {
        if metadata(ancestor)?.is_some_and(|found| {
            found.is_dir() && (found.dev(), found.ino()) == (expected.dev(), expected.ino())
        }) {
            return Ok(true);
        }
    }
    Ok(false)
}

fn open_root(path: &Path, policy: RootPolicy) -> Result<RootLease> {
    let root = root_path(path)?;
    // A launcher's new-cache request must claim the leaf atomically, only
    // after the prebinds. Never adopt an existing root, even an empty one.
    if policy == RootPolicy::CreateNew {
        DirBuilder::new()
            .mode(0o700)
            .create(&root)
            .map_err(|e| format!("cannot create a fresh local-cluster directory: {e}"))?;
    } else if metadata(&root)?.is_none() {
        if policy == RootPolicy::Existing {
            return Err("strict local-cluster reopen requires its existing directory".into());
        }
        DirBuilder::new().mode(0o700).create(&root)?;
    }
    let lease = File::from(open(
        &root,
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::empty(),
    )?);
    lease
        .try_lock()
        .map_err(|error| format!("cannot claim local-cluster directory: {error}"))?;
    let meta = lease.metadata()?;
    let lease = RootLease {
        path: root,
        file: lease,
        identity: (meta.dev(), meta.ino()),
    };
    lease.check()?;
    Ok(lease)
}

fn check_file(path: &Path, identities: &mut HashSet<(u64, u64)>) -> Result<()> {
    let meta = path
        .symlink_metadata()
        .map_err(|error| format!("inspect {}: {error}", path.display()))?;
    if !meta.is_file() || meta.nlink() != 1 || !identities.insert((meta.dev(), meta.ino())) {
        return Err(format!("expected a private regular file at {}", path.display()).into());
    }
    Ok(())
}

fn inspect(root: &Path, strict: bool, large: bool) -> Result<bool> {
    for entry in root.read_dir()? {
        let entry = entry?;
        if !ROLES
            .iter()
            .any(|name| entry.file_name() == OsStr::new(name))
        {
            return Err(format!(
                "unexpected entry in local-cluster directory: {}",
                entry.path().display()
            )
            .into());
        }
    }
    let mut present = 0;
    let mut populated = 0;
    let mut identities = HashSet::new();
    for (slot, role) in ROLES.iter().enumerate() {
        let path = root.join(role);
        let Some(meta) = metadata(&path)? else {
            continue;
        };
        present += 1;
        if !meta.is_dir() || !identities.insert((meta.dev(), meta.ino())) {
            return Err(format!("expected distinct role directory {}", path.display()).into());
        }
        // Strictly reopen every populated role. In particular, a lost store
        // pair cannot be treated as fresh beside three existing roles.
        if path.read_dir()?.next().transpose()?.is_none() {
            continue;
        }
        populated += 1;
        let (files, foreign_index) = if large && slot != 0 {
            (LARGE_OWNER_FILES, STANDARD_INDEX_FILE)
        } else {
            (STORE_FILES, LARGE_INDEX_FILE)
        };
        if metadata(&path.join("index.mapping.v1.redb"))?.is_some()
            || metadata(&path.join(foreign_index))?.is_some()
        {
            return Err(format!("{}: store uses a different index format", path.display()).into());
        }
        for name in files {
            check_file(&path.join(name), &mut identities)?;
        }
        for name in AUTHORITY_FILES {
            if slot == 0 {
                check_file(&path.join(name), &mut identities)?;
            } else if metadata(&path.join(name))?.is_some() {
                return Err(format!(
                    "authority file {name} on owner directory {}",
                    path.display()
                )
                .into());
            }
        }
    }
    // Empty role directories left by a previous attempt or a wiped mount
    // are evidence of an existing root. Bootstrap only an empty root.
    match (present, populated) {
        (4, 4) => Ok(true),
        (0, 0) if !strict => Ok(false),
        _ => Err("local-cluster requires either four existing stores or an empty root".into()),
    }
}

pub(crate) async fn run(dir: &str, args: [&str; 4]) -> Result<()> {
    let mut settings = Settings::parse(std::env::vars_os())?;
    let ports = ports(args, settings.inventory)?;
    let mut signals = Signals::install()?;
    // Hold the unused sockets until each child is about to bind. If an
    // unrelated listener wins a handoff, startup fails and reaps the group.
    let mut sockets = ports
        .map(prebind)
        .into_iter()
        .collect::<io::Result<Vec<_>>>()?;
    let inventory = settings
        .inventory
        .filter(|&port| port != 0)
        .map(prebind)
        .transpose()?;
    let root = root_path(Path::new(dir))?;
    settings.prepare_spool(&root)?;
    let lease = open_root(&root, settings.root)?;
    let root = &lease.path;
    lease.check()?;
    let large = settings.large();
    let reopen = inspect(root, settings.root == RootPolicy::Existing, large)?;
    if reopen && settings.root == RootPolicy::CreateNew {
        return Err("new local-cluster directory already contains a cache".into());
    }
    if !reopen {
        lease.provision()?;
    }

    let mut group = Group::new(std::env::current_exe()?);
    // Remove the router guard from the owner handoff sequence.
    let router_socket = sockets.remove(0);
    let ready = {
        let startup = async {
            let owner_ports = [ports[1], ports[2], ports[3]];
            if large && reopen {
                group.enable_recovery(root, owner_ports, true)?;
            }
            for ((role, port), socket) in ROLES[1..].iter().zip(&ports[1..]).zip(sockets) {
                lease.check()?;
                drop(socket);
                let child = if large && reopen {
                    group.pinned_owner(*port)?
                } else {
                    ChildRole::Owner
                };
                group.launch(child, &root.join(role), *port, &settings, reopen, None)?;
                group.ready(*port, None).await?;
            }
            let actions = root.join(ROLES[0]);
            if reopen && !large {
                lease.check()?;
                group.launch(ChildRole::Health, &actions, 0, &settings, true, None)?;
                group.health().await?;
            }
            let triple = format!("{},{},{}", ports[1], ports[2], ports[3]);
            lease.check()?;
            drop((router_socket, inventory));
            group.launch(
                ChildRole::Router,
                &actions,
                ports[0],
                &settings,
                reopen,
                Some(&triple),
            )?;
            let line = group.ready(ports[0], settings.inventory).await?;
            if settings.restart_owner && !(large && reopen) {
                lease.check()?;
                group.enable_recovery(root, owner_ports, large)?;
            }
            group.announce(&line, &lease).await
        };
        // The startup future borrows the group and owns unclaimed sockets.
        // Leaving this scope releases both before monitoring or cleanup.
        tokio::select! {
            biased;
            () = signals.wait() => Ok(false),
            result = timeout_at(Instant::now() + STARTUP_LIMIT, startup) => match result {
                Ok(result) => result.map(|()| true),
                Err(_) => Err("local-cluster startup deadline exceeded".into()),
            },
        }
    };
    let cancelled_startup = matches!(ready, Ok(false));
    let outcome = match ready {
        Ok(true) => tokio::select! {
            biased;
            () = signals.wait() => Ok(()),
            result = group.monitor(&settings, &lease) => result,
        },
        Ok(false) => Ok(()),
        Err(error) => Err(error),
    };
    let stopped = group.stop(cancelled_startup).await;
    match (outcome, stopped) {
        (Err(error), Err(cleanup)) => {
            Err(format!("{error}; local-cluster cleanup: {cleanup}").into())
        }
        (outcome, stopped) => outcome.and(stopped),
    }
}

// Called only after run has torn down its roles. The ordinary Result
// termination reporter writes to stderr synchronously and could keep the
// launcher alive forever behind a full pipe.
pub(crate) fn fail(error: impl std::fmt::Display) -> ! {
    if let Ok(stderr) = process::Nonblocking::new(io::stderr()) {
        const MAX_DIAGNOSTIC: usize = 2048;
        let line = format!("local-cluster: {error}");
        let mut end = line.len().min(MAX_DIAGNOSTIC - 1);
        while !line.is_char_boundary(end) {
            end -= 1;
        }
        let mut bytes = line.as_bytes()[..end].to_vec();
        bytes.push(b'\n');
        let _ = stderr.write(&bytes);
    }
    std::process::exit(1)
}

fn require_empty_for_bootstrap(dir: &str) -> Result<()> {
    // A fresh role starts only on the empty directory the supervisor
    // checked. Existing startup always goes through the strict opener.
    if !crate::require_existing_store()? && Path::new(dir).read_dir()?.next().transpose()?.is_some()
    {
        return Err(format!("local-cluster bootstrap found existing material at {dir}").into());
    }
    Ok(())
}

pub(crate) async fn child(parent: &str, args: &[String]) -> Result<()> {
    let parent = Pid::from_raw(parent.parse()?).ok_or("invalid local-cluster parent")?;
    // A dead launcher must not leave an owner or router running. Check the
    // parent after installing the signal to close the spawn-to-setup gap.
    set_parent_process_death_signal(Some(Signal::KILL))?;
    if getppid() != Some(parent) {
        return Err("local-cluster launcher disappeared".into());
    }
    match args {
        [role, dir, port] if role == "owner" => {
            require_empty_for_bootstrap(dir)?;
            crate::serve_owner(dir, port, false, None).await
        }
        [role, dir, port, id, volume] if role == "owner" && crate::require_existing_store()? => {
            let large = std::env::var_os("FORGE_LARGE_BLOBS").is_some_and(|value| value == "1");
            let files = recovery::pin(Path::new(dir), volume, large)?;
            crate::serve_owner(dir, port, false, Some((crate::parse_hash(id)?, files))).await
        }
        [role, dir, port, triple] if role == "router" => {
            require_empty_for_bootstrap(dir)?;
            crate::frontend::cluster::supervised(dir, port.parse()?, triple).await
        }
        [role, dir] if role == "health" => crate::frontend::cluster::health(dir).await,
        _ => Err("invalid internal local-cluster role".into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cas_dir::Dir;
    use crate::frontend::spool_lease::SpoolLease;
    use std::fs;

    fn settings(vars: &[(&str, &str)]) -> Result<Settings> {
        Settings::parse(vars.iter().map(|&(key, value)| (key.into(), value.into())))
    }

    #[test]
    fn only_explicit_compatible_settings_reach_child_roles() {
        let accepted = settings(&[
            ("FORGE_MAX_BYTES", "4096"),
            ("FORGE_MIN_FREE_BYTES", "4096"),
            ("FORGE_INVENTORY_PORT", "0"),
            ("FORGE_REQUIRE_EXISTING_STORE", "1"),
            ("FORGE_MIRROR_ACKS", "3"),
        ])
        .unwrap();
        assert_eq!(
            accepted.common,
            [(OsString::from("FORGE_MAX_BYTES"), OsString::from("4096"))]
        );
        assert_eq!(
            accepted.owner,
            [
                (
                    OsString::from("FORGE_MIN_FREE_BYTES"),
                    OsString::from("4096")
                ),
                (OsString::from("FORGE_PREFILL_SOURCE"), OsString::from("1"))
            ]
        );
        assert_eq!(
            accepted.router,
            [(OsString::from("FORGE_INVENTORY_PORT"), OsString::from("0"))]
        );
        assert_eq!(accepted.root, RootPolicy::Existing);
        for keys in [
            ["FORGE_LOCAL_CREATE_NEW", "FORGE_REQUIRE_EXISTING_STORE"],
            ["FORGE_REQUIRE_EXISTING_STORE", "FORGE_LOCAL_CREATE_NEW"],
        ] {
            assert!(settings(&[(keys[0], "1"), (keys[1], "1")]).is_err());
        }
        assert!(settings(&[("FORGE_LOCAL_CREATE_NEW", "yes")]).is_err());
        assert!(!accepted.restart_owner);
        assert_eq!(accepted.inventory, Some(0));
        let two = settings(&[("FORGE_MIRROR_ACKS", "2")]).unwrap();
        assert!(two.restart_owner);
        assert!(two.common.is_empty());
        assert_eq!(
            two.owner,
            [(OsString::from("FORGE_PREFILL_SOURCE"), OsString::from("1"))]
        );
        assert_eq!(
            two.router,
            [(OsString::from("FORGE_MIRROR_ACKS"), OsString::from("2"))]
        );
        for invalid in [
            ("FORGE_MAX_PARTS", "0"),
            ("FORGE_REQUIRE_EXISTING_STORE", "yes"),
            ("FORGE_INVENTORY_PORT", "65536"),
            ("FORGE_MIRROR_ACKS", "1"),
            ("FORGE_MIRROR_ACKS", "4"),
            ("FORGE_RETENTION", "fifo"),
            ("FORGE_TEST_UNKNOWN_SETTING", "1"),
        ] {
            assert!(settings(&[invalid]).is_err(), "{invalid:?}");
        }
    }

    #[test]
    fn explicit_ram_settings_reach_only_the_router() {
        let vars = [
            ("FORGE_FRONTEND_RAM_BYTES", "33554432"),
            ("FORGE_FRONTEND_RAM_ADMISSION", "second-hit"),
            ("FORGE_FRONTEND_RAM_COALESCE", "1"),
        ];
        let enabled = settings(&vars).unwrap();
        assert_eq!(
            enabled.router,
            vars.map(|(key, value)| (OsString::from(key), OsString::from(value)))
        );
        assert_eq!(
            enabled.owner,
            [(OsString::from("FORGE_PREFILL_SOURCE"), OsString::from("1"))]
        );
        assert!(enabled.common.is_empty());
        assert!(settings(&[]).unwrap().router.is_empty());
        for valid in [
            ("FORGE_FRONTEND_RAM_BYTES", "0"),
            ("FORGE_FRONTEND_RAM_BYTES", "268435456"),
            ("FORGE_FRONTEND_RAM_ADMISSION", "first-hit"),
            ("FORGE_FRONTEND_RAM_COALESCE", "0"),
        ] {
            assert!(settings(&[valid]).is_ok(), "{valid:?}");
        }
    }

    #[test]
    fn invalid_ram_settings_refuse_admission_even_with_the_cache_disabled() {
        for invalid in [
            ("FORGE_FRONTEND_RAM_BYTES", ""),
            ("FORGE_FRONTEND_RAM_BYTES", "-1"),
            ("FORGE_FRONTEND_RAM_BYTES", "268435457"),
            ("FORGE_FRONTEND_RAM_BYTES", "18446744073709551616"),
            ("FORGE_FRONTEND_RAM_ADMISSION", "third-hit"),
            ("FORGE_FRONTEND_RAM_COALESCE", "true"),
            ("FORGE_FRONTEND_RAM_COALESCE", "2"),
        ] {
            let err = settings(&[("FORGE_FRONTEND_RAM_BYTES", "0"), invalid])
                .err()
                .expect("invalid RAM configuration accepted");
            assert!(err.to_string().contains(invalid.0), "{err}");
        }
    }

    #[test]
    fn directory_publication_only_reaches_the_action_authority() {
        let flag = "FORGE_DIRECTORY_OUTPUTS";
        let enabled = settings(&[(flag, "1")]).unwrap();
        assert_eq!(enabled.router, [(flag.into(), "1".into())]);
        assert!(enabled.common.is_empty());
        assert!(!enabled.owner.iter().any(|(name, _)| name == flag));
        assert!(settings(&[(flag, "true")]).is_err());
        assert!(settings(&[(flag, "0")]).is_ok());
    }

    #[test]
    fn dashboard_requires_a_listener_and_scopes_prefill_to_owners() {
        let dashboard = ("FORGE_CLUSTER_DASHBOARD", "1");
        let inventory = ("FORGE_INVENTORY_PORT", "0");
        assert!(settings(&[dashboard]).is_err());
        assert!(settings(&[inventory, ("FORGE_CLUSTER_DASHBOARD", "2")]).is_err());
        assert!(settings(&[dashboard, inventory, ("FORGE_PREFILL_SOURCE", "1")]).is_err());
        for vars in [&[][..], &[("FORGE_CLUSTER_DASHBOARD", "0")][..]] {
            let parsed = settings(vars).unwrap();
            assert_eq!(parsed.inventory, None);
            assert_eq!(
                parsed.owner,
                [(OsString::from("FORGE_PREFILL_SOURCE"), OsString::from("1"))]
            );
            assert!(
                parsed
                    .router
                    .iter()
                    .all(|(key, value)| key == "FORGE_CLUSTER_DASHBOARD" && value == "0")
            );
        }
        for vars in [[dashboard, inventory], [inventory, dashboard]] {
            let parsed = settings(&vars).unwrap();
            assert!(parsed.common.is_empty());
            assert_eq!(
                parsed.owner,
                [(OsString::from("FORGE_PREFILL_SOURCE"), OsString::from("1"))]
            );
            assert_eq!(
                parsed.router,
                vars.map(|(key, value)| (OsString::from(key), OsString::from(value)))
            );
        }
    }

    #[test]
    fn refuses_invalid_and_conflicting_ports_before_bind() {
        let args = ["9092", "9101", "9102", "9103"];
        assert_eq!(ports(args, Some(0)).unwrap(), [9092, 9101, 9102, 9103]);
        assert!(ports(args, Some(9102)).is_err());
        for invalid in ["9092", "9102", "0", "-1", "65536", "x"] {
            assert!(ports(["9092", "9101", "9102", invalid], None).is_err());
        }
    }

    #[test]
    fn large_settings_use_dedicated_owner_flags_and_preserve_router_settings() {
        assert!(settings(&[(SPOOL_SETTING, "")]).is_err());
        assert!(settings(&[(SPOOL_SETTING, "relative")]).is_err());
        for forbidden in [
            "FORGE_LARGE_BLOBS",
            "FORGE_LARGE_INVENTORY",
            "FORGE_PREFILL_SOURCE",
        ] {
            assert!(settings(&[(SPOOL_SETTING, "/scratch"), (forbidden, "1")]).is_err());
        }
        let settings = settings(&[
            (SPOOL_SETTING, "/scratch with spaces"),
            ("FORGE_MIRROR_ACKS", "2"),
            ("FORGE_FRONTEND_RAM_BYTES", "33554432"),
            ("FORGE_LOCAL_CREATE_NEW", "1"),
        ])
        .unwrap();
        assert!(settings.large());
        assert_eq!(
            settings.spool.as_deref(),
            Some(Path::new("/scratch with spaces"))
        );
        assert_eq!(settings.root, RootPolicy::CreateNew);
        assert!(settings.restart_owner);
        assert!(settings.common.is_empty());
        assert_eq!(
            settings.owner,
            ["FORGE_LARGE_BLOBS", "FORGE_LARGE_INVENTORY"]
                .map(|key| (OsString::from(key), OsString::from("1")))
        );
        assert_eq!(
            settings.router,
            [
                ("FORGE_MIRROR_ACKS", "2"),
                ("FORGE_FRONTEND_RAM_BYTES", "33554432")
            ]
            .map(|(key, value)| (OsString::from(key), OsString::from(value)))
        );
    }

    #[test]
    fn scratch_must_exist_and_cannot_overlap_the_cache_or_use_a_leaf_link() {
        let base = Dir::new();
        let root = base.0.join("fresh");
        let scratch = base.0.join("separate scratch");
        assert!(spool_path(&scratch, &root).is_err());
        assert!(spool_path(&base.0, &root).is_err());
        fs::create_dir(&scratch).unwrap();
        assert_eq!(
            spool_path(&scratch, &root).unwrap(),
            scratch.canonicalize().unwrap()
        );
        assert!(!root.exists(), "scratch preflight created the cache");

        fs::create_dir(&root).unwrap();
        let nested = root.join("nested");
        fs::create_dir(&nested).unwrap();
        assert!(spool_path(&root, &root).is_err());
        assert!(spool_path(&nested, &root).is_err());
        let alias = base.0.join("alias");
        std::os::unix::fs::symlink(&scratch, &alias).unwrap();
        assert!(spool_path(&alias, &root).is_err());
        assert!(spool_path(&scratch, &root_path(&alias.join("cache")).unwrap()).is_err());
    }

    #[test]
    fn scratch_probe_refuses_a_busy_directory_and_hands_off_to_the_router() {
        let base = Dir::new();
        let spool = base.0.join("spool");
        fs::create_dir(&spool).unwrap();
        let root = root_path(&base.0.join("fresh")).unwrap();
        let mut settings = settings(&[(SPOOL_SETTING, spool.to_str().unwrap())]).unwrap();
        let held = SpoolLease::open(&spool, 1, 8).unwrap();
        assert!(settings.prepare_spool(&root).is_err());
        assert!(settings.router.is_empty());
        assert!(!root.exists());
        drop(held);

        settings.prepare_spool(&root).unwrap();
        assert_eq!(
            settings.router,
            [(
                OsString::from(SPOOL_SETTING),
                spool.canonicalize().unwrap().into_os_string()
            )]
        );
        assert!(SpoolLease::open(&spool, 1, 8).is_err());
        let directory = settings.scratch_lease.as_ref().unwrap();
        let router = SpoolLease::inherit(&spool, directory.try_clone().unwrap(), 1, 8).unwrap();
        let other = base.0.join("other");
        fs::create_dir(&other).unwrap();
        assert!(SpoolLease::inherit(&other, directory.try_clone().unwrap(), 1, 8).is_err());
        drop(settings);
        assert!(SpoolLease::open(&spool, 1, 8).is_err());
        drop(router);
        assert!(SpoolLease::open(&spool, 1, 8).is_ok());
        assert!(fs::read_dir(&spool).unwrap().next().is_none());
    }

    #[test]
    fn strict_large_layout_requires_large_owner_indexes_and_a_standard_action_index() {
        let root = Dir::new();
        let actions = root.0.join(ROLES[0]);
        for (slot, role) in ROLES.iter().enumerate() {
            let dir = root.0.join(role);
            fs::create_dir(&dir).unwrap();
            for name in if slot == 0 {
                STORE_FILES
            } else {
                LARGE_OWNER_FILES
            } {
                fs::write(dir.join(name), b"fixture").unwrap();
            }
        }
        for name in AUTHORITY_FILES {
            fs::write(actions.join(name), b"fixture").unwrap();
        }
        assert!(inspect(&root.0, true, true).unwrap());
        assert!(inspect(&root.0, true, false).is_err());

        let owner = root.0.join(ROLES[1]);
        fs::rename(
            owner.join(LARGE_INDEX_FILE),
            owner.join(STANDARD_INDEX_FILE),
        )
        .unwrap();
        assert!(inspect(&root.0, true, true).is_err());
        fs::rename(
            owner.join(STANDARD_INDEX_FILE),
            owner.join(LARGE_INDEX_FILE),
        )
        .unwrap();
        fs::write(actions.join(LARGE_INDEX_FILE), b"extra").unwrap();
        assert!(inspect(&root.0, true, true).is_err());
    }

    #[test]
    fn provision_refuses_a_replaced_root_even_when_its_name_is_empty() {
        let scratch = Dir::new();
        let root = scratch.0.join("cluster");
        let displaced = scratch.0.join("original");
        let lease = open_root(&root, RootPolicy::OpenOrCreate).unwrap();
        lease.check().unwrap();

        fs::rename(&root, &displaced).unwrap();
        assert!(lease.check().is_err(), "missing root accepted");
        fs::create_dir(&root).unwrap();
        assert!(
            !inspect(&root, false, false).unwrap(),
            "replacement looks fresh by name"
        );
        assert!(
            lease
                .provision()
                .unwrap_err()
                .to_string()
                .contains("root changed")
        );
        assert!(fs::read_dir(&root).unwrap().next().is_none());
        assert!(fs::read_dir(&displaced).unwrap().next().is_none());

        fs::remove_dir(&root).unwrap();
        std::os::unix::fs::symlink(&displaced, &root).unwrap();
        assert!(
            lease.provision().is_err(),
            "symlink to leased inode accepted"
        );
        assert!(fs::read_dir(&displaced).unwrap().next().is_none());

        fs::remove_file(&root).unwrap();
        fs::rename(&displaced, &root).unwrap();
        lease.provision().unwrap();
        assert!(ROLES.iter().all(|role| root.join(role).is_dir()));
    }

    #[test]
    fn preflight_rejects_partial_existing_or_aliased_material() {
        let root = Dir::new();
        assert!(!inspect(&root.0, false, false).unwrap());
        assert!(inspect(&root.0, true, false).is_err());
        for role in ROLES {
            fs::create_dir(root.0.join(role)).unwrap();
        }
        assert!(
            inspect(&root.0, false, false).is_err(),
            "empty role directories were treated as a fresh root"
        );

        let first = root.0.join(ROLES[1]).join(STORE_FILES[0]);
        fs::write(&first, b"partial store").unwrap();
        assert!(inspect(&root.0, false, false).is_err());
        for role in ROLES {
            for name in STORE_FILES {
                fs::write(root.0.join(role).join(name), b"fixture").unwrap();
            }
        }
        for name in AUTHORITY_FILES {
            fs::write(root.0.join(ROLES[0]).join(name), b"fixture").unwrap();
        }
        assert!(inspect(&root.0, false, false).unwrap());
        let other = root.0.join(ROLES[2]).join(STORE_FILES[0]);
        fs::remove_file(&other).unwrap();
        fs::hard_link(first, other).unwrap();
        assert!(inspect(&root.0, false, false).is_err());
    }
}
