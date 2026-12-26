use crate::{
    evidence::{self, Report, Result},
    process::{self, Process},
};
use std::{
    env,
    fs::{self, DirBuilder, File},
    io::{self, ErrorKind, Read},
    net::{Ipv4Addr, SocketAddrV4},
    os::unix::fs::{DirBuilderExt, MetadataExt, PermissionsExt},
    path::{Path, PathBuf},
    process::Command,
    sync::atomic::{AtomicU64, Ordering},
    time::{Duration, Instant},
};

const STARTUP_TIMEOUT: Duration = Duration::from_secs(10);
const BUILD_TIMEOUT: Duration = Duration::from_secs(90);
const ADDRESS_LIMIT: u64 = 32;
const LINUX_REPLAYS: &str =
    "cluster, restart, growth, rebuild and tree-output replays require Linux";

const BUNDLES: &[&str] = &["admin.bundle", "shop.bundle", "isolated.bundle"];
const INDEXES: &[&str] = &["admin.sources", "shop.sources", "isolated.sources"];
const LEAF: &[&str] = &["admin.bundle", "admin.sources"];
const SHARED: &[&str] = &[
    "admin.bundle",
    "shop.bundle",
    "admin.sources",
    "shop.sources",
];

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Mode {
    Standalone,
    Cluster,
    RollingRestart,
    WeightedGrowth,
    LiveGrowth,
    LiveRecovery,
    Rebuild,
    TreeOutputs,
    TreeShards,
}

pub(crate) fn run(owner: &Path, bazel: &Path, jobs: u8, mode: Mode) -> Result<()> {
    if !cfg!(target_os = "linux") && mode != Mode::Standalone {
        return Err(LINUX_REPLAYS.into());
    }
    let owner = executable(owner)?;
    let bazel = standalone_bazel(bazel)?;
    run_in(&env::temp_dir(), &owner, &bazel, jobs, mode)
}

fn run_in(parent: &Path, owner: &Path, bazel: &Path, jobs: u8, mode: Mode) -> Result<()> {
    let scratch = Scratch::new(parent)?;
    let result = run_scenario(scratch.path(), owner, bazel, jobs, mode);
    let cleanup = scratch.remove();
    finish_run(mode, result, cleanup, io::stdout().lock())
}

fn finish_run(
    mode: Mode,
    result: Result<()>,
    cleanup: Result<()>,
    mut output: impl io::Write,
) -> Result<()> {
    match (result, cleanup) {
        (Ok(()), result) | (result, Ok(())) => result,
        (Err(error), Err(cleanup)) => Err(format!("{error}; {cleanup}")),
    }?;
    if mode == Mode::LiveRecovery {
        writeln!(
            output,
            "Verified the build and all 24 assigned copies on one Linux host."
        )
        .map_err(|err| format!("write recovery summary: {err}"))?;
    }
    Ok(())
}

pub(super) fn executable(path: &Path) -> Result<PathBuf> {
    let path = path
        .canonicalize()
        .map_err(|e| format!("{}: {e}", path.display()))?;
    let metadata = path
        .metadata()
        .map_err(|e| format!("{}: {e}", path.display()))?;
    if !metadata.is_file() || metadata.permissions().mode() & 0o111 == 0 {
        return Err(format!("{} is not an executable file", path.display()));
    }
    Ok(path)
}

pub(super) fn standalone_bazel(path: &Path) -> Result<PathBuf> {
    let executable = executable(path)?;
    // A Bazelisk alias can download on --version. Require the installed
    // standalone binary and refuse the usual launcher paths before spawn.
    let launcher = [path, executable.as_path()]
        .iter()
        .filter_map(|path| path.file_name())
        .any(|part| {
            let name = part.to_string_lossy().to_ascii_lowercase();
            name == "bazelisk" || name.starts_with("bazelisk-") || name == "bazelisk.exe"
        });
    if launcher || read_prefix(&executable, 2)? == b"#!" {
        return Err(format!(
            "{} is a launcher; pass the installed standalone Bazel binary",
            path.display()
        ));
    }
    Ok(executable)
}

pub(crate) struct Scratch {
    path: PathBuf,
    directory: File,
}

impl Scratch {
    pub(crate) fn new(parent: &Path) -> Result<Self> {
        let parent = parent
            .canonicalize()
            .map_err(|e| format!("{}: {e}", parent.display()))?;
        static NEXT: AtomicU64 = AtomicU64::new(0);
        for _ in 0..64 {
            let id = NEXT.fetch_add(1, Ordering::Relaxed);
            let path = parent.join(format!("forge-bazel-evidence-{}-{id}", std::process::id()));
            match DirBuilder::new().mode(0o700).create(&path) {
                Ok(()) => {
                    let directory = File::open(&path).map_err(|e| {
                        let _ = fs::remove_dir(&path);
                        format!("{}: {e}", path.display())
                    })?;
                    return Ok(Self { path, directory });
                }
                Err(e) if e.kind() == ErrorKind::AlreadyExists => continue,
                Err(e) => return Err(format!("{}: {e}", path.display())),
            }
        }
        Err(format!(
            "{}: could not allocate a private scratch directory",
            parent.display()
        ))
    }

    pub(crate) fn path(&self) -> &Path {
        &self.path
    }

    pub(super) fn remove(self) -> Result<()> {
        self.clean()
            .map_err(|e| format!("clean {}: {e}", self.path.display()))
    }

    fn clean(&self) -> io::Result<()> {
        if !self.still_owned()? {
            return Ok(());
        }
        match fs::remove_dir_all(&self.path) {
            Err(error) if error.kind() == ErrorKind::PermissionDenied => {
                // A killed Bazel sandbox can leave read-only directories in the private tree.
                if self.still_owned()? {
                    make_directories_removable(&self.path)?;
                    fs::remove_dir_all(&self.path)?;
                }
                Ok(())
            }
            Err(error) if error.kind() == ErrorKind::NotFound => Ok(()),
            result => result,
        }
    }

    fn still_owned(&self) -> io::Result<bool> {
        // Keep the original inode pinned until cleanup. The canonical parent
        // and private scratch are trusted local paths, quiescent after shutdown.
        let original = self.directory.metadata()?;
        match fs::symlink_metadata(&self.path) {
            Ok(current)
                if current.is_dir()
                    && current.dev() == original.dev()
                    && current.ino() == original.ino() =>
            {
                Ok(true)
            }
            Ok(_) => Err(io::Error::other("scratch directory was replaced")),
            Err(error) if error.kind() == ErrorKind::NotFound => Ok(false),
            Err(error) => Err(error),
        }
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = self.clean();
    }
}

fn make_directories_removable(path: &Path) -> io::Result<()> {
    let metadata = fs::symlink_metadata(path)?;
    if metadata.is_dir() {
        let mode = metadata.permissions().mode();
        if mode & 0o700 != 0o700 {
            fs::set_permissions(path, fs::Permissions::from_mode(mode | 0o700))?;
        }
        for child in fs::read_dir(path)? {
            let child = child?;
            if child.file_type()?.is_dir() {
                make_directories_removable(&child.path())?;
            }
        }
    }
    Ok(())
}

pub(crate) fn command(program: &Path, root: &Path) -> Command {
    let mut command = Command::new(program);
    command
        .env_clear()
        .env("PATH", "/usr/bin:/bin")
        .env("LC_ALL", "C")
        .env("HOME", root.join("home"))
        .env("TMPDIR", root.join("tmp"))
        .current_dir(root);
    command
}

fn run_scenario(root: &Path, owner: &Path, bazel: &Path, jobs: u8, mode: Mode) -> Result<()> {
    let root = &root
        .canonicalize()
        .map_err(|e| format!("{}: {e}", root.display()))?;
    for name in ["home", "tmp"] {
        fs::create_dir(root.join(name)).map_err(|e| format!("create {name}: {e}"))?;
    }
    if matches!(mode, Mode::TreeOutputs | Mode::TreeShards) {
        crate::tree_fixture::fixture(root).map_err(|error| error.to_string())?;
    } else {
        evidence::create_fixture(root)?;
    }

    check_bazel_version(bazel, root)?;

    match mode {
        Mode::Standalone => standalone(root, owner, bazel, jobs),
        #[cfg(target_os = "linux")]
        Mode::Cluster | Mode::RollingRestart => {
            crate::rolling::run(root, owner, bazel, jobs, mode == Mode::RollingRestart)
        }
        #[cfg(target_os = "linux")]
        Mode::WeightedGrowth => crate::expansion::run(root, owner, bazel, jobs),
        #[cfg(target_os = "linux")]
        Mode::LiveGrowth => crate::expansion::run_live(root, owner, bazel, jobs),
        #[cfg(target_os = "linux")]
        Mode::LiveRecovery => crate::recovery::run(root, owner, bazel, jobs),
        #[cfg(target_os = "linux")]
        Mode::Rebuild => crate::replacement::run(root, owner, bazel, jobs),
        #[cfg(target_os = "linux")]
        Mode::TreeOutputs | Mode::TreeShards => {
            crate::tree_runner::run(root, owner, bazel, jobs, mode == Mode::TreeShards)
        }
        #[cfg(not(target_os = "linux"))]
        _ => Err(LINUX_REPLAYS.into()),
    }
}

pub(super) fn check_bazel_version(bazel: &Path, root: &Path) -> Result<()> {
    check_bazel_version_while(bazel, root, || Ok(()))
}

pub(super) fn check_bazel_version_while(
    bazel: &Path,
    root: &Path,
    mut check: impl FnMut() -> Result<()>,
) -> Result<()> {
    check()?;
    let version_log = root.join("bazel-version.log");
    let version_errors = root.join("bazel-version.stderr");
    let mut version = command(bazel, root);
    version.arg("--version");
    Process::start(
        version,
        "Bazel version check",
        &version_log,
        Some(&version_errors),
    )?
    .finish(STARTUP_TIMEOUT, &mut check)?;
    check()?;
    let actual = read_prefix(&version_log, 64)?;
    if actual.strip_suffix(b"\n") != Some(b"bazel 7.6.1") {
        return Err(process::with_log(
            format!(
                "expected Bazel 7.6.1, got {:?}",
                String::from_utf8_lossy(&actual)
            ),
            &version_errors,
        ));
    }
    Ok(())
}

fn standalone(root: &Path, owner: &Path, bazel: &Path, jobs: u8) -> Result<()> {
    let store = root.join("store");
    DirBuilder::new()
        .mode(0o700)
        .create(&store)
        .map_err(|error| format!("{}: {error}", store.display()))?;
    let owner_stdout = root.join("owner-address.log");
    let owner_log = root.join("owner.log");
    let mut owner_command = command(owner, root);
    owner_command.arg(store).arg("0");
    let mut owner = Process::start(
        owner_command,
        "forge-service",
        &owner_stdout,
        Some(&owner_log),
    )?;
    let result: Result<()> = (|| {
        let address = wait_for_address(&mut owner, &owner_stdout, STARTUP_TIMEOUT)?;
        let replay = Replay::new(root, bazel, address, jobs);
        let mut check_owner = || owner.require_running();
        replay.build("cold", false, BUNDLES, &mut check_owner)?;
        replay.build("warm", false, &[], &mut check_owner)?;
        replay.build("extended", true, INDEXES, &mut check_owner)?;
        replay.build("extended-warm", true, &[], &mut check_owner)?;
        replay.edit("admin", "// admin v2\n")?;
        replay.build("leaf", true, LEAF, &mut check_owner)?;
        replay.edit("shared", "// shared changed\n")?;
        replay.build("shared", true, SHARED, &mut check_owner)?;
        replay.build("warm-latest", true, &[], &mut check_owner)?;
        Ok(())
    })();
    let result = result.map_err(|error| process::with_log(error, &owner_log));
    let cleanup = owner.stop();
    match (result, cleanup) {
        (Ok(()), result) | (result, Ok(())) => result,
        (Err(error), Err(cleanup)) => Err(format!("{error}; {cleanup}")),
    }
}

fn read_prefix(path: &Path, limit: u64) -> Result<Vec<u8>> {
    let mut output = Vec::new();
    File::open(path)
        .and_then(|file| file.take(limit).read_to_end(&mut output))
        .map_err(|e| format!("{}: {e}", path.display()))?;
    Ok(output)
}

fn wait_for_address(owner: &mut Process, stdout: &Path, timeout: Duration) -> Result<SocketAddrV4> {
    let deadline = Instant::now() + timeout;
    loop {
        owner.require_running()?;
        let bytes = read_prefix(stdout, ADDRESS_LIMIT + 1)?;
        if bytes.len() as u64 > ADDRESS_LIMIT || bytes.contains(&b'\n') {
            return parse_address(&bytes);
        }
        if Instant::now() >= deadline {
            return Err(format!("forge-service startup timed out after {timeout:?}"));
        }
        process::pause(deadline);
    }
}

fn parse_address(bytes: &[u8]) -> Result<SocketAddrV4> {
    if bytes.len() as u64 <= ADDRESS_LIMIT
        && let Some(line) = bytes.strip_suffix(b"\n")
        && let Ok(line) = std::str::from_utf8(line)
        && let Ok(address) = line.parse::<SocketAddrV4>()
        && address.ip() == &Ipv4Addr::LOCALHOST
        && address.port() != 0
    {
        return Ok(address);
    }
    Err(format!(
        "invalid forge-service startup address {:?}",
        String::from_utf8_lossy(bytes)
    ))
}

pub(crate) struct Replay<'a> {
    root: &'a Path,
    bazel: &'a Path,
    address: Option<SocketAddrV4>,
    jobs: u8,
}

impl<'a> Replay<'a> {
    pub(crate) fn new(root: &'a Path, bazel: &'a Path, address: SocketAddrV4, jobs: u8) -> Self {
        Self {
            root,
            bazel,
            address: Some(address),
            jobs,
        }
    }

    #[cfg(any(target_os = "linux", test))]
    pub(crate) fn local(root: &'a Path, bazel: &'a Path, jobs: u8) -> Self {
        Self {
            root,
            bazel,
            address: None,
            jobs,
        }
    }

    pub(crate) fn build(
        &self,
        phase: &str,
        index: bool,
        misses: &[&str],
        check_owner: impl FnMut() -> Result<()>,
    ) -> Result<Report> {
        let flags = if index {
            &["--output_groups=+source_index"][..]
        } else {
            &[]
        };
        let misses: Vec<_> = misses.iter().map(|miss| (*miss).to_owned()).collect();
        self.build_checked(phase, flags, check_owner, || {
            evidence::verify(self.root, phase, index, &misses)
        })
        .inspect(|report| crate::print_report(phase, report))
    }

    #[cfg(any(target_os = "linux", test))]
    pub(crate) fn build_tree(
        &self,
        phase: &str,
        check_owner: impl FnMut() -> Result<()>,
    ) -> Result<Report> {
        self.build_checked(phase, self.tree_flags(phase), check_owner, || {
            crate::tree_fixture::verify(self.root, phase)
        })
        .inspect(|report| crate::print_report(phase, report))
    }

    #[cfg(any(target_os = "linux", test))]
    fn tree_flags(&self, phase: &str) -> &'static [&'static str] {
        if self.address.is_none() {
            &[]
        } else if matches!(phase, "warm" | "reopen") {
            &[
                "--noremote_cache_compression",
                "--noremote_upload_local_results",
            ]
        } else {
            &["--noremote_cache_compression"]
        }
    }

    /// Keep a read-only replay from repopulating a missing result.
    #[cfg(target_os = "linux")]
    pub(super) fn recovery_build(
        &self,
        phase: &str,
        expected_local: &[&str],
        check: impl FnMut() -> Result<()>,
    ) -> Result<Report> {
        let mut flags = vec![
            "--output_groups=+source_index",
            "--noremote_cache_compression",
        ];
        if expected_local.is_empty() {
            flags.push("--noremote_upload_local_results");
        }
        let misses = expected_local
            .iter()
            .map(|s| s.to_string())
            .collect::<Vec<_>>();
        self.build_checked(phase, &flags, check, || {
            let log = evidence::read_file(&self.root.join(format!("{phase}.log")), 1 << 20)?;
            let log = std::str::from_utf8(&log).map_err(|_| "invalid Bazel console output")?;
            if log.lines().any(|line| {
                let text = line.to_ascii_lowercase();
                text.contains("error:")
                    || (text.contains("warning:")
                        && ["cache", "rpc", "upload", "remote"]
                            .iter()
                            .any(|word| text.contains(word)))
            }) {
                return Err("Bazel reported a remote cache problem".into());
            }
            evidence::verify(self.root, phase, true, &misses)
        })
    }

    fn build_command(&self, phase: &str, flags: &[&str]) -> Result<Command> {
        let base = self.root.join(phase);
        let log = self.root.join(format!("{phase}.json"));
        require_absent(&base)?;
        require_absent(&log)?;

        let mut command = command(self.bazel, self.root);
        command
            .current_dir(self.root.join("fixture"))
            .args([
                "--ignore_all_rc_files",
                "--batch",
                "--host_jvm_args=-Xmx512m",
            ])
            .arg(path_flag("--output_user_root=", &self.root.join("user")))
            .arg(path_flag("--output_base=", &base))
            .args([
                "build",
                "--noenable_bzlmod",
                "--repository_disable_download",
                "--noshow_progress",
                "--color=no",
                "--noexperimental_remote_cache_async",
                "--remote_download_outputs=all",
            ])
            .arg(format!("--jobs={}", self.jobs))
            .arg(path_flag("--execution_log_json_file=", &log));
        if let Some(address) = self.address {
            command.arg(format!("--remote_cache=grpc://{address}"));
            if self.jobs == 1 {
                command.arg("--remote_max_connections=1");
            }
        }
        command.args(flags).arg("//:all");
        Ok(command)
    }

    fn build_checked(
        &self,
        phase: &str,
        flags: &[&str],
        mut check_owner: impl FnMut() -> Result<()>,
        verify: impl FnOnce() -> Result<Report>,
    ) -> Result<Report> {
        let command = self.build_command(phase, flags)?;
        let output = self.root.join(format!("{phase}.log"));
        let name = format!("{phase} Bazel build");
        Process::start(command, &name, &output, None)?.finish(BUILD_TIMEOUT, &mut check_owner)?;
        let report = verify().map_err(|e| process::with_log(format!("{phase}: {e}"), &output))?;
        check_owner().map_err(|error| process::with_log(format!("{phase}: {error}"), &output))?;

        Ok(report)
    }

    pub(crate) fn edit(&self, name: &str, bytes: &str) -> Result<()> {
        let path = self.root.join("fixture").join(format!("{name}.js"));
        fs::write(&path, bytes).map_err(|e| format!("{}: {e}", path.display()))
    }
}

pub(super) fn path_flag(name: &str, path: &Path) -> std::ffi::OsString {
    let mut flag = std::ffi::OsString::from(name);
    flag.push(path);
    flag
}

fn require_absent(path: &Path) -> Result<()> {
    match fs::symlink_metadata(path) {
        Ok(_) => Err(format!("refusing to reuse {}", path.display())),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(()),
        Err(e) => Err(format!("{}: {e}", path.display())),
    }
}

#[cfg(test)]
#[path = "runner_tests.rs"]
mod tests;
