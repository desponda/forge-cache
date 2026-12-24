//! CLI coverage for advisory prefill under simultaneous owner outages.
#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

use forge_service::store::Store;
use sha2::{Digest as _, Sha256};
use std::{
    collections::BTreeMap,
    env, fs,
    io::{self, Read},
    net::{Ipv4Addr, SocketAddrV4, TcpListener},
    os::{
        fd::OwnedFd,
        unix::{fs::DirBuilderExt, net::UnixStream, process::ExitStatusExt},
    },
    path::{Path, PathBuf},
    process::{Child, Command, ExitStatus, Stdio},
    rc::Rc,
    thread,
    time::{Duration, Instant},
};

const MAX_BYTES: u64 = 16 << 20;
const MAX_ROWS: u64 = 1024;
const LOG_LIMIT: usize = 4096;
const DEADLINE: Duration = Duration::from_secs(15);
const POLL: Duration = Duration::from_millis(10);

// The 1:1 -> 1:1:2 route vectors place these in old groups 0 and 1
// respectively, and both move to group 2. Keep only one source copy each.
const BETA: &[u8] = b"beta";
const SOUTH: &[u8] = b"south";
const DEFER_ZERO: &str = "prefill deferred group=0 member=0";
const DEFER_ONE: &str = "prefill deferred group=1 member=0";

#[test]
fn invalid_defer_values_fail_before_opening_stages() {
    let root = Root::new();
    let authority = root.dir("unused-authority");
    let targets = root.stages("invalid");
    for (value, diagnostic) in [
        ("2", "prefill defer must be 0 or 1"),
        ("-1", "InvalidDigit"),
        ("", "Empty"),
        ("true", "InvalidDigit"),
    ] {
        // All arguments are otherwise valid. The authority is intentionally
        // uninitialized so entering placement setup cannot pass this check.
        let result = prefill(&root, &authority, "1,2,3", &targets, "32", value);
        result.failure(diagnostic, &[]);
        for path in &targets {
            assert!(fs::read_dir(path).unwrap().next().is_none(), "{value:?}");
        }
    }
}

#[test]
fn prefill_defers_one_per_group_and_resumes_with_both_still_offline() {
    let root = Root::new();
    let authority = root.dir("authority");
    let paths: [_; 6] = std::array::from_fn(|i| root.dir(&format!("owner-{i}")));
    store(&paths[1]).put(key(BETA), BETA).unwrap();
    store(&paths[4]).put(key(SOUTH), SOUTH).unwrap();

    let mut owners = paths
        .each_ref()
        .map(|path| Some(owner(&root, path, 0, true)));
    let ports = owners.each_ref().map(|process| process.as_ref().unwrap().1);
    let mut router = root.command();
    router
        .arg("cluster")
        .arg(&authority)
        .arg("0")
        .args([triple(&ports[..3]), triple(&ports[3..])]);
    let mut router = Process::spawn(&root, router);
    router.ready();

    // Hold the proposed target ports so they remain distinct from all
    // source ports. Prefill opens the target stores directly.
    let reserve: [_; 3] =
        std::array::from_fn(|_| TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap());
    let proposed = triple(&reserve.each_ref().map(|s| s.local_addr().unwrap().port()));

    owners[0].take().unwrap().0.stop();
    owners[1].take().unwrap().0.stop();
    let rejected = root.stages("two-offline");
    prefill(&root, &authority, &proposed, &rejected, "32", "1")
        .failure("code: Unavailable", &[DEFER_ZERO]);
    verify_stages(&rejected, &[]);

    let (survivor, port) = owner(&root, &paths[1], ports[1], true);
    owners[1] = Some((survivor, port));
    owners[3].take().unwrap().0.stop();

    let complete = root.stages("complete");
    prefill(&root, &authority, &proposed, &complete, "32", "1").report(
        2,
        9,
        false,
        &[DEFER_ZERO, DEFER_ONE],
    );
    verify_stages(&complete, &[BETA, SOUTH]);

    let resumed = root.stages("resumed");
    prefill(&root, &authority, &proposed, &resumed, "1", "1").report(1, 4, true, &[DEFER_ZERO]);
    verify_stages(&resumed, &[BETA]);
    // A replay from the beginning would defer group 0 again. Its absence
    // distinguishes cursor resume from just skipping the already staged key.
    prefill(&root, &authority, &proposed, &resumed, "32", "1").report(1, 5, false, &[DEFER_ONE]);
    verify_stages(&resumed, &[BETA, SOUTH]);
    prefill(&root, &authority, &proposed, &resumed, "32", "1").report(
        0,
        0,
        false,
        &[DEFER_ZERO, DEFER_ONE],
    );
    verify_stages(&resumed, &[BETA, SOUTH]);

    let strict = root.stages("strict");
    prefill(&root, &authority, &proposed, &strict, "32", "0").failure("code: Unavailable", &[]);
    verify_stages(&strict, &[]);

    // Preserve owner 0's identity and port, but omit its migration service.
    // The still-offline owner in group 1 cannot explain this early failure.
    let (disabled, port) = owner(&root, &paths[0], ports[0], false);
    owners[0] = Some((disabled, port));
    let rejected = root.stages("disabled-inventory");
    prefill(&root, &authority, &proposed, &rejected, "32", "1").failure("code: Unimplemented", &[]);
    verify_stages(&rejected, &[]);

    router.stop();
    for (owner, _) in owners.into_iter().flatten() {
        owner.stop();
    }
}

fn key(payload: &[u8]) -> [u8; 32] {
    Sha256::digest(payload).into()
}

fn store(path: &Path) -> Store {
    Store::open(path, MAX_BYTES, MAX_ROWS, MAX_ROWS).unwrap()
}

fn verify_stages(paths: &[PathBuf; 3], copied: &[&[u8]]) {
    for path in paths {
        let db = store(path);
        for payload in [BETA, SOUTH] {
            let expected = copied.contains(&payload).then_some(payload);
            let data = db.get(key(payload), payload.len() as u64).unwrap();
            assert_eq!(data.as_deref(), expected, "{path:?}");
        }
    }
}

fn triple(ports: &[u16]) -> String {
    let [a, b, c] = ports else {
        panic!("expected a triple")
    };
    format!("{a},{b},{c}")
}

fn owner(root: &Rc<Root>, path: &Path, port: u16, inventory: bool) -> (Process, u16) {
    let mut command = root.command();
    command.arg(path).arg(port.to_string());
    if inventory {
        command.env("FORGE_PREFILL_SOURCE", "1");
    }
    let mut child = Process::spawn(root, command);
    let actual = child.ready();
    assert!(port == 0 || port == actual);
    (child, actual)
}

fn prefill(
    root: &Rc<Root>,
    authority: &Path,
    proposed: &str,
    targets: &[PathBuf; 3],
    budget: &str,
    defer: &str,
) -> Output {
    let mut command = root.command();
    command
        .arg("prefill")
        .arg(authority)
        .args(["2", proposed, budget])
        .args(targets)
        .env("FORGE_PREFILL_DEFER", defer);
    Process::spawn(root, command).finish()
}

#[derive(Debug)]
struct Output {
    status: ExitStatus,
    stdout: String,
    stderr: String,
}

impl Output {
    fn deferrals(&self, expected: &[&str]) {
        let actual: Vec<_> = self
            .stderr
            .lines()
            .filter(|line| line.starts_with("prefill deferred "))
            .collect();
        assert_eq!(actual, expected, "{self:?}");
    }

    fn failure(&self, diagnostic: &str, expected: &[&str]) {
        assert_eq!(self.status.code(), Some(1), "{self:?}");
        assert!(self.stderr.contains(diagnostic), "{self:?}");
        assert!(self.stdout.is_empty(), "{self:?}");
        self.deferrals(expected);
    }

    fn report(&self, copied: u32, bytes: u32, exhausted: bool, deferred: &[&str]) {
        assert!(self.status.success(), "{self:?}");
        self.deferrals(deferred);
        let mut fields = BTreeMap::new();
        for word in self.stdout.split_whitespace() {
            let (name, value) = word.split_once('=').expect("prefill summary field");
            assert!(fields.insert(name, value).is_none(), "{self:?}");
        }
        assert_eq!(fields["copied"].parse::<u32>().unwrap(), copied, "{self:?}");
        assert_eq!(
            fields["logical_bytes"].parse::<u32>().unwrap(),
            bytes,
            "{self:?}"
        );
        assert_eq!(
            fields["budget_exhausted"].parse::<bool>().unwrap(),
            exhausted,
            "{self:?}"
        );
        assert_eq!(
            fields["deferred_sources"].parse::<usize>().unwrap(),
            deferred.len(),
            "{self:?}"
        );
    }
}

struct Root {
    path: PathBuf,
    deadline: Instant,
    preserve: std::cell::Cell<bool>,
}

impl Root {
    fn new() -> Rc<Self> {
        let temp = env::temp_dir().canonicalize().unwrap();
        for attempt in 0..32 {
            let path = temp.join(format!(
                "forge-prefill-policy-{}-{attempt}",
                std::process::id()
            ));
            match fs::DirBuilder::new().mode(0o700).create(&path) {
                Ok(()) => {
                    return Rc::new(Self {
                        path,
                        deadline: Instant::now() + Duration::from_secs(90),
                        preserve: std::cell::Cell::new(false),
                    });
                }
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => continue,
                Err(error) => panic!("private fixture directory: {error}"),
            }
        }
        panic!("could not reserve a private fixture directory")
    }

    fn dir(&self, name: &str) -> PathBuf {
        let path = self.path.join(name);
        fs::DirBuilder::new().mode(0o700).create(&path).unwrap();
        path
    }

    fn stages(&self, label: &str) -> [PathBuf; 3] {
        std::array::from_fn(|i| self.dir(&format!("{label}-{i}")))
    }

    fn command(&self) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
        command
            .current_dir(&self.path)
            .env_clear()
            .env("FORGE_MAX_BYTES", MAX_BYTES.to_string())
            .env("FORGE_MAX_OBJECTS", MAX_ROWS.to_string())
            .env("FORGE_MAX_PARTS", MAX_ROWS.to_string());
        command
    }
}

impl Drop for Root {
    fn drop(&mut self) {
        if self.preserve.get() {
            eprintln!("prefill fixture retained at {}", self.path.display());
        } else if let Err(error) = fs::remove_dir_all(&self.path) {
            eprintln!("prefill fixture cleanup failed: {error}");
        }
    }
}

// Socket pairs allow nonblocking reads and explicit log caps with no
// background reader threads or subprocess output files.
struct Capture {
    reader: UnixStream,
    bytes: Vec<u8>,
}

impl Capture {
    fn new() -> (Self, Stdio) {
        let (reader, writer) = UnixStream::pair().unwrap();
        reader.set_nonblocking(true).unwrap();
        (
            Self {
                reader,
                bytes: Vec::new(),
            },
            OwnedFd::from(writer).into(),
        )
    }

    fn collect(&mut self) {
        let mut chunk = [0; 1024];
        loop {
            match self.reader.read(&mut chunk) {
                Ok(0) => return,
                Ok(n) => {
                    assert!(
                        n <= LOG_LIMIT - self.bytes.len(),
                        "child output exceeded fixture bound"
                    );
                    self.bytes.extend_from_slice(&chunk[..n]);
                }
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => return,
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(error) => panic!("capture child output: {error}"),
            }
        }
    }

    fn text(&self) -> String {
        String::from_utf8_lossy(&self.bytes).into_owned()
    }
}

struct Process {
    child: Child,
    root: Rc<Root>,
    out: Capture,
    err: Capture,
}

impl Process {
    fn spawn(root: &Rc<Root>, mut command: Command) -> Self {
        let (out, stdout) = Capture::new();
        let (err, stderr) = Capture::new();
        let child = command
            .stdin(Stdio::null())
            .stdout(stdout)
            .stderr(stderr)
            .spawn()
            .unwrap();
        Self {
            child,
            root: root.clone(),
            out,
            err,
        }
    }

    fn deadline(&self) -> Instant {
        (Instant::now() + DEADLINE).min(self.root.deadline)
    }

    fn poll(&mut self) -> Option<ExitStatus> {
        let status = self.child.try_wait().unwrap();
        self.out.collect();
        self.err.collect();
        status
    }

    fn ready(&mut self) -> u16 {
        let until = self.deadline();
        loop {
            assert_eq!(self.poll(), None, "service exited: {}", self.err.text());
            if let Some(end) = self.out.bytes.iter().position(|&byte| byte == b'\n') {
                let address: SocketAddrV4 = std::str::from_utf8(&self.out.bytes[..end])
                    .unwrap()
                    .parse()
                    .unwrap();
                assert_eq!(*address.ip(), Ipv4Addr::LOCALHOST);
                assert_ne!(address.port(), 0);
                return address.port();
            }
            assert!(
                Instant::now() < until,
                "service startup timed out: {}",
                self.err.text()
            );
            thread::sleep(POLL);
        }
    }

    fn finish(mut self) -> Output {
        let until = self.deadline();
        loop {
            if let Some(status) = self.poll() {
                return Output {
                    status,
                    stdout: self.out.text(),
                    stderr: self.err.text(),
                };
            }
            assert!(
                Instant::now() < until,
                "child exit timed out: {}",
                self.err.text()
            );
            thread::sleep(POLL);
        }
    }

    fn stop(mut self) {
        self.child.kill().unwrap();
        let output = self.finish();
        assert_eq!(output.status.signal(), Some(9), "{output:?}");
    }
}

impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let until = Instant::now() + Duration::from_millis(250);
        loop {
            match self.child.try_wait() {
                Ok(Some(_)) => return,
                Ok(None) if Instant::now() < until => thread::sleep(POLL),
                _ => {
                    self.root.preserve.set(true);
                    return;
                }
            }
        }
    }
}
