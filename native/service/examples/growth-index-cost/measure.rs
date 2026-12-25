//! Measure and reap the direct growth child without waiting on an unbounded pipe.
use crate::Result;
use rustix::fs::{OFlags, fcntl_getfl, fcntl_setfl};
use serde_json::{Value, json};
use std::{
    cell::Cell,
    collections::BTreeMap,
    env, fs,
    io::{self, Read},
    os::unix::fs::DirBuilderExt,
    path::PathBuf,
    process::{Child, Command, Stdio},
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

const POLL: Duration = Duration::from_millis(2);
const OUTPUT_LIMIT: usize = 8192;

pub(super) struct Scratch {
    pub path: PathBuf,
    preserve: Cell<bool>,
}

impl Scratch {
    pub fn new() -> Result<Self> {
        let nonce = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
        let path = env::temp_dir()
            .canonicalize()?
            .join(format!("forge-growth-index-{}-{nonce}", std::process::id()));
        fs::DirBuilder::new().mode(0o700).create(&path)?;
        Ok(Self {
            path,
            preserve: Cell::new(false),
        })
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        if self.preserve.get() {
            eprintln!(
                "growth child did not reap, preserving {}",
                self.path.display()
            );
        } else if let Err(error) = fs::remove_dir_all(&self.path) {
            eprintln!("failed to remove growth scratch: {error}");
        }
    }
}

struct Running<'a> {
    child: Child,
    scratch: &'a Scratch,
    reaped: bool,
}

impl Drop for Running<'_> {
    fn drop(&mut self) {
        if self.reaped {
            return;
        }
        let _ = self.child.kill();
        let until = Instant::now() + Duration::from_millis(500);
        while Instant::now() < until {
            match self.child.try_wait() {
                Ok(Some(_)) => return,
                Ok(None) => thread::sleep(POLL),
                Err(_) => break,
            }
        }
        self.scratch.preserve.set(true);
    }
}

fn drain(pipe: &mut impl Read, output: &mut Vec<u8>) -> io::Result<()> {
    let mut bytes = [0; 4096];
    loop {
        match pipe.read(&mut bytes) {
            Ok(0) => return Ok(()),
            Ok(n) if output.len() + n <= OUTPUT_LIMIT => output.extend_from_slice(&bytes[..n]),
            Ok(_) => return Err(io::Error::other("growth command output exceeds 8 KiB")),
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => return Ok(()),
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(error),
        }
    }
}

fn field(text: &str, key: &str) -> Option<u64> {
    text.lines()
        .find_map(|line| line.strip_prefix(key))?
        .split_whitespace()
        .next()?
        .parse()
        .ok()
}

pub(super) fn run(
    mut command: Command,
    scratch: &Scratch,
    deadline: Instant,
) -> Result<(String, Value)> {
    let start = Instant::now();
    let until = deadline.min(start + Duration::from_secs(30));
    let mut run = Running {
        child: command
            .current_dir(&scratch.path)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()?,
        scratch,
        reaped: false,
    };
    let mut out = run.child.stdout.take().unwrap();
    let mut err = run.child.stderr.take().unwrap();
    fcntl_setfl(&out, fcntl_getfl(&out)? | OFlags::NONBLOCK)?;
    fcntl_setfl(&err, fcntl_getfl(&err)? | OFlags::NONBLOCK)?;
    let proc = PathBuf::from(format!("/proc/{}", run.child.id()));
    let (stat_path, status_path) = (proc.join("stat"), proc.join("status"));
    let (mut stdout, mut stderr) = (Vec::new(), Vec::new());
    let mut hwm = None;
    let mut samples = 0u64;
    let (elapsed, process_stat) = loop {
        crate::check_deadline(until)?;
        drain(&mut out, &mut stdout)?;
        drain(&mut err, &mut stderr)?;
        let stat = fs::read_to_string(&stat_path)?;
        let (_, fields) = stat.rsplit_once(')').ok_or("invalid /proc stat")?;
        if fields.split_whitespace().next() == Some("Z") {
            break (start.elapsed(), stat);
        }
        let status = fs::read_to_string(&status_path)?;
        if let Some(sample) = field(&status, "VmHWM:").filter(|&n| n > 0) {
            hwm = hwm.max(Some(sample));
            samples += 1;
        }
        thread::sleep(POLL);
    };
    // Read the final accounting before reaping so the PID cannot be reused.
    let (_, fields) = process_stat
        .rsplit_once(')')
        .ok_or("invalid final /proc stat")?;
    let mut ticks = fields.split_whitespace().skip(11);
    let user: u64 = ticks.next().ok_or("missing user ticks")?.parse()?;
    let system: u64 = ticks.next().ok_or("missing system ticks")?.parse()?;
    let io = fs::read_to_string(proc.join("io"))?;
    let counters = [
        "rchar",
        "wchar",
        "syscr",
        "syscw",
        "read_bytes",
        "write_bytes",
        "cancelled_write_bytes",
    ]
    .into_iter()
    .map(|name| {
        field(&io, &format!("{name}:"))
            .map(|n| (name, n))
            .ok_or_else(|| format!("missing /proc I/O field {name}"))
    })
    .collect::<std::result::Result<BTreeMap<_, _>, _>>()?;
    let status = run.child.try_wait()?.ok_or("zombie did not reap")?;
    run.reaped = true;
    drain(&mut out, &mut stdout)?;
    drain(&mut err, &mut stderr)?;
    if !status.success() {
        return Err(format!(
            "growth exited {status}: {}",
            String::from_utf8_lossy(&stderr)
        )
        .into());
    }
    Ok((
        String::from_utf8(stdout)?,
        json!({
            "elapsed_ns": elapsed.as_nanos(), "user_ticks": user, "system_ticks": system,
            "io": counters, "max_observed_hwm_kib": hwm, "hwm_samples": samples,
        }),
    ))
}
