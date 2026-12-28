//! Two local catalog routers accepting directly from one inherited listener.
mod process;
mod scratch;

use super::{Config, Policy, Role, bootstrap, policy, serve_config};
use crate::local_cluster::{Nonblocking, Signals};
use process::{Worker, report};
use rustix::{
    fs::{FileType, OFlags, fcntl_getfl, fstat},
    io::{FdFlags, fcntl_setfd},
    process::{Pid, Signal, getppid, set_parent_process_death_signal},
};
use scratch::Scratch;
use sha2::{Digest, Sha256};
use std::{
    error::Error,
    ffi::OsString,
    io,
    net::{Ipv4Addr, SocketAddrV4, TcpListener},
    os::fd::AsFd,
    path::{Path, PathBuf},
    time::Duration,
};
use tokio::time::{Instant, sleep, timeout};

type Result<T> = std::result::Result<T, Box<dyn Error>>;

type Failure = (usize, Box<dyn Error>);

const STARTUP: Duration = Duration::from_secs(30);
const POLL: Duration = Duration::from_millis(25);
const STABLE: Duration = Duration::from_secs(30);
const DRAIN: Duration = Duration::from_secs(32);
const REAP: Duration = Duration::from_secs(2);
const SPOOL_SETTING: &str = "FORGE_CLUSTER_SPOOL_DIR";
const ACK_POLICY: &str = "quorum-pool requires explicit FORGE_MIRROR_ACKS=2 or 3";
const BACKOFF_MS: [u64; 4] = [250, 500, 1000, 2000];

struct Settings {
    env: Vec<(OsString, OsString)>,
    inventory: bool,
    scratch: Option<PathBuf>,
}

impl Settings {
    fn parse(vars: impl IntoIterator<Item = (OsString, OsString)>) -> Result<Self> {
        let mut settings = Self {
            env: Vec::new(),
            inventory: false,
            scratch: None,
        };
        let mut explicit_acks = false;
        for (key, value) in vars {
            if !key.as_encoded_bytes().starts_with(b"FORGE_") {
                continue;
            }
            match key.to_str() {
                Some(SPOOL_SETTING) => {
                    if !Path::new(&value).is_absolute() || settings.scratch.is_some() {
                        return Err("quorum-pool requires one absolute scratch directory".into());
                    }
                    settings.scratch = Some(PathBuf::from(value));
                    // The supervisor gives each child just its assigned subdirectory.
                    continue;
                }
                Some("FORGE_MIRROR_ACKS") => {
                    if explicit_acks || (value != "2" && value != "3") {
                        return Err(ACK_POLICY.into());
                    }
                    // Forward the exact choice even when it matches the router
                    // default. Every new worker repeats this check after exec.
                    explicit_acks = true;
                }
                // Validate the list here as well as in each worker's policy.
                Some("FORGE_NEAR_OWNER_IDS") => {
                    super::nearby::Owners::parse(Some(&value))?;
                }
                Some("FORGE_LARGE_ACTION_ACKS") => {
                    super::action_acks(&value)?;
                }
                Some(crate::LARGE_REPAIR_VERIFY) => {
                    super::large_repair_verify(&value)?;
                }
                Some("FORGE_LOCAL_VERIFY") if value == "0" || value == "1" => {}
                Some("FORGE_LOCAL_VERIFY") => {
                    return Err("FORGE_LOCAL_VERIFY must be 0 or 1".into());
                }
                Some("FORGE_INVENTORY_PORT") if value == "0" => settings.inventory = true,
                Some("FORGE_INVENTORY_PORT") => {
                    return Err("quorum-pool requires FORGE_INVENTORY_PORT=0 or unset".into());
                }
                Some(
                    "FORGE_FRONTEND_RAM_BYTES"
                    | "FORGE_FRONTEND_RAM_ADMISSION"
                    | "FORGE_FRONTEND_RAM_COALESCE",
                ) => {}
                _ => {
                    return Err(
                        format!("{} is unsupported by quorum-pool", key.to_string_lossy()).into(),
                    );
                }
            }
            settings.env.push((key, value));
        }
        if !explicit_acks {
            return Err(ACK_POLICY.into());
        }
        Ok(settings)
    }

    fn scratch_path(&self, large: bool) -> Result<Option<&Path>> {
        match (large, self.scratch.as_deref()) {
            (false, None) => Ok(None),
            (false, Some(_)) => Err("standard quorum-pool cannot use a scratch directory".into()),
            (true, None) => Err("large quorum-pool requires FORGE_CLUSTER_SPOOL_DIR".into()),
            (true, Some(path)) => Ok(Some(path)),
        }
    }
}

fn address(port: &str) -> Result<SocketAddrV4> {
    let port = port
        .parse()
        .ok()
        .filter(|&port| port != 0)
        .ok_or("quorum-pool requires a nonzero u16 port")?;
    Ok(SocketAddrV4::new(Ipv4Addr::LOCALHOST, port))
}

fn config(path: &Path, addr: SocketAddrV4) -> Result<(Config, String, Policy)> {
    let policy = policy(Role::Router)?;
    let config = bootstrap(path, &policy)?;
    config.validate(addr.port())?;
    // Bootstrap checks the immutable ACK policy and large catalogs require
    // two copies. Keep the three-ack pool local and on the original ledger.
    if !config.two_copy && (config.striped || !policy.serving) {
        return Err("FORGE_MIRROR_ACKS=3 requires a standard local quorum-pool".into());
    }
    #[cfg(feature = "guest-lab")]
    crate::guest::validate_catalog(config.endpoints, &config.groups)?;
    // Decode and re-encode the bounded canonical bootstrap before pinning.
    // The child uses that same decoded value for membership and CONFIG checks.
    let pin = format!("{:x}", Sha256::digest(config.encode()?));
    Ok((config, pin, policy))
}

struct Launch {
    executable: PathBuf,
    file: PathBuf,
    pin: String,
    addr: SocketAddrV4,
    inode: u64,
    listener: TcpListener,
    settings: Settings,
    scratch: Option<Scratch>,
}

pub(crate) async fn run(file: &str, port: &str) -> Result<()> {
    let addr = address(port)?;
    let settings = Settings::parse(std::env::vars_os())?;
    // Apply the normal RAM parser before creating a listener or spawning.
    drop(super::super::super::ram::Cache::from_env(
        settings.inventory,
    )?);
    let mut signals = Signals::install()?;
    let file = std::path::absolute(file)?;
    if file.to_str().is_none() {
        return Err("quorum-pool bootstrap path must be UTF-8".into());
    }
    let (config, pin, _) = config(&file, addr)?;
    let scratch = settings
        .scratch_path(config.members.large)?
        .map(|path| Scratch::open(path, &file))
        .transpose()?;
    let listener = TcpListener::bind(addr)?;
    listener.set_nonblocking(true)?;
    let launch = Launch {
        executable: std::env::current_exe()?,
        file,
        pin,
        addr,
        inode: fstat(&listener)?.st_ino,
        listener,
        settings,
        scratch,
    };
    let mut pool = Pool::default();
    let outcome = tokio::select! {
        biased;
        () = signals.wait() => Ok(()),
        result = pool.serve(&launch) => result,
    };
    // Only the workers can still hold the listener during graceful drain.
    let Launch {
        listener, scratch, ..
    } = launch;
    drop(listener);
    let stopped = pool.stop().await;
    // Hold the parent flock and slot inode pins until worker cleanup finishes.
    drop(scratch);
    match (outcome, stopped) {
        (Err(error), Err(cleanup)) => Err(format!("{error}; worker cleanup: {cleanup}").into()),
        (outcome, stopped) => outcome.and(stopped),
    }
}

fn inherited(fd: &impl AsFd, addr: SocketAddrV4, inode: u64) -> Result<TcpListener> {
    let meta = fstat(fd)?;
    if FileType::from_raw_mode(meta.st_mode) != FileType::Socket
        || meta.st_ino != inode
        || !fcntl_getfl(fd)?.contains(OFlags::NONBLOCK)
    {
        return Err("invalid inherited quorum-pool listener".into());
    }
    let listener = TcpListener::from(fd.as_fd().try_clone_to_owned()?);
    if listener.local_addr()? != addr.into() {
        return Err("inherited quorum-pool listener has the wrong loopback endpoint".into());
    }
    Ok(listener)
}

pub(crate) async fn worker(
    parent: &str,
    file: &str,
    port: &str,
    inode: &str,
    pin: &str,
) -> Result<()> {
    let parent = Pid::from_raw(parent.parse()?).ok_or("invalid quorum-pool parent")?;
    set_parent_process_death_signal(Some(Signal::KILL))?;
    if getppid() != Some(parent) {
        return Err("quorum-pool supervisor disappeared".into());
    }
    let shutdown = crate::shutdown::Shutdown::install()?;
    let settings = Settings::parse(std::env::vars_os())?;
    let addr = address(port)?;
    let stdin = io::stdin();
    fcntl_setfd(&stdin, FdFlags::CLOEXEC)?;
    let listener = inherited(&stdin, addr, inode.parse()?)?;
    let (config, observed, policy) = config(Path::new(file), addr)?;
    let (bootstrap_pin, scratch_pin) = pin
        .split_once(':')
        .map_or((pin, None), |(base, scratch)| (base, Some(scratch)));
    if observed != bootstrap_pin {
        return Err("quorum-pool immutable bootstrap changed".into());
    }
    let spool = match (settings.scratch_path(config.members.large)?, scratch_pin) {
        (Some(path), Some(pin)) => Some(scratch::worker_lease(path, pin)?),
        (None, None) => None,
        _ => return Err("quorum-pool worker scratch identity does not match its profile".into()),
    };
    serve_config(
        config,
        policy,
        shutdown,
        tokio::net::TcpListener::from_std(listener)?,
        spool,
    )
    .await
}

pub(crate) fn fail(error: impl std::fmt::Display) -> ! {
    report(format_args!("{error}"));
    std::process::exit(1)
}

#[derive(Default)]
struct Pool {
    workers: [Option<Worker>; 2],
    retries: [usize; 2],
}

impl Pool {
    async fn serve(&mut self, launch: &Launch) -> Result<()> {
        for slot in 0..self.workers.len() {
            self.start(launch, slot)?;
        }
        timeout(STARTUP, async {
            self.wait_ready(launch).await?;
            let output = Nonblocking::new(io::stdout())?;
            let line = format!("{}\n", launch.addr);
            let mut bytes = line.as_bytes();
            while !bytes.is_empty() {
                self.poll(launch)?;
                match output.write(bytes) {
                    Ok(0) => return Err(io::Error::from(io::ErrorKind::WriteZero).into()),
                    Ok(n) => bytes = &bytes[n..],
                    Err(rustix::io::Errno::AGAIN | rustix::io::Errno::INTR) => sleep(POLL).await,
                    Err(err) => return Err(err.into()),
                }
            }
            Ok::<_, Box<dyn Error>>(())
        })
        .await
        .map_err(|_| "quorum-pool startup deadline exceeded")??;

        loop {
            for slot in 0..self.workers.len() {
                let worker = self.workers[slot].as_mut().expect("running worker");
                if let Err(error) = worker.poll(launch) {
                    self.replace(launch, slot, error).await?;
                }
            }
            sleep(POLL).await;
        }
    }

    fn start(&mut self, launch: &Launch, slot: usize) -> Result<()> {
        assert!(self.workers[slot].is_none());
        self.workers[slot] = Some(Worker::spawn(launch, slot)?);
        self.workers[slot].as_mut().unwrap().configure()
    }

    fn poll(&mut self, launch: &Launch) -> Result<bool> {
        let [Some(left), Some(right)] = &mut self.workers else {
            return Err("expected two quorum-pool workers".into());
        };
        left.poll(launch)?;
        right.poll(launch)?;
        let ready = left.is_ready() && right.is_ready();
        self.check_inventory()?;
        Ok(ready)
    }

    fn check_inventory(&self) -> Result<()> {
        let [Some(left), Some(right)] = &self.workers else {
            return Err("expected two quorum-pool workers".into());
        };
        if left.inventory().is_some() && left.inventory() == right.inventory() {
            return Err("quorum-pool workers share an inventory address".into());
        }
        Ok(())
    }

    async fn wait_ready(&mut self, launch: &Launch) -> Result<()> {
        while !self.poll(launch)? {
            sleep(POLL).await;
        }
        Ok(())
    }

    // The sibling can exit after the replacement begins serving but before
    // we consume its readiness record. Read both observations before deciding
    // which slot to restart. A failure belongs to the actual failed process.
    async fn wait_replacement(&mut self, launch: &Launch, slot: usize) -> Result<Option<Failure>> {
        let deadline = Instant::now() + STARTUP;
        let other = 1 - slot;
        loop {
            let sibling = self.workers[other]
                .as_mut()
                .expect("surviving worker")
                .poll(launch);
            let worker = self.workers[slot].as_mut().expect("replacement worker");
            let result = worker.poll(launch);
            if let Err(error) = sibling {
                // Without a proven serving peer, retain the double-loss stop.
                result?;
                if !worker.is_ready() {
                    return Err(error);
                }
                return Ok(Some((other, error)));
            }
            if let Err(error) = result {
                return Ok(Some((slot, error)));
            }
            if worker.is_ready() {
                return Ok(self.check_inventory().err().map(|error| (slot, error)));
            }
            if Instant::now() >= deadline {
                return Ok(Some((
                    slot,
                    format!("quorum-pool worker {slot} missed its restart deadline").into(),
                )));
            }
            tokio::time::sleep_until((Instant::now() + POLL).min(deadline)).await;
        }
    }

    async fn replace(
        &mut self,
        launch: &Launch,
        mut slot: usize,
        mut error: Box<dyn Error>,
    ) -> Result<()> {
        loop {
            let other = 1 - slot;
            report(format_args!("{error}"));
            if let Some(worker) = &mut self.workers[slot] {
                if worker.stable() {
                    self.retries[slot] = 0;
                }
                worker.kill_and_reap().await?;
            }
            self.workers[slot] = None;
            let Some(&delay) = BACKOFF_MS.get(self.retries[slot]) else {
                return Err(format!(
                    "quorum-pool worker {slot} exhausted its restart budget: {error}"
                )
                .into());
            };
            self.retries[slot] += 1;
            let resume = Instant::now() + Duration::from_millis(delay);
            loop {
                self.workers[other]
                    .as_mut()
                    .expect("surviving worker")
                    .poll(launch)?;
                if Instant::now() >= resume {
                    break;
                }
                sleep(POLL).await;
            }
            match self.start(launch, slot) {
                Ok(()) => match self.wait_replacement(launch, slot).await? {
                    None => return Ok(()),
                    Some(failure) => (slot, error) = failure,
                },
                Err(start_error) => {
                    self.workers[other]
                        .as_mut()
                        .expect("surviving worker")
                        .poll(launch)?;
                    error = start_error;
                }
            }
        }
    }

    async fn stop(&mut self) -> Result<()> {
        let mut failure = None;
        for worker in self.workers.iter_mut().flatten() {
            if let Err(error) = worker.terminate() {
                failure.get_or_insert(error);
            }
        }
        let start = Instant::now();
        let mut forced = false;
        loop {
            for slot in &mut self.workers {
                let Some(worker) = slot else { continue };
                match worker.reap() {
                    Ok(true) => *slot = None,
                    Ok(false) => {}
                    Err(error) => {
                        failure.get_or_insert(error);
                    }
                }
            }
            if self.workers.iter().all(Option::is_none) {
                return failure.map_or(Ok(()), Err);
            }
            if !forced && start.elapsed() >= DRAIN {
                for worker in self.workers.iter_mut().flatten() {
                    worker.kill();
                }
                failure
                    .get_or_insert_with(|| "quorum-pool worker shutdown deadline exceeded".into());
                forced = true;
            }
            if start.elapsed() >= DRAIN + REAP {
                return Err("could not reap quorum-pool workers before the deadline".into());
            }
            sleep(POLL).await;
        }
    }
}

#[cfg(test)]
mod tests;
