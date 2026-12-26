//! Lifecycle ownership and the existing bounded child readiness protocol.
use super::{Result, RootLease, STARTUP_LIMIT, Settings, recovery};
use rustix::{
    fs::{OFlags, fcntl_getfl, fcntl_setfl},
    process::{Pid, Signal, getpid, kill_process},
};
use std::{
    future::Future,
    io::{self, Read},
    net::SocketAddrV4,
    os::fd::AsFd,
    os::unix::process::{CommandExt, ExitStatusExt},
    path::{Path, PathBuf},
    process::{Child, Command, ExitStatus, Stdio},
    time::Duration,
};
use tokio::{
    signal::unix::{self, SignalKind},
    time::{Instant, sleep},
};

const POLL: Duration = Duration::from_millis(20);
const LEASE_CHECK: Duration = Duration::from_secs(1);
const DRAIN: Duration = Duration::from_secs(32);
const REAP: Duration = Duration::from_secs(2);
const MAX_READY: usize = 128;
const STDERR_TAIL: usize = 2048;
const STDERR_READS: usize = 4;

// Nonblocking mode belongs to the open file description. A redirected
// output can share it with the caller, so restore it even on cancellation.
pub(crate) struct Nonblocking<F: AsFd> {
    output: F,
    original: OFlags,
}

impl<F: AsFd> Nonblocking<F> {
    pub(crate) fn new(output: F) -> io::Result<Self> {
        let original = fcntl_getfl(&output)?;
        fcntl_setfl(&output, original | OFlags::NONBLOCK)?;
        Ok(Self { output, original })
    }

    pub(crate) fn write(&self, data: &[u8]) -> rustix::io::Result<usize> {
        rustix::io::write(&self.output, data)
    }
}

impl<F: AsFd> Drop for Nonblocking<F> {
    fn drop(&mut self) {
        let _ = fcntl_setfl(&self.output, self.original);
    }
}

pub(crate) struct Signals {
    terminate: unix::Signal,
    interrupt: unix::Signal,
}

impl Signals {
    pub(crate) fn install() -> io::Result<Self> {
        Ok(Self {
            terminate: unix::signal(SignalKind::terminate())?,
            interrupt: unix::signal(SignalKind::interrupt())?,
        })
    }

    pub(crate) async fn wait(&mut self) {
        tokio::select! {
            _ = self.terminate.recv() => {}
            _ = self.interrupt.recv() => {}
        }
    }
}

#[derive(Clone, Copy)]
pub(super) enum ChildRole {
    Owner,
    Replacement([u8; 32]),
    Router,
    Health,
}

impl ChildRole {
    fn name(self) -> &'static str {
        match self {
            Self::Owner | Self::Replacement(_) => "owner",
            Self::Router => "router",
            Self::Health => "health",
        }
    }
}

struct Process {
    role: ChildRole,
    port: u16,
    child: Child,
    stderr: Vec<u8>,
    term_sent: bool,
}

impl Process {
    fn accepts_shutdown(&self, status: ExitStatus, allow_early_term: bool) -> bool {
        // The readiness pipe is taken only after a valid announcement.
        // A replacement can still be here when the monitor is cancelled.
        let early_replacement =
            matches!(self.role, ChildRole::Replacement(_)) && self.child.stdout.is_some();
        status.success()
            || ((allow_early_term || early_replacement)
                && self.term_sent
                && status.signal() == Some(Signal::TERM.as_raw()))
    }

    fn exited(&mut self) -> Result<Option<ExitStatus>> {
        self.drain_stderr()?;
        let exit = self.child.try_wait().map_err(|error| self.error(error))?;
        if exit.is_some() {
            self.drain_stderr()?;
        }
        Ok(exit)
    }

    fn drain_stderr(&mut self) -> Result<()> {
        let mut buffer = [0; 1024];
        for _ in 0..STDERR_READS {
            let Some(pipe) = self.child.stderr.as_mut() else {
                break;
            };
            match pipe.read(&mut buffer) {
                Ok(0) => {
                    self.child.stderr.take();
                }
                Ok(count) => {
                    let discard = (self.stderr.len() + count).saturating_sub(STDERR_TAIL);
                    self.stderr.drain(..discard);
                    self.stderr.extend_from_slice(&buffer[..count]);
                }
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => break,
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(error) => {
                    self.child.stderr.take();
                    return Err(self.error(error));
                }
            }
        }
        Ok(())
    }

    fn error(&self, error: impl std::fmt::Display) -> Box<dyn std::error::Error> {
        let mut message = format!(
            "local-cluster {} port {}: {error}",
            self.role.name(),
            self.port
        );
        let log = String::from_utf8_lossy(&self.stderr);
        if !log.trim().is_empty() {
            message.push('\n');
            message.push_str(log.trim_end());
        }
        message.into()
    }
}

impl Drop for Process {
    fn drop(&mut self) {
        if !matches!(self.child.try_wait(), Ok(Some(_))) {
            let _ = self.child.kill();
        }
    }
}

pub(super) struct Group {
    executable: PathBuf,
    // Only this supervisor spawns processes. The owner group remains
    // running until all router connections have drained or the router exits.
    owners: Vec<Process>,
    router: Vec<Process>,
    probe: Vec<Process>,
    recovery: Vec<recovery::Owner>,
}

impl Group {
    pub(super) fn new(executable: PathBuf) -> Self {
        Self {
            executable,
            owners: Vec::with_capacity(3),
            router: Vec::with_capacity(1),
            probe: Vec::with_capacity(1),
            recovery: Vec::new(),
        }
    }

    pub(super) fn launch(
        &mut self,
        role: ChildRole,
        dir: &Path,
        port: u16,
        settings: &Settings,
        reopen: bool,
        triple: Option<&str>,
    ) -> Result<()> {
        let mut command = Command::new(&self.executable);
        // Terminal SIGINT reaches the launcher only. Children receive
        // explicit SIGTERM in router-first drain order.
        command
            .process_group(0)
            .env_clear()
            .args([
                "local-cluster-child",
                &getpid().as_raw_nonzero().to_string(),
                role.name(),
            ])
            .arg(dir)
            .stdin(Stdio::null())
            .stderr(Stdio::piped());
        let slot = match role {
            ChildRole::Health => {
                command.stdout(Stdio::null());
                &mut self.probe
            }
            ChildRole::Owner | ChildRole::Replacement(_) | ChildRole::Router => {
                command
                    .arg(port.to_string())
                    .stdout(Stdio::piped())
                    .envs(settings.common.iter().map(|(k, v)| (k, v)))
                    .env(
                        "FORGE_REQUIRE_EXISTING_STORE",
                        if reopen { "1" } else { "0" },
                    );
                match role {
                    ChildRole::Router => {
                        if let Some(directory) = &settings.scratch_lease {
                            // The router never reads stdin. Convey the open
                            // file description without exposing it to owners.
                            command.stdin(Stdio::from(directory.try_clone()?));
                        }
                        command
                            .arg(triple.expect("router group"))
                            .envs(settings.router.iter().map(|(k, v)| (k, v)));
                        &mut self.router
                    }
                    _ => {
                        if let ChildRole::Replacement(id) = role {
                            command
                                .arg(crate::incoming::member_header(&id).to_str()?)
                                .arg(recovery::expected(&self.recovery, port)?);
                        }
                        command.envs(settings.owner.iter().map(|(k, v)| (k, v)));
                        &mut self.owners
                    }
                }
            }
        };
        let child = command.spawn().map_err(|error| {
            format!(
                "cannot start local-cluster {} on port {port}: {error}",
                role.name()
            )
        })?;
        // Register before any further fallible setup.
        slot.push(Process {
            role,
            port,
            child,
            stderr: Vec::new(),
            term_sent: false,
        });
        let child = &mut slot.last_mut().unwrap().child;
        let stderr = child.stderr.take().expect("child diagnostic pipe");
        fcntl_setfl(&stderr, fcntl_getfl(&stderr)? | OFlags::NONBLOCK)?;
        child.stderr = Some(stderr);
        if let Some(stdout) = child.stdout.as_ref() {
            fcntl_setfl(stdout, fcntl_getfl(stdout)? | OFlags::NONBLOCK)?;
        }
        Ok(())
    }

    fn serving(&mut self) -> impl Iterator<Item = &mut Process> {
        self.owners.iter_mut().chain(&mut self.router)
    }

    fn take_exited(&mut self) -> Result<Option<(Process, ExitStatus)>> {
        for children in [&mut self.router, &mut self.owners] {
            for index in 0..children.len() {
                if let Some(status) = children[index].exited()? {
                    return Ok(Some((children.remove(index), status)));
                }
            }
        }
        Ok(None)
    }

    fn check_running(&mut self) -> Result<()> {
        if let Some((child, status)) = self.take_exited()? {
            return Err(child.error(format!("exited unexpectedly ({status})")));
        }
        Ok(())
    }

    pub(super) fn enable_recovery(
        &mut self,
        root: &Path,
        ports: [u16; 3],
        large: bool,
    ) -> Result<()> {
        self.recovery = recovery::capture(root, ports, large)?;
        Ok(())
    }

    pub(super) fn pinned_owner(&self, port: u16) -> Result<ChildRole> {
        Ok(ChildRole::Replacement(
            recovery::original(&self.recovery, port)?.id,
        ))
    }

    pub(super) async fn monitor(
        &mut self,
        settings: &Settings,
        lease: &super::RootLease,
    ) -> Result<()> {
        let mut missing = None;
        let mut next_check = Instant::now() + LEASE_CHECK;
        loop {
            if Instant::now() >= next_check {
                lease.check()?;
                next_check = Instant::now() + LEASE_CHECK;
            }
            if let Some((child, status)) = self.take_exited()? {
                if !settings.restart_owner
                    || self.recovery.is_empty()
                    || missing.is_some()
                    || matches!(child.role, ChildRole::Router)
                {
                    return Err(child.error(format!("exited unexpectedly ({status})")));
                }
                report(format_args!("owner port {} exited ({status})", child.port));
                missing = Some((child.port, Instant::now()));
            }
            if let Some((port, due)) = missing
                && Instant::now() >= due
            {
                self.check_running()?;
                lease.check()?;
                let attempt = while_leased(lease, self.reopen(port, settings)).await?;
                lease.check()?;
                match attempt {
                    Ok(()) => {
                        report(format_args!("owner port {port} reopened"));
                        missing = None;
                    }
                    Err(error) => {
                        // The surviving router and two owners are still a
                        // valid write quorum. Never bootstrap a new store.
                        self.retire_replacement(port).await?;
                        if self.owners.len() != 2 || self.router.len() != 1 {
                            return Err(error);
                        }
                        self.check_running()?;
                        report(format_args!("owner port {port} restart failed: {error}"));
                        report(format_args!("owner remains offline, retry in 60 seconds"));
                        missing = Some((port, Instant::now() + recovery::RESTART_INTERVAL));
                    }
                }
            }
            sleep(POLL).await;
        }
    }

    async fn reopen(&mut self, port: u16, settings: &Settings) -> Result<()> {
        let (dir, id) = recovery::restart(&mut self.recovery, port, Instant::now())?;
        self.launch(ChildRole::Replacement(id), &dir, port, settings, true, None)?;
        tokio::time::timeout(STARTUP_LIMIT, self.ready(port, None))
            .await
            .map_err(|_| "owner restart deadline exceeded")??;
        Ok(())
    }

    async fn retire_replacement(&mut self, port: u16) -> Result<()> {
        // A failed readiness read may leave a process live. Keep it in the
        // group across awaits so a shutdown signal still owns its cleanup.
        let Some(index) = self.owners.iter().position(|p| p.port == port) else {
            return Ok(());
        };
        let proc = &mut self.owners[index];
        if proc.child.try_wait()?.is_none() {
            proc.child.kill()?;
            let deadline = Instant::now() + REAP;
            while proc.child.try_wait()?.is_none() {
                if Instant::now() >= deadline {
                    return Err(proc.error("failed to reap replacement owner"));
                }
                sleep(POLL).await;
            }
        }
        self.owners.remove(index);
        Ok(())
    }

    pub(super) async fn ready(&mut self, port: u16, inventory: Option<u16>) -> Result<String> {
        let mut line = [0; MAX_READY + 1];
        let mut used = 0;
        loop {
            self.check_running()?;
            let child = self
                .serving()
                .find(|child| child.port == port)
                .expect("registered port");
            let stream = child.child.stdout.as_mut().expect("serving readiness pipe");
            match stream.read(&mut line[used..]) {
                Ok(0) => return Err(child.error("closed readiness pipe")),
                Ok(count) => {
                    used += count;
                    if let Some(end) = line[..used].iter().position(|&byte| byte == b'\n') {
                        let line = std::str::from_utf8(&line[..end])?;
                        validate_ready(line, port, inventory)
                            .map_err(|error| child.error(error))?;
                        // The service emits exactly one serving readiness line.
                        child.child.stdout.take();
                        return Ok(line.to_owned());
                    }
                    if used > MAX_READY {
                        return Err(child.error("readiness line too long"));
                    }
                }
                Err(error)
                    if matches!(
                        error.kind(),
                        io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
                    ) => {}
                Err(error) => return Err(child.error(error)),
            }
            sleep(POLL).await;
        }
    }

    pub(super) async fn announce(&mut self, line: &str, lease: &super::RootLease) -> Result<()> {
        // A full supervisor-owned pipe must not prevent signal handling.
        let output = Nonblocking::new(io::stdout())?;
        let notice = format!("{line}\n");
        let mut rest = notice.as_bytes();
        while !rest.is_empty() {
            self.check_running()?;
            // A full output pipe can defer the actual readiness handoff.
            lease.check()?;
            match output.write(rest) {
                Ok(0) => return Err(io::Error::from(io::ErrorKind::WriteZero).into()),
                Ok(count) => rest = &rest[count..],
                Err(rustix::io::Errno::AGAIN | rustix::io::Errno::INTR) => sleep(POLL).await,
                Err(error) => return Err(error.into()),
            }
        }
        Ok(())
    }

    pub(super) async fn health(&mut self) -> Result<()> {
        loop {
            self.check_running()?;
            let probe = self.probe.last_mut().expect("registered health probe");
            if let Some(status) = probe.exited()? {
                let result = if status.success() {
                    Ok(())
                } else {
                    Err(probe.error(format!(
                        "requires all committed owner identities ({status})"
                    )))
                };
                self.probe.clear();
                return result;
            }
            sleep(POLL).await;
        }
    }

    pub(super) async fn stop(&mut self, cancelled_startup: bool) -> Result<()> {
        let probe = stop(&mut self.probe, &mut self.owners, true).await;
        let router = stop(&mut self.router, &mut self.owners, cancelled_startup).await;
        let owners = stop(&mut self.owners, &mut [], cancelled_startup).await;
        probe.and(router).and(owners)
    }
}

async fn while_leased<T>(lease: &RootLease, work: impl Future<Output = T>) -> Result<T> {
    let recheck = async {
        loop {
            sleep(LEASE_CHECK).await;
            lease.check()?;
        }
    };
    // Lease loss is a supervisor failure, even if the name is restored
    // before a later check. It must not enter the owner retry path.
    tokio::select! {
        biased;
        result = recheck => result,
        result = work => Ok(result),
    }
}

fn report(message: std::fmt::Arguments<'_>) {
    if let Ok(stderr) = Nonblocking::new(io::stderr()) {
        let line = format!("local-cluster: {message}\n");
        let _ = stderr.write(line.as_bytes());
    }
}

fn validate_ready(line: &str, port: u16, inventory: Option<u16>) -> Result<()> {
    let (addr, observed) = line
        .split_once(" inventory=")
        .map_or((line, None), |(addr, rest)| (addr, Some(rest)));
    let addr: SocketAddrV4 = addr.parse()?;
    if *addr.ip() != std::net::Ipv4Addr::LOCALHOST || addr.port() != port {
        return Err("readiness announced the wrong loopback listener".into());
    }
    match (inventory, observed) {
        (None, None) => Ok(()),
        (Some(port), Some(value)) => {
            let actual: SocketAddrV4 = value.parse()?;
            if *actual.ip() != std::net::Ipv4Addr::LOCALHOST
                || actual.port() == 0
                || (port != 0 && actual.port() != port)
            {
                return Err("readiness announced the wrong inventory listener".into());
            }
            Ok(())
        }
        _ => Err("unexpected inventory readiness".into()),
    }
}

async fn stop(
    children: &mut Vec<Process>,
    serving: &mut [Process],
    allow_early_term: bool,
) -> Result<()> {
    let mut failure = None;
    for child in &mut *children {
        let signalled = match child.exited() {
            Ok(None) => match kill_process(Pid::from_child(&child.child), Signal::TERM) {
                Ok(()) => {
                    child.term_sent = true;
                    Ok(())
                }
                Err(rustix::io::Errno::SRCH) => Ok(()),
                Err(error) => Err(child.error(error)),
            },
            Ok(Some(_)) => Ok(()),
            Err(error) => Err(error),
        };
        if let Err(error) = signalled {
            failure.get_or_insert(error);
        }
    }

    let mut deadline = Instant::now() + DRAIN;
    let mut forced = false;
    while !children.is_empty() {
        // Router shutdown can still need owners to finish live requests.
        for owner in &mut *serving {
            if let Err(error) = owner.drain_stderr() {
                failure.get_or_insert(error);
            }
        }
        children.retain_mut(|child| match child.exited() {
            Ok(None) => true,
            Ok(Some(status)) => {
                if !child.accepts_shutdown(status, allow_early_term) {
                    failure.get_or_insert_with(|| child.error(format!("shutdown exited {status}")));
                }
                false
            }
            Err(error) => {
                failure.get_or_insert(error);
                true
            }
        });
        if children.is_empty() {
            break;
        }
        if Instant::now() >= deadline {
            if forced {
                return Err("could not reap local-cluster children before the deadline".into());
            }
            for child in &mut *children {
                let _ = child.child.kill();
                failure.get_or_insert_with(|| child.error("shutdown deadline exceeded"));
            }
            forced = true;
            deadline = Instant::now() + REAP;
        }
        sleep(POLL).await;
    }
    failure.map_or(Ok(()), Err)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cas_dir::Dir;
    use std::{fs, future::poll_fn, task::Poll};
    use tokio::time::timeout;

    fn pending_replacement() -> Process {
        // Keep stdin open and stdout empty so readiness cannot arrive.
        let child = Command::new("/bin/cat")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let stdout = child.stdout.as_ref().unwrap();
        fcntl_setfl(stdout, fcntl_getfl(stdout).unwrap() | OFlags::NONBLOCK).unwrap();
        Process {
            role: ChildRole::Replacement([1; 32]),
            port: 9092,
            child,
            stderr: Vec::new(),
            term_sent: false,
        }
    }

    #[tokio::test]
    async fn lost_lease_interrupts_pending_replacement_without_losing_child() {
        let scratch = Dir::new();
        let dir = scratch.0.join("root");
        let lease = super::super::open_root(&dir, super::super::RootPolicy::OpenOrCreate).unwrap();
        let mut group = Group::new(PathBuf::new());
        group.owners.push(pending_replacement());
        let (started, result) = {
            let wait = while_leased(&lease, group.ready(9092, None));
            tokio::pin!(wait);
            let first = poll_fn(|cx| Poll::Ready(Future::poll(wait.as_mut(), cx))).await;
            fs::rename(&dir, scratch.0.join("displaced")).unwrap();
            let pending = first.is_pending();
            let result = match first {
                Poll::Pending => timeout(Duration::from_secs(5), wait.as_mut()).await,
                Poll::Ready(result) => Ok(result),
            };
            (pending, result)
        };
        let still_registered = group.owners.len();
        timeout(Duration::from_secs(5), group.stop(false))
            .await
            .unwrap()
            .expect("shutdown sent TERM to the still-starting replacement");
        assert!(started, "root loss must occur during readiness");
        assert_eq!(still_registered, 1);
        assert!(group.owners.is_empty(), "replacement was not reaped");
        let error = result.unwrap().unwrap_err();
        assert!(
            error.to_string().contains("local-cluster root changed"),
            "{error}"
        );
    }

    #[tokio::test]
    async fn early_replacement_exit_requires_our_term_and_an_open_readiness_pipe() {
        let mut child = pending_replacement();
        let term = ExitStatus::from_raw(Signal::TERM.as_raw());
        assert!(!child.accepts_shutdown(term, false));
        child.term_sent = true;
        assert!(child.accepts_shutdown(term, false));
        assert!(!child.accepts_shutdown(ExitStatus::from_raw(Signal::KILL.as_raw()), false));
        assert!(!child.accepts_shutdown(ExitStatus::from_raw(7 << 8), false));
        // Simulate successful readiness before initiating shutdown.
        child.child.stdout.take();
        assert!(!child.accepts_shutdown(term, false));
        child.term_sent = false;
        let mut children = vec![child];
        let error = timeout(Duration::from_secs(5), stop(&mut children, &mut [], false))
            .await
            .unwrap()
            .unwrap_err();
        assert!(children.is_empty(), "replacement was not reaped");
        assert!(error.to_string().contains("shutdown exited"), "{error}");
    }

    #[test]
    fn readiness_binds_to_the_requested_listeners() {
        assert!(validate_ready("127.0.0.1:9092", 9092, None).is_ok());
        let with_inventory = "127.0.0.1:9092 inventory=127.0.0.1:9120";
        assert!(validate_ready(with_inventory, 9092, Some(0)).is_ok());
        assert!(validate_ready(with_inventory, 9092, Some(9120)).is_ok());
        assert!(validate_ready(with_inventory, 9092, Some(9121)).is_err());
        assert!(validate_ready(with_inventory, 9092, None).is_err());
        assert!(validate_ready("127.0.0.1:9092", 9092, Some(0)).is_err());
        assert!(validate_ready("0.0.0.0:9092", 9092, None).is_err());
    }
}
