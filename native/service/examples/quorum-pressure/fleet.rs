//! Bounded child, capture and timeout handling for one pressure arm.
use crate::{
    evidence::Result,
    evidence_json,
    process::{Process, pause, with_log},
};
use serde_json::Value;
use std::{
    fs::File,
    io::Read,
    net::TcpListener,
    os::unix::process::ExitStatusExt,
    path::{Path, PathBuf},
    process::{Command, ExitStatus},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

pub(super) struct Fleet {
    root: PathBuf,
    cancelled: Arc<AtomicBool>,
    pub(super) deadline: Instant,
    active: Vec<(u16, Process)>,
}

impl Fleet {
    pub(super) fn new(root: PathBuf, cancelled: Arc<AtomicBool>, total: Duration) -> Self {
        Self {
            root,
            cancelled,
            deadline: Instant::now() + total,
            active: Vec::with_capacity(11),
        }
    }

    pub(super) fn stdout(&self, name: &str) -> Result<String> {
        read(&self.log(name, "out"), evidence_json::MAX_JSON)
    }

    pub(super) fn log(&self, name: &str, stream: &str) -> PathBuf {
        self.root.join(format!("{name}.{stream}"))
    }

    fn process(&self, name: &str, command: Command) -> Result<Process> {
        Process::start(
            command,
            name,
            &self.log(name, "out"),
            Some(&self.log(name, "err")),
        )
    }

    pub(super) fn check(&mut self, until: Instant) -> Result<()> {
        if self.cancelled.load(Ordering::Relaxed) {
            return Err(
                "interrupted; preserve all evidence and use a fresh root for another run".into(),
            );
        }
        if Instant::now() >= until.min(self.deadline) {
            return Err("phase or total deadline expired".into());
        }
        for (_, process) in &mut self.active {
            process.require_running()?;
        }
        Ok(())
    }

    pub(super) fn job(
        &mut self,
        name: &str,
        command: Command,
        timeout: Duration,
    ) -> Result<ExitStatus> {
        let until = (Instant::now() + timeout).min(self.deadline);
        self.check(until)?;
        let mut process = self.process(name, command)?;
        let observed = loop {
            match self.check(until).and_then(|()| process.poll()) {
                Ok(Some(status)) => break Ok(status),
                Ok(None) => pause(until),
                Err(error) => break Err(error),
            }
        };
        observed.map_err(|error| {
            let error = match process.stop() {
                Ok(()) => error,
                Err(cleanup) => format!("{error}; {cleanup}"),
            };
            with_log(format!("{name}: {error}"), &self.log(name, "err"))
        })
    }

    pub(super) fn require_success(
        &mut self,
        name: &str,
        command: Command,
        timeout: Duration,
    ) -> Result<()> {
        self.check(self.deadline)?;
        let timeout = timeout.min(self.deadline.saturating_duration_since(Instant::now()));
        self.process(name, command)?
            .finish(timeout, || self.check(self.deadline))
    }

    pub(super) fn report(
        &mut self,
        name: &str,
        command: Command,
        expected: i32,
        timeout: Duration,
    ) -> Result<Value> {
        let status = self.job(name, command, timeout)?;
        if status.code() != Some(expected) {
            return Err(with_log(
                format!("{name}: unexpected {status}"),
                &self.log(name, "err"),
            ));
        }
        parse(&self.stdout(name)?).map_err(|error| format!("{name}: {error}"))
    }

    pub(super) fn start(
        &mut self,
        port: u16,
        mut reservation: Vec<TcpListener>,
        name: &str,
        command: Command,
        ready: bool,
    ) -> Result<()> {
        let until = Instant::now() + Duration::from_secs(15);
        self.check(until)?;
        reservation.clear();
        let process = self.process(name, command)?;
        self.active.push((port, process));
        if ready {
            let path = self.log(name, "out");
            let expected = format!("127.0.0.1:{port}\n");
            loop {
                self.check(until)?;
                let line = read(&path, 128)?;
                if line == expected {
                    return Ok(());
                }
                if !expected.starts_with(&line) {
                    return Err(format!("{name}: unexpected readiness line"));
                }
                pause(until);
            }
        }
        Ok(())
    }

    pub(super) fn stop(&mut self, port: u16) -> Result<()> {
        let index = self
            .active
            .iter()
            .position(|(p, _)| *p == port)
            .ok_or_else(|| format!("no tracked child for port {port}"))?;
        let process = &mut self.active[index].1;
        process.stop()?;
        if process.poll()?.and_then(|s| s.signal()) != Some(9) {
            return Err(format!("port {port}: child did not stop by SIGKILL"));
        }
        self.active.remove(index);
        Ok(())
    }

    pub(super) fn cleanup(&mut self) -> Result<()> {
        let mut errors = Vec::new();
        for (port, mut process) in self.active.drain(..).rev() {
            if let Err(error) = process.stop() {
                errors.push(format!("port {port}: {error}"));
            }
        }
        if errors.is_empty() {
            Ok(())
        } else {
            Err(errors.join("; "))
        }
    }

    pub(super) fn wait(&mut self, duration: Duration) -> Result<()> {
        let until = Instant::now() + duration;
        while Instant::now() < until {
            self.check(self.deadline)?;
            pause(until);
        }
        Ok(())
    }
}

fn read(path: &Path, cap: usize) -> Result<String> {
    let mut data = String::new();
    File::open(path)
        .and_then(|file| file.take((cap + 1) as u64).read_to_string(&mut data))
        .map_err(|error| format!("{}: {error}", path.display()))?;
    if data.len() > cap {
        return Err(format!("capture too large: {}", path.display()));
    }
    Ok(data)
}

pub(super) fn parse(data: &str) -> Result<Value> {
    if !data.ends_with('\n') {
        return Err("unterminated JSON receipt".into());
    }
    evidence_json::parse(data).map_err(|error| error.to_string())
}
