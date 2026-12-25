//! Observe sustained segment growth across one supervised prefill command.
use crate::{
    cost::Phase,
    process::{POLL, Process},
};
use serde_json::Value;
use std::{fs, io, path::Path, process::Command, time::Duration};
use tokio::time::{Instant, sleep_until};

const COST_INTERVAL: Duration = Duration::from_millis(100);

pub struct CopyWindow {
    pub started: Instant,
    pub ended: Instant,
    pub initial_bytes: u64,
    pub first: (Instant, u64),
    pub last: (Instant, u64),
    pub report: String,
    pub resumed: bool,
    pub cost: Value,
}

struct Progress {
    initial: u64,
    first: Option<(Instant, u64)>,
    last: Option<(Instant, u64)>,
}

impl Progress {
    fn new(initial: u64) -> Self {
        Self {
            initial,
            first: None,
            last: None,
        }
    }

    fn observe(&mut self, time: Instant, len: u64) -> io::Result<()> {
        let prior = self.last.map_or(self.initial, |(_, bytes)| bytes);
        if len < prior {
            return Err(io::Error::other("staging segment shrank during prefill"));
        }
        if len > prior {
            let observation = (time, len);
            self.first.get_or_insert(observation);
            self.last = Some(observation);
        }
        Ok(())
    }

    fn sustained(&self) -> Option<((Instant, u64), (Instant, u64))> {
        let first = self.first?;
        let last = self.last?;
        (last.0 > first.0 && last.1 > first.1).then_some((first, last))
    }
}

fn segment_bytes(path: &Path) -> io::Result<u64> {
    match fs::symlink_metadata(path) {
        Ok(metadata) if metadata.is_file() => Ok(metadata.len()),
        Ok(_) => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "expected a staging segment file",
        )),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(0),
        Err(error) => Err(error),
    }
}

pub async fn run(
    command: &mut Command,
    root: &std::sync::Arc<impl AsRef<Path> + Send + Sync + 'static>,
    segment: &Path,
    authority_pid: u32,
    owner_pids: &[u32],
    limit: Duration,
) -> io::Result<CopyWindow> {
    let initial_bytes = segment_bytes(segment)?;
    let mut progress = Progress::new(initial_bytes);
    let started = Instant::now();
    let deadline = started
        .checked_add(limit)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "invalid prefill deadline"))?;
    let mut phase = Phase::begin(authority_pid, owner_pids, None)?;
    if Instant::now() >= deadline {
        return Err(io::Error::new(
            io::ErrorKind::TimedOut,
            "prefill deadline expired",
        ));
    }
    let mut child = Process::start_in(command, root)?;
    phase.start_growth(child.pid())?;
    let mut next_sample = Instant::now() + COST_INTERVAL;
    while Instant::now() < deadline {
        let len = segment_bytes(segment)?;
        let observed = Instant::now();
        let status = if phase.growth_may_have_exited() {
            // Leave a known live child alone so its eventual zombie remains
            // available to sample. An unreadable procfs state still falls
            // back to try_wait so a failed observer cannot hide the exit.
            phase.capture_growth_exit();
            child.poll()?
        } else {
            child.drain_output()?;
            None
        };
        if let Some(status) = status {
            let ended = Instant::now();
            let report = child.report(status)?.trim().to_owned();
            let (first, last) = progress.sustained().ok_or_else(|| {
                io::Error::other(format!(
                    "no sustained stage progress above {initial_bytes} bytes: {report}"
                ))
            })?;
            if len < last.1 {
                return Err(io::Error::other(
                    "staging segment shrank before prefill exit",
                ));
            }
            return Ok(CopyWindow {
                started,
                ended,
                initial_bytes,
                first,
                last,
                resumed: child.resumed(),
                report,
                cost: phase.finish(),
            });
        }
        progress.observe(observed, len)?;
        if observed >= next_sample {
            phase.sample();
            next_sample = Instant::now() + COST_INTERVAL;
        }
        sleep_until(deadline.min(observed + POLL)).await;
    }
    Err(io::Error::new(
        io::ErrorKind::TimedOut,
        "prefill deadline expired",
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn restarted_prefill_counts_two_growth_points_above_existing_bytes() {
        let at = Instant::now();
        let mut progress = Progress::new(100);
        progress.observe(at, 100).unwrap();
        let first = at + POLL;
        progress.observe(first, 120).unwrap();
        progress.observe(first + POLL, 120).unwrap();
        assert_eq!(progress.sustained(), None);
        let last = first + POLL * 2;
        progress.observe(last, 145).unwrap();
        assert_eq!(progress.sustained(), Some(((first, 120), (last, 145))));
        assert!(progress.observe(last + POLL, 144).is_err());
    }
}
