//! Bounded, caller-driven Linux procfs measurements for one workload phase.
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    fs::File,
    io::{self, Read},
    path::{Path, PathBuf},
};

const MAX_OWNERS: usize = 24;
const MAX_FILE: u64 = 16 << 10;
const IO: [&str; 7] = [
    "rchar",
    "wchar",
    "syscr",
    "syscw",
    "read_bytes",
    "write_bytes",
    "cancelled_write_bytes",
];

pub struct Phase {
    root: PathBuf,
    authority: Track,
    growth: Option<Track>,
    owners: Vec<Track>,
}

impl Phase {
    pub fn begin(authority: u32, owners: &[u32], growth: Option<u32>) -> io::Result<Self> {
        Self::at(Path::new("/proc"), authority, owners, growth)
    }

    fn at(root: &Path, authority: u32, owners: &[u32], growth: Option<u32>) -> io::Result<Self> {
        if owners.len() > MAX_OWNERS {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "at most 24 owner PIDs",
            ));
        }
        let mut pids = vec![authority];
        pids.extend_from_slice(owners);
        pids.extend(growth);
        pids.sort_unstable();
        if pids[0] == 0 || pids.windows(2).any(|w| w[0] == w[1]) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "expected distinct nonzero PIDs",
            ));
        }
        Ok(Self {
            root: root.to_owned(),
            authority: Track::new(root, authority, false),
            growth: growth.map(|pid| Track::new(root, pid, false)),
            owners: owners
                .iter()
                .map(|&pid| Track::new(root, pid, false))
                .collect(),
        })
    }

    /// Call immediately after spawning a direct child during this phase.
    /// The caller guarantees it was born in the phase. Its CPU and I/O start at zero.
    pub fn start_growth(&mut self, pid: u32) -> io::Result<()> {
        if pid == 0
            || self.growth.is_some()
            || self.authority.pid == pid
            || self.owners.iter().any(|owner| owner.pid == pid)
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid new growth PID",
            ));
        }
        self.growth = Some(Track::new(&self.root, pid, true));
        Ok(())
    }

    /// A live `/proc` state lets the supervisor drain output without reaping.
    /// If the state is unavailable, fall back to the normal child poll.
    pub fn growth_may_have_exited(&self) -> bool {
        self.growth.as_ref().is_none_or(|growth| {
            let path = self.root.join(growth.pid.to_string()).join("stat");
            read(&path)
                .ok()
                .and_then(|text| stat(&text))
                .is_none_or(|record| record.exited)
        })
    }

    /// Retain final growth CPU/I/O only when procfs still lists a matching
    /// zombie. Call before reaping. A live or missing process returns false.
    pub fn capture_growth_exit(&mut self) -> bool {
        let Some(growth) = &mut self.growth else {
            return false;
        };
        if growth.exit.is_some() {
            return true;
        }
        let point = Point::read(&self.root, growth.pid);
        if let Point::Present(record) = point
            && record.exited
            && growth.same(record)
        {
            growth.exit = Some(point);
            return true;
        }
        growth.observe(point);
        false
    }

    /// Sample RSS endpoints within the phase. The caller controls cadence.
    /// Only peak and counts are retained, so memory does not grow with samples.
    pub fn sample(&mut self) {
        for track in std::iter::once(&mut self.authority)
            .chain(&mut self.owners)
            .chain(&mut self.growth)
        {
            if track.exit.is_none() {
                track.observe(Point::read(&self.root, track.pid));
            }
        }
    }

    /// Take new end samples. A process missing at either boundary never
    /// borrows counters from an interior sample or an earlier phase.
    pub fn finish(self) -> Value {
        let root = &self.root;
        json!({
            "authority": self.authority.finish(root),
            "growth": self.growth.map(|growth| growth.finish(root)),
            "owners": self.owners.into_iter().map(|owner| owner.finish(root)).collect::<Vec<_>>(),
        })
    }
}

struct Track {
    pid: u32,
    start: Point,
    born: bool,
    exit: Option<Point>,
    peak: Option<u64>,
    rss_samples: u64,
    missing_samples: u64,
    unavailable_samples: u64,
    replaced_samples: u64,
}

impl Track {
    fn new(root: &Path, pid: u32, born: bool) -> Self {
        let start = Point::read(root, pid);
        let mut track = Self {
            pid,
            start,
            born,
            exit: None,
            peak: None,
            rss_samples: 0,
            missing_samples: 0,
            unavailable_samples: 0,
            replaced_samples: 0,
        };
        track.observe(start);
        track
    }

    fn same(&self, record: Record) -> bool {
        matches!(self.start, Point::Present(start) if start.birth == record.birth)
    }

    fn observe(&mut self, point: Point) {
        match point {
            Point::Present(record) if self.same(record) => {
                if let Some(rss) = record.rss {
                    self.peak = self.peak.max(Some(rss));
                    self.rss_samples = self.rss_samples.saturating_add(1);
                }
            }
            Point::Present(_) if matches!(self.start, Point::Present(_)) => {
                self.replaced_samples = self.replaced_samples.saturating_add(1);
            }
            Point::Missing => self.missing_samples = self.missing_samples.saturating_add(1),
            _ => self.unavailable_samples = self.unavailable_samples.saturating_add(1),
        }
    }

    fn finish(mut self, root: &Path) -> Value {
        let end = self.exit.unwrap_or_else(|| Point::read(root, self.pid));
        self.observe(end);
        let start = self.start.record();
        let last = end.record().filter(|record| self.same(*record));
        let metrics = start.zip(last);
        let cpu = metrics.and_then(|(a, b)| delta(if self.born { [0; 2] } else { a.cpu }, b.cpu));
        let io = metrics.and_then(|(a, b)| {
            let first = if self.born { Some([0; IO.len()]) } else { a.io }?;
            delta(first, b.io?)
        });
        let end_status = match end {
            Point::Present(_) if last.is_none() && start.is_some() => "replaced",
            _ => end.status(),
        };
        json!({
            "pid": self.pid, "start_state": if self.born { "born_in_phase" } else { self.start.status() },
            "first_observation_state": self.start.status(), "end_state": end_status,
            "cpu": cpu.map(|[user, system]| json!({"user_ticks": user, "system_ticks": system})),
            "io": io.map(|values| IO.into_iter().zip(values).collect::<BTreeMap<_,_>>()),
            "rss_start_kib": start.and_then(|r| r.rss).filter(|_| !self.born),
            "rss_end_kib": last.and_then(|r| r.rss), "peak_sampled_rss_kib": self.peak,
            "rss_samples": self.rss_samples, "missing_samples": self.missing_samples,
            "unavailable_samples": self.unavailable_samples, "replaced_samples": self.replaced_samples,
        })
    }
}

#[derive(Clone, Copy)]
struct Record {
    birth: u64,
    exited: bool,
    cpu: [u64; 2],
    io: Option<[u64; IO.len()]>,
    rss: Option<u64>,
}

#[derive(Clone, Copy)]
enum Point {
    Present(Record),
    Missing,
    Unavailable,
}

impl Point {
    fn read(root: &Path, pid: u32) -> Self {
        let dir = root.join(pid.to_string());
        let stat_path = dir.join("stat");
        let read_stat = || match read(&stat_path) {
            Ok(text) => stat(&text).ok_or(Self::Unavailable),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Err(Self::Missing),
            Err(_) => Err(Self::Unavailable),
        };
        let first = match read_stat() {
            Ok(point) => point,
            Err(point) => return point,
        };
        let io = read(&dir.join("io")).ok().and_then(|text| io_fields(&text));
        let rss = read(&dir.join("status")).ok().and_then(|text| rss(&text));
        // Avoid mixing counter files from different processes if the PID was reused.
        let mut last = match read_stat() {
            Ok(point) => point,
            Err(point) => return point,
        };
        if first.birth != last.birth || first.exited != last.exited {
            return Self::Unavailable;
        }
        last.io = io;
        last.rss = if last.exited { None } else { rss };
        Self::Present(last)
    }

    fn record(self) -> Option<Record> {
        match self {
            Self::Present(record) => Some(record),
            _ => None,
        }
    }

    fn status(self) -> &'static str {
        match self {
            Self::Present(record) if record.exited => "exited",
            Self::Present(_) => "live",
            Self::Missing => "missing",
            Self::Unavailable => "unavailable",
        }
    }
}

fn read(path: &Path) -> io::Result<String> {
    let mut text = String::new();
    File::open(path)?
        .take(MAX_FILE + 1)
        .read_to_string(&mut text)?;
    if text.len() as u64 > MAX_FILE {
        return Err(io::Error::other("procfs sample exceeds 16 KiB"));
    }
    Ok(text)
}

fn stat(text: &str) -> Option<Record> {
    // comm can contain spaces and parentheses. After it, fields start at 3.
    let mut fields = text.rsplit_once(')')?.1.split_ascii_whitespace();
    let exited = matches!(fields.next()?, "Z" | "X");
    let user = fields.nth(10)?.parse().ok()?;
    let system = fields.next()?.parse().ok()?;
    let birth = fields.nth(6)?.parse().ok()?;
    Some(Record {
        birth,
        exited,
        cpu: [user, system],
        io: None,
        rss: None,
    })
}

fn field<'a>(text: &'a str, key: &str) -> Option<&'a str> {
    text.lines()
        .filter_map(|line| line.split_once(':'))
        .find(|(name, _)| *name == key)
        .map(|(_, value)| value.trim())
}

fn rss(text: &str) -> Option<u64> {
    let mut fields = field(text, "VmRSS")?.split_ascii_whitespace();
    let value = fields.next()?.parse().ok()?;
    (fields.next()? == "kB" && fields.next().is_none()).then_some(value)
}

fn io_fields(text: &str) -> Option<[u64; IO.len()]> {
    let mut values = [0; IO.len()];
    for (name, value) in IO.into_iter().zip(&mut values) {
        *value = field(text, name)?.parse().ok()?;
    }
    Some(values)
}

fn delta<const N: usize>(before: [u64; N], after: [u64; N]) -> Option<[u64; N]> {
    let mut out = [0; N];
    for ((value, start), end) in out.iter_mut().zip(before).zip(after) {
        *value = end.checked_sub(start)?;
    }
    Some(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::sync::atomic::{AtomicU64, Ordering};

    struct Proc(PathBuf);

    impl Proc {
        fn new() -> Self {
            static NEXT: AtomicU64 = AtomicU64::new(0);
            loop {
                let path = std::env::temp_dir().join(format!(
                    "forge-prefill-proc-{}-{}",
                    std::process::id(),
                    NEXT.fetch_add(1, Ordering::Relaxed)
                ));
                match fs::create_dir(&path) {
                    Ok(()) => return Self(path),
                    Err(error) if error.kind() == io::ErrorKind::AlreadyExists => continue,
                    Err(error) => panic!("{error}"),
                }
            }
        }

        fn put(&self, pid: u32, birth: u64, state: char, cpu: u64, memory: u64, bytes: u64) {
            let dir = self.0.join(pid.to_string());
            fs::create_dir_all(&dir).unwrap();
            fs::write(dir.join("stat"), format!("{pid} (foo ) bar) {state} 1 2 3 4 5 6 7 8 9 10 {cpu} {cpu} 16 17 18 19 20 21 {birth}\n")).unwrap();
            fs::write(dir.join("status"), format!("VmRSS: {memory} kB\n")).unwrap();
            let io = IO.map(|field| format!("{field}: {bytes}\n")).concat();
            fs::write(dir.join("io"), io).unwrap();
        }
    }

    impl Drop for Proc {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn exact_boundary_deltas_keep_peak_without_unbounded_history() {
        let root = Proc::new();
        root.put(1, 6, 'S', 4, 90, 10);
        root.put(2, 7, 'S', 8, 70, 20);
        let mut phase = Phase::at(&root.0, 1, &[2], None).unwrap();
        root.put(1, 6, 'S', 7, 200, 15);
        phase.sample();
        root.put(1, 6, 'S', 9, 105, 18);
        let report = phase.finish();
        let authority = &report["authority"];
        assert_eq!(authority["cpu"]["user_ticks"], 5);
        assert_eq!(authority["io"]["rchar"], 8);
        assert_eq!(authority["peak_sampled_rss_kib"], 200);
        assert_eq!(authority["rss_start_kib"], 90);
        assert_eq!(authority["rss_end_kib"], 105);
        assert_eq!(authority["rss_samples"], 3);
        assert_eq!(report["owners"][0]["cpu"]["user_ticks"], 0);
        assert!(report["growth"].is_null());
    }

    #[test]
    fn missing_and_reused_pids_have_no_invented_deltas() {
        let root = Proc::new();
        root.put(1, 6, 'S', 4, 90, 10);
        root.put(2, 7, 'S', 8, 70, 20);
        let mut phase = Phase::at(&root.0, 1, &[2, 3], None).unwrap();
        root.put(2, 7, 'S', 11, 100, 23);
        phase.sample();
        fs::remove_dir_all(root.0.join("2")).unwrap();
        root.put(1, 11, 'S', 14, 400, 40);
        root.put(3, 8, 'S', 2, 50, 2);
        let report = phase.finish();
        assert_eq!(report["authority"]["end_state"], "replaced");
        assert_eq!(report["authority"]["peak_sampled_rss_kib"], 90);
        assert!(report["authority"]["cpu"].is_null());
        assert_eq!(report["owners"][0]["end_state"], "missing");
        assert_eq!(report["owners"][0]["peak_sampled_rss_kib"], 100);
        assert!(report["owners"][0]["io"].is_null());
        assert_eq!(report["owners"][1]["start_state"], "missing");
        assert!(report["owners"][1]["cpu"].is_null());
    }

    #[test]
    fn exact_growth_exit_can_be_captured_before_reap() {
        let root = Proc::new();
        root.put(1, 6, 'S', 4, 90, 10);
        let mut phase = Phase::at(&root.0, 1, &[], None).unwrap();
        root.put(2, 7, 'S', 3, 6, 20);
        phase.start_growth(2).unwrap();
        assert!(!phase.growth_may_have_exited());
        assert!(!phase.capture_growth_exit());
        root.put(2, 7, 'Z', 9, 0, 90);
        assert!(phase.growth_may_have_exited());
        assert!(phase.capture_growth_exit());
        fs::remove_dir_all(root.0.join("2")).unwrap();
        let report = phase.finish();
        assert_eq!(report["growth"]["end_state"], "exited");
        assert_eq!(report["growth"]["cpu"]["user_ticks"], 9);
        assert_eq!(report["growth"]["io"]["rchar"], 90);
        assert_eq!(report["growth"]["peak_sampled_rss_kib"], 6);
        assert!(report["growth"]["rss_end_kib"].is_null());
    }

    #[test]
    fn unreadable_and_regressing_fields_remain_unknown() {
        let root = Proc::new();
        root.put(1, 6, 'S', 4, 90, 10);
        let phase = Phase::at(&root.0, 1, &[], None).unwrap();
        root.put(1, 6, 'S', 3, 100, 20);
        fs::write(root.0.join("1/io"), "x".repeat(MAX_FILE as usize + 1)).unwrap();
        let endpoint = phase.finish();
        assert_eq!(endpoint["authority"]["end_state"], "live");
        assert!(endpoint["authority"]["cpu"].is_null());
        assert!(endpoint["authority"]["io"].is_null());
        assert_eq!(endpoint["authority"]["peak_sampled_rss_kib"], 100);
        assert!(Phase::at(&root.0, 1, &[2; 25], None).is_err());
        assert!(Phase::at(&root.0, 1, &[1], None).is_err());
    }
}
