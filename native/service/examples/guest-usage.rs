//! Snapshot one Linux guest process or reconcile two saved snapshots.
//!
//! Use `guest-usage PID > before.json` and `guest-usage PID > after.json`,
//! then `guest-usage before.json after.json`. CPU units are guest clock ticks.
//! Procfs files are read sequentially, so a snapshot is not atomic. Process
//! I/O bytes are kernel accounting, not physical device traffic. RSS is an
//! approximate gauge. If the reported VmHWM falls between samples, the delta
//! retains both samples and reports null for peak growth.
#![forbid(unsafe_code)]

use serde_json::{Value, json};
use std::{
    env,
    fs::File,
    io::{self, Read},
    path::Path,
};

const SCHEMA: &str = "forge-guest-usage-v1";
const SNAPSHOT_LIMIT: u64 = 4096;

fn invalid(why: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, why.into())
}

#[derive(Debug, PartialEq, Eq)]
struct Snapshot {
    pid: u32,
    start_ticks: u64,
    boot_id: String,
    user_ticks: u64,
    system_ticks: u64,
    hwm_kib: u64,
    rss_kib: u64,
    read_bytes: u64,
    write_bytes: u64,
}

impl Snapshot {
    fn json(&self) -> Value {
        json!({
            "schema": SCHEMA, "pid": self.pid, "start_ticks": self.start_ticks, "boot_id": self.boot_id,
            "user_ticks": self.user_ticks, "system_ticks": self.system_ticks,
            "hwm_kib": self.hwm_kib, "rss_kib": self.rss_kib,
            "read_bytes": self.read_bytes, "write_bytes": self.write_bytes,
        })
    }

    fn parse(bytes: &[u8]) -> io::Result<Self> {
        let v: Value = serde_json::from_slice(bytes)?;
        if v["schema"] != SCHEMA || v.as_object().is_none_or(|fields| fields.len() != 10) {
            return Err(invalid("unsupported or malformed guest-usage snapshot"));
        }
        let number = |name: &str| {
            v[name]
                .as_u64()
                .ok_or_else(|| invalid(format!("invalid snapshot field {name}")))
        };
        let snapshot = Self {
            pid: u32::try_from(number("pid")?).map_err(|_| invalid("PID exceeds u32"))?,
            start_ticks: number("start_ticks")?,
            boot_id: v["boot_id"]
                .as_str()
                .ok_or_else(|| invalid("invalid snapshot boot_id"))?
                .to_owned(),
            user_ticks: number("user_ticks")?,
            system_ticks: number("system_ticks")?,
            hwm_kib: number("hwm_kib")?,
            rss_kib: number("rss_kib")?,
            read_bytes: number("read_bytes")?,
            write_bytes: number("write_bytes")?,
        };
        snapshot.validate()?;
        Ok(snapshot)
    }

    fn validate(&self) -> io::Result<()> {
        if self.pid == 0 || self.pid > i32::MAX as u32 {
            return Err(invalid("expected a positive Linux PID"));
        }
        if !valid_boot_id(&self.boot_id) {
            return Err(invalid("invalid Linux boot ID"));
        }
        if self.rss_kib > self.hwm_kib || self.hwm_kib > i64::MAX as u64 {
            return Err(invalid("invalid RSS or HWM"));
        }
        Ok(())
    }
}

fn valid_boot_id(id: &str) -> bool {
    id.len() == 36
        && id != "00000000-0000-0000-0000-000000000000"
        && id.bytes().enumerate().all(|(i, b)| match i {
            8 | 13 | 18 | 23 => b == b'-',
            _ => b.is_ascii_digit() || (b'a'..=b'f').contains(&b),
        })
}

fn reconcile(before: &Snapshot, after: &Snapshot) -> io::Result<Value> {
    before.validate()?;
    after.validate()?;
    if before.boot_id != after.boot_id {
        return Err(invalid("snapshots are from different guest boots"));
    }
    if before.pid != after.pid || before.start_ticks != after.start_ticks {
        return Err(invalid("snapshots identify different processes"));
    }
    let delta = |field, a: u64, b: u64| {
        b.checked_sub(a)
            .ok_or_else(|| invalid(format!("cumulative counter moved backwards: {field}")))
    };
    let rss_delta = after.rss_kib as i64 - before.rss_kib as i64;
    Ok(json!({
        "schema": "forge-guest-usage-delta-v1", "pid": before.pid,
        "start_ticks": before.start_ticks, "boot_id": before.boot_id,
        "user_ticks": delta("user_ticks", before.user_ticks, after.user_ticks)?,
        "system_ticks": delta("system_ticks", before.system_ticks, after.system_ticks)?,
        "read_bytes": delta("read_bytes", before.read_bytes, after.read_bytes)?,
        "write_bytes": delta("write_bytes", before.write_bytes, after.write_bytes)?,
        "hwm_growth_kib": after.hwm_kib.checked_sub(before.hwm_kib),
        "before_hwm_kib": before.hwm_kib, "after_hwm_kib": after.hwm_kib,
        "before_rss_kib": before.rss_kib, "after_rss_kib": after.rss_kib,
        "rss_delta_kib": rss_delta,
    }))
}

fn bounded(file: File, limit: u64) -> io::Result<Vec<u8>> {
    let mut bytes = Vec::new();
    file.take(limit + 1).read_to_end(&mut bytes)?;
    if bytes.len() as u64 > limit {
        return Err(invalid(format!("input exceeds {limit} bytes")));
    }
    Ok(bytes)
}

fn load(path: &Path) -> io::Result<Snapshot> {
    if !path.metadata()?.is_file() {
        return Err(invalid("snapshots must be regular files"));
    }
    #[cfg(target_os = "linux")]
    let file = {
        use rustix::fs::{Mode, OFlags, open};
        // A path changed to a FIFO cannot trap reconciliation in open().
        File::from(open(
            path,
            OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NONBLOCK,
            Mode::empty(),
        )?)
    };
    #[cfg(not(target_os = "linux"))]
    let file = File::open(path)?;
    if !file.metadata()?.is_file() {
        return Err(invalid("snapshots must be regular files"));
    }
    Snapshot::parse(&bounded(file, SNAPSHOT_LIMIT)?)
}

#[cfg(any(target_os = "linux", test))]
mod procfs {
    use super::invalid;
    use std::{io, str};

    #[derive(Debug)]
    pub struct Stat {
        pub pid: u32,
        pub start_ticks: u64,
        pub user_ticks: u64,
        pub system_ticks: u64,
    }

    pub fn stat(bytes: &[u8]) -> io::Result<Stat> {
        // comm is arbitrary bytes and can contain spaces, ')' and newlines.
        // Everything after its final ')' is ASCII numeric data and state.
        let end = bytes
            .iter()
            .rposition(|&b| b == b')')
            .ok_or_else(|| invalid("missing stat comm"))?;
        let begin = bytes
            .iter()
            .position(|&b| b == b'(')
            .filter(|&i| i < end)
            .ok_or_else(|| invalid("missing stat comm"))?;
        let pid = number(
            str::from_utf8(&bytes[..begin]).ok().map(str::trim),
            "stat pid",
        )?;
        let tail = str::from_utf8(&bytes[end + 1..]).map_err(|_| invalid("invalid stat suffix"))?;
        let mut fields = tail.split_ascii_whitespace();
        let state = fields
            .next()
            .filter(|state| state.len() == 1)
            .ok_or_else(|| invalid("missing stat state"))?;
        if matches!(state, "Z" | "X" | "x") {
            return Err(invalid("process has exited"));
        }
        // State is field 3, utime/stime are 14/15, starttime is 22.
        let user_ticks = number(fields.nth(10), "stat utime")?;
        let system_ticks = number(fields.next(), "stat stime")?;
        let start_ticks = number(fields.nth(6), "stat starttime")?;
        Ok(Stat {
            pid,
            start_ticks,
            user_ticks,
            system_ticks,
        })
    }

    pub fn field(bytes: &[u8], label: &str, unit: Option<&str>) -> io::Result<u64> {
        let mut values = bytes
            .split(|&b| b == b'\n')
            .filter_map(|line| line.strip_prefix(label.as_bytes()));
        let raw = values
            .next()
            .ok_or_else(|| invalid(format!("missing procfs field {label}")))?;
        if values.next().is_some() {
            return Err(invalid(format!("duplicate procfs field {label}")));
        }
        let mut fields = str::from_utf8(raw)
            .map_err(|_| invalid(format!("invalid procfs field {label}")))?
            .split_ascii_whitespace();
        let value = number(fields.next(), label)?;
        if fields.next() != unit || fields.next().is_some() {
            return Err(invalid(format!("invalid procfs unit or suffix: {label}")));
        }
        Ok(value)
    }

    fn number<T: str::FromStr>(text: Option<&str>, label: &str) -> io::Result<T> {
        text.and_then(|s| s.parse().ok())
            .ok_or_else(|| invalid(format!("invalid {label}")))
    }
}

#[cfg(target_os = "linux")]
fn sample(pid: u32) -> io::Result<Snapshot> {
    use rustix::fs::{Mode, OFlags, open, openat};
    if pid == 0 || pid > i32::MAX as u32 {
        return Err(invalid("expected a positive Linux PID"));
    }
    let flags = OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NOFOLLOW;
    // A directory descriptor binds every open to one procfs process entry.
    // Reopening by PID between reads could pick up a replacement process.
    let dir = open(
        format!("/proc/{pid}"),
        flags | OFlags::DIRECTORY,
        Mode::empty(),
    )?;
    let read = |name, limit| {
        let fd = openat(&dir, name, flags, Mode::empty())?;
        bounded(File::from(fd), limit)
    };
    let first = procfs::stat(&read("stat", 8192)?)?;
    let status = read("status", 128 << 10)?;
    let io = read("io", 8192)?;
    let last = procfs::stat(&read("stat", 8192)?)?;
    if first.pid != pid || last.pid != pid || first.start_ticks != last.start_ticks {
        return Err(invalid("process identity changed during sampling"));
    }
    if last.user_ticks < first.user_ticks || last.system_ticks < first.system_ticks {
        return Err(invalid(
            "process CPU counters moved backwards during sampling",
        ));
    }
    let boot = bounded(File::open("/proc/sys/kernel/random/boot_id")?, 64)?;
    let boot_id = std::str::from_utf8(&boot)
        .map_err(|_| invalid("invalid Linux boot ID"))?
        .trim()
        .to_owned();
    let snapshot = Snapshot {
        pid,
        start_ticks: last.start_ticks,
        boot_id,
        user_ticks: last.user_ticks,
        system_ticks: last.system_ticks,
        hwm_kib: procfs::field(&status, "VmHWM:", Some("kB"))?,
        rss_kib: procfs::field(&status, "VmRSS:", Some("kB"))?,
        read_bytes: procfs::field(&io, "read_bytes:", None)?,
        write_bytes: procfs::field(&io, "write_bytes:", None)?,
    };
    snapshot.validate()?;
    Ok(snapshot)
}

#[cfg(not(target_os = "linux"))]
fn sample(_: u32) -> io::Result<Snapshot> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "sampling requires Linux procfs",
    ))
}

fn main() -> io::Result<()> {
    let mut args = env::args_os().skip(1);
    let value = match (args.next(), args.next(), args.next()) {
        (Some(pid), None, None) => {
            let pid = pid
                .to_str()
                .and_then(|pid| pid.parse().ok())
                .ok_or_else(|| invalid("invalid PID"))?;
            sample(pid)?.json()
        }
        (Some(before), Some(after), None) => {
            reconcile(&load(Path::new(&before))?, &load(Path::new(&after))?)?
        }
        _ => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "usage: guest-usage PID | guest-usage BEFORE AFTER",
            ));
        }
    };
    println!("{value}");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fixture() -> Snapshot {
        Snapshot {
            pid: 612,
            start_ticks: 7801,
            boot_id: "62f8cc50-75a7-49a0-8338-c68901a587d3".to_owned(),
            user_ticks: 17,
            system_ticks: 4,
            hwm_kib: 32768,
            rss_kib: 16384,
            read_bytes: 0,
            write_bytes: 8192,
        }
    }

    #[test]
    fn parses_stat_with_arbitrary_comm_and_exact_field_numbers() {
        let mut raw = b"612 (one)\n\xfftwo) R".to_vec();
        for field in 4..=30 {
            raw.extend(format!(" {}", field * 100).bytes());
        }
        let stat = procfs::stat(&raw).unwrap();
        assert_eq!(
            (
                stat.pid,
                stat.user_ticks,
                stat.system_ticks,
                stat.start_ticks
            ),
            (612, 1400, 1500, 2200)
        );
        let exit = raw.iter().position(|&byte| byte == b'R').unwrap();
        raw[exit] = b'Z';
        assert!(procfs::stat(&raw).is_err());
        assert!(procfs::stat(b"612 (short) R 0").is_err());
    }

    #[test]
    fn parses_exact_fields_and_units() {
        let status = b"Name:\t\xff\nVmHWM:\t32768 kB\nVmRSS:\t16384 kB\n";
        assert_eq!(procfs::field(status, "VmRSS:", Some("kB")).unwrap(), 16384);
        assert!(procfs::field(status, "VmHWM:", None).is_err());
        assert!(procfs::field(status, "read_bytes:", None).is_err());
        assert_eq!(
            procfs::field(b"rchar: 123\nread_bytes: 0\n", "read_bytes:", None).unwrap(),
            0
        );
        for invalid in [
            &b"read_bytes: -1\n"[..],
            &b"read_bytes: 1\nread_bytes: 2\n"[..],
            &b"read_bytes: 9 bytes\n"[..],
        ] {
            assert!(procfs::field(invalid, "read_bytes:", None).is_err());
        }
    }

    #[test]
    fn snapshot_schema_is_strict_and_round_trips() {
        let snapshot = fixture();
        let json = snapshot.json();
        assert_eq!(
            Snapshot::parse(json.to_string().as_bytes()).unwrap(),
            snapshot
        );
        for (field, value) in [
            ("schema", json!("another")),
            ("pid", json!(0)),
            ("boot_id", json!("not-a-uuid")),
            ("user_ticks", json!("17")),
            ("read_bytes", json!(-1)),
            ("rss_kib", json!(32769)),
        ] {
            let mut bad = json.clone();
            bad[field] = value;
            assert!(
                Snapshot::parse(bad.to_string().as_bytes()).is_err(),
                "{field}"
            );
        }
    }

    #[test]
    fn permits_rss_to_fall_and_preserves_interval_counters() {
        let before = fixture();
        let mut after = fixture();
        after.user_ticks += 67;
        after.system_ticks += 12;
        after.hwm_kib += 1024;
        after.rss_kib -= 8192;
        after.read_bytes += 2048;
        after.write_bytes += 65536;
        let delta = reconcile(&before, &after).unwrap();
        for (name, n) in [
            ("user_ticks", 67),
            ("system_ticks", 12),
            ("hwm_growth_kib", 1024),
            ("rss_delta_kib", -8192),
            ("read_bytes", 2048),
            ("write_bytes", 65536),
        ] {
            assert_eq!(delta[name], n, "{name}");
        }
    }

    #[test]
    fn regressing_hwm_preserves_samples_and_other_interval_counters() {
        let before = fixture();
        let mut after = fixture();
        after.hwm_kib -= 256;
        after.rss_kib += 128;
        after.user_ticks += 2;
        after.system_ticks += 1;
        after.read_bytes += 4096;
        after.write_bytes += 8192;
        let delta = reconcile(&before, &after).unwrap();
        assert_eq!(delta.get("hwm_growth_kib"), Some(&Value::Null));
        for (name, expected) in [
            ("before_hwm_kib", 32768),
            ("after_hwm_kib", 32512),
            ("before_rss_kib", 16384),
            ("after_rss_kib", 16512),
            ("rss_delta_kib", 128),
            ("user_ticks", 2),
            ("system_ticks", 1),
            ("read_bytes", 4096),
            ("write_bytes", 8192),
        ] {
            assert_eq!(delta[name], expected, "{name}");
        }
        assert_eq!(reconcile(&before, &before).unwrap()["hwm_growth_kib"], 0);
        let mut invalid_before = fixture();
        invalid_before.rss_kib = invalid_before.hwm_kib + 1;
        assert!(reconcile(&invalid_before, &after).is_err());
        after.rss_kib = after.hwm_kib + 1;
        assert!(reconcile(&before, &after).is_err());
    }

    #[test]
    fn rejects_pid_changes_reuse_other_boots_and_backwards_counters() {
        let mut baseline = fixture();
        baseline.read_bytes = 1;
        for alter in [
            (|x: &mut Snapshot| x.pid += 1) as fn(&mut Snapshot),
            |x| x.start_ticks += 1,
            |x| x.boot_id.replace_range(..1, "7"),
            |x| x.user_ticks -= 1,
            |x| x.system_ticks -= 1,
            |x| x.read_bytes -= 1,
            |x| x.write_bytes -= 1,
        ] {
            let mut next = fixture();
            next.read_bytes = 1;
            alter(&mut next);
            assert!(reconcile(&baseline, &next).is_err());
            next.hwm_kib -= 1;
            assert!(reconcile(&baseline, &next).is_err());
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn reconciles_two_samples_of_a_live_linux_process() {
        use std::io::Write;
        use std::process::{Command, Stdio};

        // Sample a separate, stable process as in the guest workload.
        let mut target = Command::new("cat")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut input = target.stdin.take().unwrap();
        let mut output = target.stdout.take().unwrap();
        let mut echo = || {
            input.write_all(b"x").unwrap();
            let mut byte = [0];
            output.read_exact(&mut byte).unwrap();
            assert_eq!(byte, *b"x");
        };
        echo();
        let before = sample(target.id()).unwrap();
        echo();
        let after = sample(target.id()).unwrap();
        drop(input);
        assert!(target.wait().unwrap().success());
        assert_eq!(before.pid, target.id());
        assert_eq!(before.start_ticks, after.start_ticks);
        assert!(after.hwm_kib > 0);
        reconcile(&before, &after).unwrap();
        assert!(bounded(File::open("/proc/self/stat").unwrap(), 2).is_err());
    }
}
