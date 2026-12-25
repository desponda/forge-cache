use super::{guest_evidence, input, invalid, number, require, usage};
use serde_json::Value;
use std::{
    fs::{self, File},
    io::{self, Read},
    net::{Ipv4Addr, SocketAddrV4},
    path::Path,
};

const MAX_LOG_BYTES: u64 = 64 << 10;

pub(super) fn read(path: &Path) -> io::Result<String> {
    let read = || {
        require(
            fs::symlink_metadata(path)?.is_file(),
            "expected a regular captured log",
        )?;
        #[cfg(target_os = "linux")]
        let file = {
            use rustix::fs::{Mode, OFlags, open};
            File::from(open(
                path,
                OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NONBLOCK | OFlags::NOFOLLOW,
                Mode::empty(),
            )?)
        };
        #[cfg(not(target_os = "linux"))]
        let file = File::open(path)?;
        require(
            file.metadata()?.is_file(),
            "expected a regular captured log",
        )?;
        let mut text = String::new();
        file.take(MAX_LOG_BYTES + 1).read_to_string(&mut text)?;
        require(text.len() as u64 <= MAX_LOG_BYTES, "log exceeds 64 KiB")?;
        Ok(text)
    };
    read().map_err(|err: io::Error| invalid(format!("{}: {err}", path.display())))
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Phase {
    Expansion,
    Reopen,
    Audit,
}

pub(super) enum Event {
    Mark(String, u64),
    Growth([u64; 4]),
    Inspect(String),
    Health(Value),
    Load(Value),
}

pub(super) struct Node {
    pub boot: String,
    pub events: Vec<Event>,
    pub block_writes: u64,
    pub process_writes: u64,
    pub flushes: Option<u64>,
}

fn growth_mark(line: &str) -> io::Result<Event> {
    let (timestamp, name) = line
        .split_once(' ')
        .ok_or_else(|| invalid("missing growth mark"))?;
    let (seconds, hundredths) = timestamp
        .split_once('.')
        .ok_or_else(|| invalid("invalid growth timestamp"))?;
    require(
        !seconds.is_empty()
            && hundredths.len() == 2
            && seconds
                .bytes()
                .chain(hundredths.bytes())
                .all(|b| b.is_ascii_digit()),
        "expected growth marks in hundredths of a second",
    )?;
    let seconds: u64 = seconds
        .parse()
        .map_err(|_| invalid("invalid growth seconds"))?;
    let hundredths: u64 = hundredths
        .parse()
        .map_err(|_| invalid("invalid growth fraction"))?;
    require(seconds <= 86_400, "growth timestamp exceeds one day")?;
    Ok(Event::Mark(
        name.to_owned(),
        seconds * 1000 + hundredths * 10,
    ))
}

fn fields(line: &str, names: &[&str]) -> io::Result<Vec<u64>> {
    let mut words = line.split_ascii_whitespace();
    let values = names
        .iter()
        .map(|&name| {
            let (key, value) = words
                .next()
                .and_then(|word| word.split_once('='))
                .ok_or_else(|| invalid("missing capture counter"))?;
            require(key == name, "unexpected capture counter name")?;
            value
                .parse()
                .map_err(|_| invalid("invalid capture counter"))
        })
        .collect::<io::Result<Vec<_>>>()?;
    require(
        words.next().is_none(),
        "unexpected additional capture counter",
    )?;
    Ok(values)
}

pub(super) fn node(log: &str, id: usize, phase: Phase) -> io::Result<Node> {
    let prefix = format!("id={id} groups=2 boot=");
    let mut lines = log.lines().filter(|line| !line.is_empty());
    require(
        lines.next_back() == Some("FORGE_VM_EXIT=0"),
        "missing clean guest exit",
    )?;
    let mut boot = None;
    let mut process = None;
    let mut disk = None;
    let mut ready = 0;
    let expects_destination_witness = id == 7 && phase == Phase::Expansion;
    let mut destination_witness = false;
    let mut endpoint = None;
    let mut events = Vec::new();
    for line in lines {
        if line.starts_with("id=") {
            let id = line
                .strip_prefix(&prefix)
                .filter(|id| guest_evidence::valid_boot_id(id))
                .ok_or_else(|| invalid("guest identity does not match its log slot"))?;
            require(boot.replace(id).is_none(), "repeated guest identity")?;
        } else if line.starts_with("FORGE_VM_EXIT=") {
            return Err(invalid("unexpected earlier guest exit"));
        } else if line == "OWNER_READY" || line == "ROUTER_COMPLETE" {
            require(
                (line == "ROUTER_COMPLETE") == (id == 1) && ready == 0,
                "unexpected or duplicate role completion marker",
            )?;
            ready += 1;
        } else if line == "FIRST_DESTINATION_BYTES" {
            require(
                expects_destination_witness && ready == 1 && !destination_witness,
                "misplaced, early or duplicate FIRST_DESTINATION_BYTES marker",
            )?;
            destination_witness = true;
        } else if let Ok(address) = line.parse::<SocketAddrV4>() {
            require(
                endpoint.replace(address).is_none(),
                "duplicate guest listener address",
            )?;
        } else if let Some(mark) = line.strip_prefix("growth-mark ") {
            events.push(growth_mark(mark)?);
        } else if line.starts_with("generation=2 scanned=") {
            let counts = fields(
                line,
                &[
                    "generation",
                    "scanned",
                    "moved",
                    "bytes",
                    "writes",
                    "actions",
                ],
            )?;
            require(
                counts[0] == 2 && counts[5] == 0,
                "unexpected generation or action workload",
            )?;
            events.push(Event::Growth(counts[1..5].try_into().unwrap()));
        } else if line.starts_with("generation=") || line.starts_with("group=") {
            events.push(Event::Inspect(line.to_owned()));
        } else if line.starts_with('{') {
            let row = input::parse(line.as_bytes())?;
            if row["schema"] == "forge-guest-usage-delta-v1" {
                require(process.replace(row).is_none(), "duplicate process sample")?;
            } else if row.get("write_amplification").is_some() {
                require(disk.replace(row).is_none(), "duplicate device sample")?;
            } else if row.get("generation").is_some() {
                events.push(Event::Health(row));
            } else if row.get("workload").is_some() {
                events.push(Event::Load(row));
            } else {
                return Err(invalid("unrecognized JSON record in node log"));
            }
        }
    }
    let boot = boot.ok_or_else(|| invalid("missing guest identity"))?;
    require(ready == 1, "missing role completion marker")?;
    require(
        destination_witness == expects_destination_witness,
        "missing FIRST_DESTINATION_BYTES marker",
    )?;
    let expected_endpoint = match (id, phase) {
        (1, Phase::Audit) => None,
        (1, _) => Some(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 19000)),
        (_, Phase::Audit) => Some(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 19090)),
        _ => Some(SocketAddrV4::new(
            Ipv4Addr::new(192, 0, 2, 2 + 4 * (id as u8 - 2)),
            19101 + id as u16 - 2,
        )),
    };
    require(
        endpoint == expected_endpoint,
        "guest listener disagrees with the phase and node slot",
    )?;
    if id == 1 && phase == Phase::Audit {
        require(
            events.is_empty() && process.is_none() && disk.is_none(),
            "audit router must remain idle",
        )?;
        return Ok(Node {
            boot: boot.to_owned(),
            events,
            block_writes: 0,
            process_writes: 0,
            flushes: None,
        });
    }
    let process = process.ok_or_else(|| invalid("missing process sample"))?;
    let disk = disk.ok_or_else(|| invalid("missing device sample"))?;
    require(
        usage::boot_id(&process)? == boot,
        "process boot disagrees with node identity",
    )?;
    let block_writes = number(&disk, "write_bytes")?;
    require(
        disk.as_object().is_some_and(|fields| fields.len() == 5)
            && number(&disk, "logical_bytes")? == 0
            && disk["write_amplification"].is_null()
            && block_writes % 512 == 0
            && number(&disk, "read_bytes")? % 512 == 0,
        "expected a device delta with aligned bytes and a zero divisor",
    )?;
    let flushes = match disk.get("flushes") {
        Some(Value::Null) => None,
        _ => Some(number(&disk, "flushes")?),
    };
    Ok(Node {
        boot: boot.to_owned(),
        events,
        block_writes,
        process_writes: number(&process, "write_bytes")?,
        flushes,
    })
}

pub(super) fn phase(dir: &Path, phase: Phase) -> io::Result<(Vec<Node>, [u64; 3])> {
    require(
        fs::symlink_metadata(dir)?.is_dir(),
        "expected a regular phase directory",
    )?;
    for (index, entry) in fs::read_dir(dir)?.enumerate() {
        require(index < 64, "phase directory exceeds 64 entries")?;
        let entry = entry?;
        let name = entry.file_name();
        if name
            .to_str()
            .is_some_and(|name| name.starts_with("node") && name.ends_with(".log"))
        {
            require(
                (1..=7).any(|id| name == format!("node{id}.log").as_str()),
                "unexpected node in phase roster",
            )?;
        }
    }
    let nodes = (1..=7)
        .map(|id| {
            let path = dir.join(format!("node{id}.log"));
            node(&read(&path)?, id, phase)
                .map_err(|err| invalid(format!("{}: {err}", path.display())))
        })
        .collect::<io::Result<_>>()?;
    let mut lan = [0u64; 3];
    let host = read(&dir.join("host.log"))?;
    require(
        host.lines().count() == 2,
        "expected two host bridge records",
    )?;
    for line in host.lines() {
        let line = line
            .strip_prefix("LAN ")
            .ok_or_else(|| invalid("unexpected host bridge record"))?;
        for (sum, value) in lan
            .iter_mut()
            .zip(fields(line, &["sent", "dropped", "retries"])?)
        {
            *sum = sum
                .checked_add(value)
                .ok_or_else(|| invalid("bridge counter overflow"))?;
        }
    }
    Ok((nodes, lan))
}
