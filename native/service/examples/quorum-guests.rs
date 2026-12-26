//! Verify catalog, outage and expansion traffic receipts from isolated guests.
#![forbid(unsafe_code)]

#[path = "support/evidence_json.rs"]
mod evidence;

#[path = "quorum-guests/outage.rs"]
mod outage;
#[path = "quorum-guests/outage_cold.rs"]
mod outage_cold;
#[path = "quorum-guests/outage_control.rs"]
mod outage_control;
#[path = "quorum-guests/outage_receipts.rs"]
mod outage_receipts;
#[path = "quorum-guests/outage_role.rs"]
mod outage_role;
#[path = "quorum-guests/pending.rs"]
mod pending;
#[path = "quorum-guests/pending_fresh.rs"]
mod pending_fresh;
#[path = "quorum-guests/pending_host.rs"]
mod pending_host;
#[path = "quorum-guests/pool_continuity.rs"]
mod pool_continuity;
#[path = "quorum-guests/router.rs"]
mod router;
#[cfg(test)]
#[path = "quorum-guests/tests.rs"]
mod tests;
#[path = "quorum-guests/traffic.rs"]
mod traffic;
#[path = "quorum-guests/traffic_clock.rs"]
mod traffic_clock;
#[path = "quorum-guests/traffic_copy.rs"]
mod traffic_copy;
#[path = "quorum-guests/traffic_nic.rs"]
mod traffic_nic;
#[path = "quorum-guests/voter.rs"]
mod voter;

use serde_json::{Value, json};
use std::{
    collections::BTreeSet,
    fs::{self, File},
    io::Read,
    path::Path,
    process::ExitCode,
};

type Result<T> = std::result::Result<T, String>;

const LOG_LIMIT: u64 = 64 << 10;
const EXIT: &str = "FORGE_VM_EXIT=0";

#[derive(Clone, Copy)]
enum Phase {
    Fresh,
    Reopen,
}

impl Phase {
    fn name(self) -> &'static str {
        match self {
            Self::Fresh => "fresh",
            Self::Reopen => "reopen",
        }
    }

    fn fresh(self) -> bool {
        matches!(self, Self::Fresh)
    }
}

fn require(condition: bool, message: &str) -> Result<()> {
    condition.then_some(()).ok_or_else(|| message.into())
}

fn read_log(path: &Path) -> Result<String> {
    let err = |error: std::io::Error| error.to_string();
    require(
        fs::symlink_metadata(path).map_err(err)?.is_file(),
        "expected a regular log",
    )?;
    #[cfg(target_os = "linux")]
    let file = {
        use rustix::fs::{Mode, OFlags, open};
        File::from(
            open(
                path,
                OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC,
                Mode::empty(),
            )
            .map_err(|error| error.to_string())?,
        )
    };
    #[cfg(not(target_os = "linux"))]
    let file = File::open(path).map_err(err)?;
    require(
        file.metadata().map_err(err)?.is_file(),
        "expected a regular open log",
    )?;
    let mut text = String::new();
    file.take(LOG_LIMIT + 1)
        .read_to_string(&mut text)
        .map_err(err)?;
    require(text.len() as u64 <= LOG_LIMIT, "log exceeds 64 KiB")?;
    require(text.ends_with('\n'), "incomplete final log line")?;
    Ok(text)
}

fn boot_id(text: &str) -> bool {
    text.len() == 36
        && text != "00000000-0000-0000-0000-000000000000"
        && text.bytes().enumerate().all(|(index, byte)| match index {
            8 | 13 | 18 | 23 => byte == b'-',
            _ => lower_hex(byte),
        })
}

fn lower_hex(byte: u8) -> bool {
    matches!(byte, b'0'..=b'9' | b'a'..=b'f')
}

struct Node<'a> {
    kernel: &'a str,
    boot: &'a str,
    events: Vec<&'a str>,
}

fn node_log(text: &str, id: usize) -> Result<Node<'_>> {
    let mut lines = text.lines();
    let exit = lines.next_back().ok_or("missing final VM exit")?;
    if exit != EXIT {
        let fail = format!(
            "VOTER_FAIL slot={} etcd did not exit after TERM",
            id.saturating_sub(4)
        );
        if id >= 5 && lines.clone().any(|line| line == fail) {
            return Err("voter timed out waiting for TERM and did not exit cleanly".into());
        }
        return Err("missing clean final VM exit".into());
    }
    let kernel = lines
        .next()
        .filter(|line| {
            line.starts_with("Linux ")
                && line.ends_with(" aarch64 Linux")
                && line.len() <= 256
                && line
                    .bytes()
                    .all(|byte| byte.is_ascii_graphic() || byte == b' ')
        })
        .ok_or("missing Linux ARM64 uname preamble")?;
    let prefix = format!("id={id} groups=2 boot=");
    let boot = lines
        .next()
        .and_then(|line| line.strip_prefix(&prefix))
        .filter(|candidate| boot_id(candidate))
        .ok_or("missing or invalid guest identity after uname")?;
    for expected in layout(id) {
        require(
            lines.next().map(str::trim_start) == Some(expected),
            "unexpected guest IPv4 layout",
        )?;
    }
    let mut events = Vec::new();
    for line in lines {
        let trimmed = line.trim_start();
        require(
            !trimmed.starts_with("id=") && !trimmed.starts_with("FORGE_VM_EXIT"),
            "duplicate guest identity or earlier VM exit",
        )?;
        require(
            !trimmed.starts_with("Linux ") && !trimmed.starts_with("inet "),
            "duplicate uname or extra IPv4 address",
        )?;
        if trimmed.starts_with('{')
            || ["ROUTER_", "VOTER_", "OWNER_", "REQUEST_", "CONFIG_SHA256"]
                .iter()
                .any(|prefix| trimmed.starts_with(prefix))
        {
            require(trimmed == line, "unexpected indentation in guest evidence")?;
            events.push(line);
        }
    }
    Ok(Node {
        kernel,
        boot,
        events,
    })
}

fn layout(id: usize) -> impl Iterator<Item = &'static str> {
    const LINKS: [&[&str]; 7] = [
        &[
            "inet 192.0.2.1/30 scope global eth0",
            "inet 192.0.2.5/30 scope global eth0",
            "inet 192.0.2.9/30 scope global eth0",
            "inet 198.51.100.1/24 scope global eth1",
        ],
        &["inet 192.0.2.2/30 scope global eth0"],
        &["inet 192.0.2.6/30 scope global eth0"],
        &["inet 192.0.2.10/30 scope global eth0"],
        &["inet 198.51.100.2/24 scope global eth0"],
        &["inet 198.51.100.3/24 scope global eth0"],
        &["inet 198.51.100.4/24 scope global eth0"],
    ];
    std::iter::once("inet 127.0.0.1/8 scope host lo").chain(LINKS[id - 1].iter().copied())
}

fn owner(events: &[&str], phase: Phase, slot: usize) -> Result<String> {
    let mut events = events;
    let ready = format!("OWNER_READY slot={slot}");
    events = events
        .strip_prefix(&[ready.as_str()])
        .ok_or("missing owner readiness")?;
    if phase.fresh() && slot == 3 {
        events = events
            .strip_prefix(&["OWNER_STOPPED slot=3", "OWNER_REJOINED slot=3"])
            .ok_or("missing owner loss and recovery")?;
    }
    let count = if phase.fresh() { 3 } else { 6 };
    require(
        events.len() == count,
        "expected complete direct owner checks and completion",
    )?;
    let pin = router::owner_audit(events[0], 0, 24)?;
    if slot == 3 {
        router::probe(&mut [events[1]].iter(), "missing", 19_090, 1 << 31, 24)?;
    } else {
        require(
            router::owner_audit(events[1], 1 << 31, 24)? == pin,
            "owner pin changed between direct checks",
        )?;
    }
    if !phase.fresh() {
        for (event, first) in events[2..5].iter().zip(router::RACE_STARTS) {
            require(
                router::owner_audit(event, first, router::RACE_ROUNDS)? == pin,
                "owner pin changed in direct race checks",
            )?;
        }
    }
    require(
        events[count - 1] == format!("OWNER_COMPLETE slot={slot}"),
        "missing owner completion",
    )?;
    Ok(pin)
}

fn counter(field: &str, prefix: &str) -> Result<u64> {
    let text = field
        .strip_prefix(prefix)
        .ok_or("invalid LAN counter name")?;
    require(
        !text.is_empty() && text.bytes().all(|byte| byte.is_ascii_digit()),
        "invalid LAN counter",
    )?;
    text.parse().map_err(|_| "LAN counter out of range".into())
}

fn lan_counters(line: &str) -> Result<Value> {
    let words = line.split(' ').collect::<Vec<_>>();
    let [sent, dropped, retries] = words.as_slice() else {
        return Err("invalid host LAN counter line".into());
    };
    Ok(json!({
        "sent": counter(sent, "sent=")?,
        "dropped": counter(dropped, "dropped=")?,
        "retries": counter(retries, "retries=")?,
    }))
}
fn lan<const N: usize>(text: &str) -> Result<[Value; N]> {
    text.lines()
        .take(N + 1)
        .map(|line| lan_counters(line.strip_prefix("LAN ").ok_or("invalid LAN prefix")?))
        .collect::<Result<Vec<_>>>()?
        .try_into()
        .map_err(|_| format!("expected exactly {N} LAN counter lines"))
}

struct PhaseReceipt {
    audit: router::Audit,
    lan: [Value; 2],
    owners: Vec<String>,
    voter_exits: Vec<Value>,
    kernel: String,
}

fn phase(root: &Path, phase: Phase, boots: &mut BTreeSet<String>) -> Result<PhaseReceipt> {
    let directory = root.join(phase.name());
    let paths =
        std::array::from_fn::<_, 7, _>(|index| directory.join(format!("node{}.log", index + 1)));
    let logs = paths
        .iter()
        .map(|path| read_log(path).map_err(|error| format!("{}: {error}", path.display())))
        .collect::<Result<Vec<_>>>()?;
    // Verify every process envelope before interpreting role-specific receipts.
    let nodes = logs
        .iter()
        .zip(&paths)
        .enumerate()
        .map(|(index, (text, path))| {
            node_log(text, index + 1).map_err(|error| format!("{}: {error}", path.display()))
        })
        .collect::<Result<Vec<_>>>()?;
    let kernel = nodes[0].kernel;
    for node in &nodes {
        require(
            node.kernel == kernel,
            "kernel identity differs across guests",
        )?;
        require(
            boots.insert(node.boot.to_owned()),
            "boot is reused across guests or phases",
        )?;
    }

    let audit = router::check(&nodes[0].events, phase)
        .map_err(|error| format!("{}: {error}", paths[0].display()))?;
    let mut owners = Vec::with_capacity(3);
    let mut voter_exits = Vec::with_capacity(5);
    for slot in 1..=3 {
        let pin = owner(&nodes[slot].events, phase, slot)
            .map_err(|error| format!("{}: {error}", paths[slot].display()))?;
        require(
            pin == audit.pins[slot - 1],
            &format!("owner slot {slot} pin differs from catalog configuration"),
        )?;
        require(!owners.contains(&pin), "duplicate direct owner pin")?;
        owners.push(pin);
        voter_exits.extend(
            voter::check(&nodes[slot + 3].events, phase, slot)
                .map_err(|error| format!("{}: {error}", paths[slot + 3].display()))?,
        );
    }

    let host = directory.join("host.log");
    let network = read_log(&host)
        .and_then(|text| lan(&text))
        .map_err(|error| format!("{}: {error}", host.display()))?;
    Ok(PhaseReceipt {
        audit,
        lan: network,
        owners,
        voter_exits,
        kernel: kernel.to_owned(),
    })
}

fn check(root: &Path) -> Result<Value> {
    let mut boots = BTreeSet::new();
    let fresh = phase(root, Phase::Fresh, &mut boots)?;
    let reopen = phase(root, Phase::Reopen, &mut boots)?;
    require(
        fresh.kernel == reopen.kernel,
        "kernel identity changed on reopen",
    )?;
    require(
        fresh.audit.config == reopen.audit.config,
        "configuration fingerprint changed on reopen",
    )?;
    require(
        reopen.audit.revision == fresh.audit.revision,
        "catalog revision changed before the reopen race",
    )?;
    require(
        fresh.owners == reopen.owners,
        "owner pins changed by slot on reopen",
    )?;
    Ok(json!({
        "schema": "forge-quorum-guests-v1",
        "unique_boots": boots.len(),
        "kernel": reopen.kernel,
        "config_sha256": reopen.audit.config,
        "owner_pins": reopen.owners,
        "fresh": {
            "catalog_revision": fresh.audit.revision, "lan": fresh.lan, "voter_exits": fresh.voter_exits,
        },
        "reopen": {
            "catalog_revision_before_race": reopen.audit.revision,
            "lan": reopen.lan,
            "voter_exits": reopen.voter_exits,
            "race": reopen.audit.race,
            "catalog_after_race": reopen.audit.post_race,
        },
        "committed_records_before_race": 24,
        "reopen_race_rounds": 8,
        "direct_owner_probe_receipts": 21,
    }))
}

fn run() -> Result<Value> {
    let mut args = std::env::args_os().skip(1);
    let usage = "usage: quorum-guests [outage|pooled-outage|pooled-continuity|pending|pending-legacy|traffic] ROOT";
    let path = args.next().ok_or(usage)?;
    match (args.next(), args.next()) {
        (None, None) => check(Path::new(&path)),
        (Some(dir), None) if path == "outage" => outage::check(Path::new(&dir)),
        (Some(dir), None) if path == "pooled-outage" => outage::pooled(Path::new(&dir), false),
        (Some(dir), None) if path == "pooled-continuity" => outage::pooled(Path::new(&dir), true),
        (Some(dir), None) if path == "pending" => outage::pending(Path::new(&dir), true),
        (Some(dir), None) if path == "pending-legacy" => outage::pending(Path::new(&dir), false),
        (Some(dir), None) if path == "traffic" => traffic::check(Path::new(&dir)),
        _ => Err(usage.into()),
    }
}

fn main() -> ExitCode {
    match run() {
        Ok(receipt) => {
            println!("{receipt}");
            ExitCode::SUCCESS
        }
        Err(error) => {
            eprintln!("quorum-guests: {error}");
            ExitCode::FAILURE
        }
    }
}
