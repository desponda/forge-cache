//! Verify saved receipts from the fixed seven-guest catalog drill.
#![forbid(unsafe_code)]

#[path = "quorum-guests/router.rs"]
mod router;
#[cfg(test)]
#[path = "quorum-guests/tests.rs"]
mod tests;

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

fn node_log(text: &str, id: usize) -> Result<(&str, Vec<&str>)> {
    let mut lines = text.lines();
    let prefix = format!("id={id} groups=2 boot=");
    let boot = lines
        .next()
        .and_then(|line| line.strip_prefix(&prefix))
        .filter(|candidate| boot_id(candidate))
        .ok_or("missing or invalid first guest identity")?;
    require(
        lines.next_back() == Some(EXIT),
        "missing clean final VM exit",
    )?;
    let mut events = Vec::new();
    for line in lines {
        require(
            !line.starts_with("id=") && !line.starts_with("FORGE_VM_EXIT"),
            "duplicate guest identity or earlier VM exit",
        )?;
        if line.starts_with('{')
            || ["ROUTER_", "VOTER_", "OWNER_", "REQUEST_", "CONFIG_SHA256"]
                .iter()
                .any(|prefix| line.starts_with(prefix))
        {
            events.push(line);
        }
    }
    Ok((boot, events))
}

fn role(events: &[&str], phase: Phase, id: usize) -> Result<Option<String>> {
    if id <= 4 {
        let slot = id - 1;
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
        let [original, refused, complete] = events else {
            return Err("expected two direct owner checks and completion".into());
        };
        let pin = router::owner_audit(original, 0)?;
        if slot == 3 {
            router::probe(&mut [*refused].iter(), "missing", 19_090, 1 << 31, 24)?;
        } else {
            require(
                router::owner_audit(refused, 1 << 31)? == pin,
                "owner pin changed between direct checks",
            )?;
        }
        require(
            *complete == format!("OWNER_COMPLETE slot={slot}"),
            "missing owner completion",
        )?;
        return Ok(Some(pin));
    }

    let slot = id - 4;
    let mut expected = vec![format!("VOTER_READY slot={slot}")];
    if phase.fresh() && slot < 3 {
        expected.push(format!("VOTER_DOWN slot={slot}"));
        expected.push(format!("VOTER_REJOINED slot={slot}"));
    }
    expected.push(format!("VOTER_FINISHED slot={slot}"));
    require(
        events
            .iter()
            .copied()
            .eq(expected.iter().map(String::as_str)),
        "unexpected voter transition",
    )?;
    Ok(None)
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

fn lan(text: &str) -> Result<[Value; 2]> {
    let rows = text.lines().collect::<Vec<_>>();
    let [first, second] = rows.as_slice() else {
        return Err("expected exactly two LAN counter lines".into());
    };
    let parse = |line: &str| -> Result<Value> {
        let words = line.split(' ').collect::<Vec<_>>();
        let ["LAN", sent, dropped, retries] = words.as_slice() else {
            return Err("invalid host LAN counter line".into());
        };
        Ok(json!({
            "sent": counter(sent, "sent=")?,
            "dropped": counter(dropped, "dropped=")?,
            "retries": counter(retries, "retries=")?,
        }))
    };
    Ok([parse(first)?, parse(second)?])
}

struct PhaseReceipt {
    audit: router::Audit,
    lan: [Value; 2],
    owners: Vec<String>,
}

fn phase(root: &Path, phase: Phase, boots: &mut BTreeSet<String>) -> Result<PhaseReceipt> {
    let directory = root.join(phase.name());
    let mut receipt = None;
    let mut owners = Vec::with_capacity(3);
    for id in 1..=7 {
        let path = directory.join(format!("node{id}.log"));
        let mut inspect = || -> Result<()> {
            let text = read_log(&path)?;
            let (boot, events) = node_log(&text, id)?;
            require(
                boots.insert(boot.to_owned()),
                "boot is reused across guests or phases",
            )?;
            if id == 1 {
                receipt = Some(router::check(&events, phase)?);
            } else if let Some(pin) = role(&events, phase, id)? {
                require(!owners.contains(&pin), "duplicate direct owner pin")?;
                owners.push(pin);
            }
            Ok(())
        };
        inspect().map_err(|error| format!("{}: {error}", path.display()))?;
    }
    let host = directory.join("host.log");
    let network = read_log(&host)
        .and_then(|text| lan(&text))
        .map_err(|error| format!("{}: {error}", host.display()))?;
    Ok(PhaseReceipt {
        audit: receipt.expect("checked router node"),
        lan: network,
        owners,
    })
}

fn check(root: &Path) -> Result<Value> {
    let mut boots = BTreeSet::new();
    let fresh = phase(root, Phase::Fresh, &mut boots)?;
    let reopen = phase(root, Phase::Reopen, &mut boots)?;
    require(
        fresh.audit.config == reopen.audit.config,
        "configuration fingerprint changed on reopen",
    )?;
    require(
        reopen.audit.revision >= fresh.audit.revision,
        "catalog revision regressed on reopen",
    )?;
    require(
        fresh.owners == reopen.owners,
        "owner pins changed by slot on reopen",
    )?;
    Ok(json!({
        "schema": "forge-quorum-guests-v1",
        "unique_boots": boots.len(),
        "config_sha256": reopen.audit.config,
        "fresh": {"catalog_revision": fresh.audit.revision, "lan": fresh.lan},
        "reopen": {"catalog_revision_before_race": reopen.audit.revision, "lan": reopen.lan},
        "committed_records_before_race": 24,
        "reopen_race_rounds": 8,
        "direct_owner_probe_receipts": 12,
    }))
}

fn run() -> Result<Value> {
    let mut args = std::env::args_os().skip(1);
    let path = args.next().ok_or("usage: quorum-guests ROOT")?;
    require(args.next().is_none(), "usage: quorum-guests ROOT")?;
    check(Path::new(&path))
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
