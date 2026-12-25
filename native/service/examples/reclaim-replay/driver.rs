use crate::{Result, local};
use serde_json::{Value, json};
use std::{
    env,
    ffi::OsString,
    fs,
    io::{self, Write},
    path::{Path, PathBuf},
    time::Duration,
};
use tokio::signal::unix::{SignalKind, signal};

#[path = "fixture.rs"]
mod fixture;
#[path = "pass.rs"]
mod pass;

use fixture::{Corpus, Topology};
use pass::{Pass, Strategy};

const USAGE: &str = "usage: reclaim-replay single BINARY [PAIRS=1..4] [small]\n       reclaim-replay batch BINARY [PAIRS=1..4] [small|shared]";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Comparison {
    Single,
    Batch,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Profile {
    Small,
    Shared,
}

fn options(args: &[OsString]) -> Result<(Comparison, PathBuf, usize, Profile)> {
    let [mode, binary, optional @ ..] = args else {
        return Err(USAGE.into());
    };
    let kind = match mode.to_str() {
        Some("single") => Comparison::Single,
        Some("batch") => Comparison::Batch,
        _ => return Err(USAGE.into()),
    };
    let count = match optional
        .first()
        .and_then(|arg| arg.to_str())
        .map(str::as_bytes)
    {
        None if optional.is_empty() => 1,
        Some([count @ b'1'..=b'4']) => usize::from(*count - b'0'),
        _ => return Err(USAGE.into()),
    };
    let profile = match optional.get(1).and_then(|arg| arg.to_str()) {
        None if optional.len() < 2 && kind == Comparison::Single => Profile::Shared,
        None if optional.len() < 2 => Profile::Small,
        Some("small") => Profile::Small,
        Some("shared") if kind == Comparison::Batch => Profile::Shared,
        _ => return Err(USAGE.into()),
    };
    require(!binary.is_empty() && optional.len() <= 2, USAGE)?;
    Ok((kind, binary.into(), count, profile))
}

fn require(condition: bool, message: &str) -> Result<()> {
    if condition {
        Ok(())
    } else {
        Err(message.to_owned().into())
    }
}

fn expectation(actual: &Value, expected: &Value, label: &str) -> Result<()> {
    if actual == expected {
        Ok(())
    } else {
        Err(format!("{label} differs\nexpected {expected}\nreceived {actual}").into())
    }
}

async fn arm(binary: &Path, corpus: &Corpus, strategy: Strategy) -> Result<Value> {
    let topology = Topology::grow(binary, corpus).await?;
    let verified = topology.before(corpus).await?;
    let measurement = Pass::new(&topology, corpus).measure(strategy)?;
    let (audit, physical) = topology.finish(corpus, verified, &measurement).await?;
    let mut report = measurement.report;
    report["space"] = physical;
    report["verified"] = audit;
    Ok(report)
}

fn integer(value: &Value) -> Result<i64> {
    value
        .as_i64()
        .ok_or_else(|| "expected an integral internal benchmark counter".into())
}

fn difference(left: &Value, right: &Value) -> Result<i64> {
    Ok(integer(left)? - integer(right)?)
}

fn time(value: &Value) -> Result<f64> {
    value
        .as_f64()
        .ok_or_else(|| "expected a benchmark duration".into())
}

fn compare(kind: Comparison, baseline: &Value, candidate: &Value) -> Result<Value> {
    expectation(
        &baseline["verified"],
        &candidate["verified"],
        "paired byte evidence",
    )?;
    let a = &baseline["reclamation"];
    let b = &candidate["reclamation"];
    let audit_delta = difference(&a["sourceAudits"], &b["sourceAudits"])?;
    let bytes_delta = difference(
        &a["modeledSourceAuditLogicalBytes"],
        &b["modeledSourceAuditLogicalBytes"],
    )?;
    let wall_delta = time(&a["childWallMs"])? - time(&b["childWallMs"])?;
    if kind == Comparison::Single {
        return Ok(json!({"excessSourceAuditsAtOne": audit_delta,
            "excessModeledSourceAuditLogicalBytesAtOne": bytes_delta, "excessChildWallMsAtOne": wall_delta}));
    }
    let scan_a = &baseline["controls"]["scanOnly"];
    let scan_b = &candidate["controls"]["scanOnly"];
    for field in ["scanned", "inventoryPages"] {
        expectation(&scan_a[field], &scan_b[field], field)?;
    }
    expectation(
        &a["logicalBytesRemoved"],
        &b["logicalBytesRemoved"],
        "logical bytes removed",
    )?;
    for field in ["indexedChunkBytesRemoved", "segmentLengthBytesRecovered"] {
        expectation(&baseline["space"][field], &candidate["space"][field], field)?;
    }
    Ok(
        json!({"fewerApplyCommands": a["commands"].as_array().unwrap().len() - b["commands"].as_array().unwrap().len(),
        "fewerSourceAudits": audit_delta, "lessModeledSourceAuditLogicalBytes": bytes_delta,
        "childWallMsSaved": wall_delta,
        "scanOnlyChildWallMsSaved": time(&scan_a["childWallMs"])? - time(&scan_b["childWallMs"])?,
        "additionalSourceAllocatedBytes": difference(&candidate["space"]["sourceAllocatedBytesDelta"],
            &baseline["space"]["sourceAllocatedBytesDelta"])?}),
    )
}

pub(super) fn run() -> Result<()> {
    let args: Vec<_> = env::args_os().skip(1).take(5).collect();
    let (kind, binary, pairs, profile) = options(&args)?;
    let binary = fs::canonicalize(binary)?;
    require(binary.is_file(), "service executable is not a regular file")?;
    let corpus = Corpus::new(profile)?;
    let machine = local::machine();
    let arch = match env::consts::ARCH {
        "aarch64" => "arm64",
        "x86_64" => "x64",
        other => other,
    };
    let environment = json!({"platform": env::consts::OS, "arch": arch, "release": machine["release"],
        "node": null, "driver": "rust-tonic", "cpu": machine["cpu"], "availableCpus": machine["logicalCpus"],
        "memoryBytes": machine["memoryBytes"], "filesystemType": machine["fsType"], "binarySha256": local::binary_hash(&binary)?});
    let mut stdout = io::stdout().lock();
    let strategies = match kind {
        Comparison::Single => [Strategy::Budget(1), Strategy::Budget(8)],
        Comparison::Batch => [Strategy::OnePage, Strategy::Batch],
    };
    tokio::runtime::Builder::new_current_thread().enable_all().build()?.block_on(async {
        let mut interrupt = signal(SignalKind::interrupt())?;
        let mut terminate = signal(SignalKind::terminate())?;
        for pair in 1..=pairs {
            let order = if pair % 2 == 0 { [1, 0] } else { [0, 1] };
            let mut trials = Vec::with_capacity(2);
            for index in order {
                let result = tokio::select! {
                    biased;
                    _ = interrupt.recv() => return Err("interrupted by SIGINT".into()),
                    _ = terminate.recv() => return Err("interrupted by SIGTERM".into()),
                    result = tokio::time::timeout(Duration::from_secs(240), arm(&binary, &corpus, strategies[index])) => result??,
                };
                trials.push(result);
            }
            let comparison = compare(kind, &trials[order[0]], &trials[order[1]])?;
            let workload_version = match (kind, profile) {
                (Comparison::Batch, _) => "native-reclaim-batch-cost-v1",
                (Comparison::Single, Profile::Shared) => "native-reclaim-cost-v1",
                (Comparison::Single, Profile::Small) => "native-reclaim-small-cost-v1",
            };
            let mut report = json!({"workloadVersion": workload_version, "pair": pair, "environment": environment,
                "workload": corpus.report(), "trials": trials, "comparison": comparison});
            if kind == Comparison::Batch {
                report["profile"] = json!(if profile == Profile::Small { "small" } else { "shared" });
            }
            writeln!(stdout, "{report}")?;
            stdout.flush()?;
        }
        Ok(())
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn historical_profile_defaults_and_bounds() {
        let parse =
            |args: &[&str]| options(&args.iter().copied().map(OsString::from).collect::<Vec<_>>());
        assert_eq!(parse(&["single", "service"]).unwrap().3, Profile::Shared);
        assert_eq!(parse(&["batch", "service", "4"]).unwrap().3, Profile::Small);
        assert_eq!(
            parse(&["batch", "service", "4", "shared"]).unwrap().3,
            Profile::Shared
        );
        assert!(parse(&["single", "service", "1", "shared"]).is_err());
        assert!(parse(&["batch", "service", "5"]).is_err());
        assert!(parse(&["batch", "service", "01"]).is_err());
    }
}
