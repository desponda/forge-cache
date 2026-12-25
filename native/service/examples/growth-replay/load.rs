use super::*;
use serde_json::json;
use std::collections::BTreeSet;

const RATE: usize = 64;
const BUDGET: usize = 4096;
const WEIGHT: u16 = 2;
const SEED: usize = 1024;
const LATE: usize = 64;
const PAGE: usize = 8;
const LIMIT: Duration = Duration::from_secs(120);

fn bytes(items: &[&Blob]) -> usize {
    items.iter().map(|blob| blob.data.len()).sum()
}

fn cohort() -> Vec<Blob> {
    let sizes = [4096, 16384, 65536];
    (0..SEED + LATE)
        .map(|i| Blob::new(&format!("forge-growth-load-v1/{i}"), sizes[i % 3]))
        .collect()
}

pub(super) async fn run(binary: &Path) -> Result<Value> {
    let items = cohort();
    let all: Vec<_> = items.iter().collect();
    require(
        items
            .iter()
            .map(|item| item.key)
            .collect::<BTreeSet<_>>()
            .len()
            == items.len(),
        "load fixture contains duplicate digests",
    )?;
    let placement = oracle::Placement::initial(2)?.append(WEIGHT)?;
    let moves = |blob: &Blob| placement.route(&blob.key) == 2;
    let moved: Vec<_> = all.iter().copied().filter(|item| moves(item)).collect();
    let seed_moved: Vec<_> = all[..SEED]
        .iter()
        .copied()
        .filter(|item| moves(item))
        .collect();
    let late_moved: Vec<_> = all[SEED..]
        .iter()
        .copied()
        .filter(|item| moves(item))
        .collect();
    require(
        !seed_moved.is_empty() && !late_moved.is_empty() && moved.len() < items.len(),
        "degenerate placement in load corpus",
    )?;

    let fresh = trial(binary, &all, &moved, None, moves).await?;
    let staged = trial(
        binary,
        &all,
        &moved,
        Some((&seed_moved, &late_moved)),
        moves,
    )
    .await?;
    Ok(json!({
        "workload": "native-growth-load-v1",
        "weights": [1, 1, WEIGHT],
        "replicas": 3,
        "prefillMiBPerSecond": RATE,
        "seededObjects": SEED,
        "lateObjects": LATE,
        "logicalBytes": bytes(&all),
        "movedObjects": moved.len(),
        "movedLogicalBytes": bytes(&moved),
        "fresh": fresh,
        "staged": staged,
    }))
}

async fn trial(
    binary: &Path,
    all: &[&Blob],
    moved: &[&Blob],
    staged: Option<(&[&Blob], &[&Blob])>,
    moves: impl Fn(&Blob) -> bool,
) -> Result<Value> {
    let lab = Lab::new(binary, false)?;
    let sources = lab.directories("source", 6)?;
    let targets = lab.directories("target", 3)?;
    let owners = lab.owners(&sources, &[], staged.is_some())?;
    let mut ports: Vec<_> = owners.iter().map(|owner| owner.port).collect();
    let mut router = lab.router(0, &ports)?;
    let router_port = router.port;
    write(&mut router, &all[..SEED], PAGE).await?;
    let added = lab.scratch_ports("port")?;
    let target_triple = triple(&added);
    let transfer = |op| {
        let mut command = lab.command();
        command
            .env("FORGE_PREFILL_MIB_PER_SECOND", RATE.to_string())
            .arg(op)
            .arg(&lab.action)
            .arg(WEIGHT.to_string())
            .arg(&target_triple);
        command
    };

    let prefill = if let Some((seed_moved, _)) = staged {
        let mut command = transfer("prefill");
        command.arg(BUDGET.to_string()).args(&targets);
        let (output, ms) = lab.report(command, LIMIT).await?;
        let prefix = format!(
            "copied={} logical_bytes={} budget_exhausted=false pages=",
            seed_moved.len(),
            bytes(seed_moved)
        );
        let pages = output
            .strip_prefix(&prefix)
            .ok_or_else(|| io::Error::other(format!("unexpected prefill report: {output}")))?;
        require(
            !pages.is_empty() && pages.bytes().all(|byte| byte.is_ascii_digit()),
            format_args!("unexpected prefill page count: {output}"),
        )?;
        require(
            pages.parse::<u64>()? != 0,
            "prefill copied objects without a page",
        )?;
        json!({"ms": ms, "objects": seed_moved.len(), "logicalBytes": bytes(seed_moved)})
    } else {
        Value::Null
    };

    write(&mut router, &all[SEED..], PAGE).await?;
    router.stop()?;
    stop_all(owners)?;
    let offline = staged.map_or(moved, |(_, late)| late);
    let mut command = transfer(if staged.is_some() {
        "finish-growth"
    } else {
        "grow"
    });
    command.args(&sources).args(&targets);
    let (output, ms) = lab.report(command, LIMIT).await?;
    let scanned = all.len() * 3;
    let expected = growth_report(2, scanned, moved.len(), bytes(moved), offline.len());
    require(
        output == expected,
        format_args!("growth report {output:?}, expected {expected:?}"),
    )?;

    let owners = lab.owners(&sources, &ports, false)?;
    let mut new_owners = lab.owners(&targets, &added, false)?;
    ports.extend(added);
    let mut expanded = lab.router(router_port, &ports)?;
    read(&mut expanded, all, PAGE, |_, _| true).await?;
    for owner in &mut new_owners {
        read(owner, all, PAGE, |_, item| moves(item)).await?;
    }
    expanded.stop()?;
    stop_all(new_owners)?;
    stop_all(owners)?;
    Ok(json!({
        "prefill": prefill,
        "offline": { "ms": ms, "objects": offline.len(), "logicalBytes": bytes(offline), "scannedEntries": scanned }
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn historical_load_corpus_and_movement_match() {
        let items = cohort();
        let placement = oracle::Placement::initial(2)
            .unwrap()
            .append(WEIGHT)
            .unwrap();
        let moved: Vec<_> = items
            .iter()
            .filter(|item| placement.route(&item.key) == 2)
            .collect();
        assert_eq!(
            items.iter().map(|item| item.data.len()).sum::<usize>(),
            31_158_272
        );
        assert_eq!(moved.len(), 556);
        assert_eq!(bytes(&moved), 15_978_496);
        assert_eq!(
            items[..SEED]
                .iter()
                .filter(|item| placement.route(&item.key) == 2)
                .count(),
            524
        );
    }
}
