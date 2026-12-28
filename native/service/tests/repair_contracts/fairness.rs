use super::*;
use std::collections::HashSet;
use tokio::time::Instant;

const GROUPS: usize = 4;
const BYTES: usize = 1024;
const RECOVERABLE: usize = 8;
const RECOVERY_MS: u128 = 25_000;

#[tokio::test]
async fn offline_digest_prefix_does_not_starve_other_repair_groups() {
    let blocked_first =
        std::env::var_os("FORGE_TEST_REPAIR_BLOCKED_FIRST").is_some_and(|value| value == "1");
    let mut profiles = Vec::new();
    for blocked in [blocked_first, !blocked_first] {
        profiles.push(
            timeout(Duration::from_secs(60), profile(blocked))
                .await
                .expect("repair fairness profile deadline"),
        );
    }
    let control = profiles
        .iter()
        .find(|profile| profile["blocked"] == false)
        .unwrap();
    let blocked = profiles
        .iter()
        .find(|profile| profile["blocked"] == true)
        .unwrap();
    println!(
        "{}",
        json!({
            "workload": "forge-repair-fairness-v1", "driver": "rust",
            "platform": std::env::consts::OS, "arch": std::env::consts::ARCH,
            "sampleIntervalMs": SAMPLE.as_millis(), "recoveryBudgetMs": RECOVERY_MS,
            "observedCompletionDifferenceMs": blocked["allCompletedMs"].as_i64().unwrap()
                - control["allCompletedMs"].as_i64().unwrap(),
            "profiles": profiles
        })
    );
}

fn cohort(group: usize, count: usize) -> Vec<Blob> {
    let blobs: Vec<_> = (0..8192u32)
        .map(|nonce| {
            let mut data = vec![group as u8; BYTES];
            data[..4].copy_from_slice(&nonce.to_le_bytes());
            Blob::new(data)
        })
        .filter(|blob| {
            usize::from(blob.prefix) % GROUPS == group
                && if group == 0 {
                    blob.prefix < 64
                } else {
                    blob.prefix >= 192
                }
        })
        .take(count)
        .collect();
    assert_eq!(blobs.len(), count);
    blobs
}

fn counter(body: &str, name: &str) -> u64 {
    let prefix = format!("{name} ");
    let mut matches = body.lines().filter_map(|row| row.strip_prefix(&prefix));
    let value = matches
        .next()
        .unwrap_or_else(|| panic!("missing metric {name}"));
    assert!(
        matches.next().is_none() && value.bytes().all(|byte| byte.is_ascii_digit()),
        "{name}: {value}"
    );
    value.parse().unwrap()
}

fn counters(body: &str, name: &str) -> [u64; GROUPS] {
    std::array::from_fn(|group| {
        counter(
            body,
            &format!("forge_mirror_{name}_total{{group=\"{group}\"}}"),
        )
    })
}

async fn reads(owners: &[Node]) -> Vec<u64> {
    let mut loads = Vec::new();
    for owner in owners {
        let body = metrics_http::scrape(owner.metrics.unwrap()).await;
        assert_eq!(
            counter(&body, "forge_cache_bytestream_reads_total{role=\"joined\"}"),
            0
        );
        loads.push(counter(
            &body,
            "forge_cache_bytestream_reads_total{role=\"origin\"}",
        ));
    }
    loads
}

fn report(counts: [usize; GROUPS]) -> Value {
    status_report(&counts.map(|count| (count, count * BYTES)))
}

async fn profile(blocked: bool) -> Value {
    let root = Fixture::new(Duration::from_secs(60));
    let actions = root.store("actions");
    let mut owners: Vec<_> = (0..GROUPS * 3)
        .map(|slot| Node::owner(&root, slot, true))
        .collect();
    let mut router_node = router(
        &root,
        &actions,
        &owners,
        Ports::Fresh { inventory: true },
        true,
    );
    let metrics = router_node.metrics.unwrap();
    let client = Client::connect(&router_node).await;
    let counts = [if blocked { 48 } else { 0 }, RECOVERABLE, RECOVERABLE, 0];
    let ledger: [Vec<_>; GROUPS] =
        std::array::from_fn(|group| cohort(group, if group == 3 { 1 } else { counts[group] }));
    assert_eq!(
        ledger
            .iter()
            .flatten()
            .map(|blob| &blob.digest.hash)
            .collect::<HashSet<_>>()
            .len(),
        ledger.iter().map(Vec::len).sum::<usize>()
    );

    for slot in [0, 3, 6] {
        owners[slot].crash();
    }
    for blobs in &ledger {
        if !blobs.is_empty() {
            client.put(blobs).await;
        }
    }
    assert_eq!(
        counters(&metrics_http::scrape(metrics).await, "degraded_write_items"),
        counts.map(|count| count as u64)
    );
    expect_report(&actions, report(counts), false, false).await;
    for (slot, owner) in owners
        .iter()
        .enumerate()
        .filter(|(i, _)| ![0, 3, 6].contains(i))
    {
        Client::connect(owner)
            .await
            .verify(&ledger[slot / 3], true)
            .await;
    }
    router_node.crash();
    drop(client);

    for slot in [3, 6] {
        owners[slot].rejoin(&root);
        Client::connect(&owners[slot])
            .await
            .verify(&ledger[slot / 3], false)
            .await;
    }
    let before = reads(&owners[1..]).await;
    assert_eq!(before, [0; 11], "ByteStream loads before recovery");
    let started = Instant::now();
    router_node = router(
        &root,
        &actions,
        &owners,
        Ports::Restart(&router_node),
        false,
    );
    let mut previous = [0; GROUPS];
    let mut previous_failures = 0;
    let mut previous_issued = started;
    let mut samples = Vec::new();
    let mut blocked_before_recovery = 0;
    loop {
        let issued = Instant::now();
        let body = metrics_http::scrape(metrics).await;
        let completed = counters(&body, "repair_completions");
        let failed = counters(&body, "repair_failures");
        let observed = Instant::now();
        assert!(
            observed.duration_since(started).as_millis() <= RECOVERY_MS,
            "blocked={blocked}: {completed:?}, {failed:?}"
        );
        assert_eq!(counters(&body, "degraded_write_items"), [0; GROUPS]);
        assert_eq!([completed[0], completed[3]], [0, 0]);
        for group in [1, 2] {
            assert!((previous[group]..=RECOVERABLE as u64).contains(&completed[group]));
        }
        assert_eq!(failed[1..], [0, 0, 0]);
        assert!(failed[0] >= previous_failures);
        assert!(
            u128::from(failed[0] - previous_failures)
                <= 1 + observed.duration_since(previous_issued).as_millis() / 100
        );
        if !blocked {
            assert_eq!(failed[0], 0);
        }
        samples.push(
            json!({"issuedMs": issued.duration_since(started).as_millis(),
            "observedMs": observed.duration_since(started).as_millis(), "completed": completed,
            "failed": failed}),
        );
        if completed[1..3] == [0; 2] {
            blocked_before_recovery = failed[0];
        }
        if completed[1..3] == [RECOVERABLE as u64; 2] && (!blocked || failed[0] > 0) {
            break;
        }
        previous = completed;
        previous_failures = failed[0];
        previous_issued = issued;
        sleep(SAMPLE).await;
    }
    expect_report(&actions, report([counts[0], 0, 0, 0]), false, false).await;
    let observed = reads(&owners[1..]).await;
    assert_eq!(
        observed,
        [0, 0, 16, 8, 8, 16, 8, 8, 0, 0, 0],
        "owner ByteStream loads"
    );
    for (slot, owner) in owners.iter().enumerate().skip(1) {
        Client::connect(owner)
            .await
            .verify(&ledger[slot / 3], true)
            .await;
    }
    router_node.crash();
    let first_completion = [1, 2].map(|group| {
        samples
            .iter()
            .find(|sample| sample["completed"][group].as_u64().unwrap() > 0)
            .unwrap()["observedMs"]
            .as_u64()
            .unwrap()
    });
    let all_completed = samples
        .iter()
        .find(|sample| {
            sample["completed"][1] == RECOVERABLE && sample["completed"][2] == RECOVERABLE
        })
        .unwrap()["observedMs"]
        .as_u64()
        .unwrap();
    json!({
        "blocked": blocked,
        "acknowledgements": ledger.each_ref().map(Vec::len),
        "retainedDebt": [counts[0], 0, 0, 0],
        "ownerReadLoads": observed,
        "blockedBeforeRecovery": blocked_before_recovery,
        "firstCompletionMs": first_completion,
        "allCompletedMs": all_completed,
        "samples": samples,
    })
}
