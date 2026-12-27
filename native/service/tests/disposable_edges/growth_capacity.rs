//! Live capacity samples the current CAS write roster, including outages.
use super::{
    Blob, Client, Code, START, TestRoot, command, lose, member_list, prepare, process,
    restart_ports, setup, start_owner, stop,
};
use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};
use std::{fs, io::ErrorKind, path::Path, process::Command, time::Duration};
use tokio::time::timeout;

const SIZES: [usize; 3] = [257, 389, 521];
const TOTAL_FIELDS: [&str; 3] = [
    "indexed_chunk_bytes",
    "payload_allocated_bytes",
    "index_allocated_bytes",
];

fn live(verb: &str, map: &Path, state: &Path) -> Command {
    let mut cmd = command();
    cmd.arg(verb).arg(map).arg(state);
    cmd
}

fn capacity(map: &Path, state: &Path, strict: bool, exit_code: i32) -> Value {
    let mut cmd = live("disposable-live-capacity", map, state);
    if strict {
        cmd.arg("--require-writable");
    }
    let out = process::output(&mut cmd, START, 8192).expect("bounded live capacity response");
    assert_eq!(out.status.code(), Some(exit_code), "{out:?}");
    if exit_code != 0 {
        assert!(
            String::from_utf8_lossy(&out.stderr).contains(
                "disposable capacity requires every pinned owner to report a writable segment"
            ),
            "{out:?}"
        );
    }
    let text = std::str::from_utf8(&out.stdout).unwrap();
    let line = text
        .strip_suffix('\n')
        .expect("capacity report even on strict refusal");
    assert!(!line.contains('\n'), "{text:?}");
    serde_json::from_str(line).expect("one capacity report")
}

fn check_capacity(report: &Value, placement: &Value, expected: &[Option<usize>]) {
    assert_eq!(&report["placement"], placement);
    let writes = &report["write_owners"];
    let observed = expected.iter().flatten().count();
    let complete = observed == expected.len();
    assert_eq!(writes["schema"], "forge-disposable-capacity-v1");
    assert_eq!(writes["copies"], 1);
    assert_eq!(writes["complete"], complete);
    assert_eq!(writes["observed_owners"], observed);
    let rows = writes["owners"].as_array().unwrap();
    assert_eq!(rows.len(), expected.len());

    for (slot, (row, size)) in rows.iter().zip(expected).enumerate() {
        assert_eq!(row["slot"], slot);
        if let Some(size) = size {
            let capacity = &row["capacity"];
            let size = size.to_string();
            assert_eq!(row["status"], "ok", "{row}");
            assert_eq!(capacity["segment_writable"], true);
            assert_eq!(capacity["objects"]["used"], "1");
            assert_eq!(capacity["committed_end_bytes"], size);
            assert_eq!(capacity["indexed_chunk_bytes"], size);
        } else {
            assert!(
                matches!(row["status"].as_str(), Some("transport_error" | "timeout")),
                "{row}"
            );
            assert_eq!(row.get("capacity"), Some(&Value::Null));
        }
    }

    let totals = &writes["totals"];
    if complete {
        let indexed: usize = expected.iter().flatten().sum();
        assert_eq!(totals["indexed_chunk_bytes"], indexed.to_string());
        // File allocations are fresh observations and may change on reopen.
        // Sum the complete set of observed rows, using the full integer range.
        for &field in &TOTAL_FIELDS[1..] {
            let sum = rows
                .iter()
                .map(|row| {
                    row["capacity"][field]
                        .as_str()
                        .unwrap()
                        .parse::<u128>()
                        .unwrap()
                })
                .sum::<u128>();
            assert_eq!(totals[field], sum.to_string(), "{field}");
        }
    } else {
        assert_eq!(
            *totals,
            json!({
                "indexed_chunk_bytes": null,
                "payload_allocated_bytes": null,
                "index_allocated_bytes": null,
            })
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn disposable_live_capacity_samples_only_current_writers_and_recovers_exact_totals() {
    timeout(Duration::from_secs(90), exercise())
        .await
        .expect("disposable live capacity fixture deadline");
}

async fn exercise() {
    let root = TestRoot::new().unwrap();
    let map = root.path().join("layout");
    let state = root.path().join("growth-state");
    let dirs = ["base", "added-a", "added-b"].map(|name| root.store(name).unwrap());
    let pins = dirs.each_ref().map(|dir| prepare(dir));
    let [base, first, second, ac_a, ac_b] = restart_ports::reserve().unwrap();
    let action_ports = [&ac_a, &ac_b].map(|s| s.local_addr().unwrap().port());
    let [base_port, first_port, second_port] =
        [&base, &first, &second].map(|s| s.local_addr().unwrap().port());
    // Action endpoints are inert. Capacity should never dial either one.
    for listener in [&ac_a, &ac_b] {
        listener.set_nonblocking(true).unwrap();
    }
    let action_pins = [format!("{:064x}", 1), format!("{:064x}", 2)];
    setup(
        command()
            .arg("disposable-layout")
            .arg(&map)
            .arg(format!("{base_port}={}", pins[0]))
            .arg(member_list(action_ports, &action_pins)),
    );
    let original_map = fs::read(&map).unwrap();
    let base_sha = format!("{:x}", Sha256::digest(&original_map));
    setup(&mut live("disposable-live-init", &map, &state));

    let [base, first, second] = [
        start_owner(&root, &dirs[0], restart_ports::release(base), true),
        start_owner(&root, &dirs[1], restart_ports::release(first), true),
        start_owner(&root, &dirs[2], restart_ports::release(second), true),
    ];
    let blobs = SIZES.map(|size| Blob::new(&vec![0x5a; size]));
    for (service, blob) in [&base, &first, &second].into_iter().zip(&blobs) {
        Client::new(service).put(&[blob]).await;
    }

    let base_report = json!({
        "phase": "base",
        "base_sha256": base_sha,
        "stage_sha256": null,
        "original_owners": 1,
        "target_owners": 1,
        "moved_buckets": 0,
        "total_buckets": 65_536,
    });
    check_capacity(
        &capacity(&map, &state, true, 0),
        &base_report,
        &[Some(SIZES[0])],
    );

    let added = format!("{first_port}={},{second_port}={}", pins[1], pins[2]);
    let prepared: Value = serde_json::from_str(&setup(
        live("disposable-live-prepare", &map, &state).arg(added),
    ))
    .unwrap();
    assert_eq!(prepared["phase"], "prepared");
    assert_eq!(prepared["base_sha256"], base_sha);
    assert_eq!(prepared["original_owners"], 1);
    assert_eq!(prepared["target_owners"], 3);
    // The added stores already have distinct, nonzero data. Their bytes
    // cannot be included in the current write roster during prepare.
    check_capacity(
        &capacity(&map, &state, true, 0),
        &prepared,
        &[Some(SIZES[0])],
    );

    let active: Value = serde_json::from_str(&setup(
        live("disposable-live-activate", &map, &state)
            .arg(prepared["stage_sha256"].as_str().unwrap()),
    ))
    .unwrap();
    let mut expected_active = prepared;
    expected_active["phase"] = json!("active");
    assert_eq!(active, expected_active);
    let complete = SIZES.map(Some);
    check_capacity(&capacity(&map, &state, true, 0), &active, &complete);

    // Lose the middle slot to detect truncation or compaction of the roster.
    lose(first).await;
    let partial = [Some(SIZES[0]), None, Some(SIZES[2])];
    check_capacity(&capacity(&map, &state, false, 0), &active, &partial);
    check_capacity(&capacity(&map, &state, true, 1), &active, &partial);

    let first = start_owner(&root, &dirs[1], first_port, true);
    check_capacity(&capacity(&map, &state, true, 0), &active, &complete);
    Client::new(&first).read(&[&blobs[1]], &[Code::Ok]).await;

    for listener in [ac_a, ac_b] {
        assert_eq!(listener.accept().unwrap_err().kind(), ErrorKind::WouldBlock);
    }
    assert_eq!(fs::read(&map).unwrap(), original_map);
    for service in [base, first, second] {
        stop(service);
    }
}
