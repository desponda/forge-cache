use super::*;

fn schedule_fixture(order: &[&str]) -> String {
    order.iter().map(|tag| {
        let build = if tag.starts_with('u') { "a" } else { "b" }.repeat(64);
        format!("{build}  bin/forge-service\n{tag}exp complete\n{{truncated progress\n{tag}re complete\n{tag}au complete\n")
    }).collect()
}

#[test]
fn requires_complete_adjacent_pairs_and_one_build_per_variant() {
    let order = ["u1", "p1", "p2", "u2", "u3", "p3"];
    let valid = schedule_fixture(&order);
    assert_eq!(
        schedule(&valid)
            .unwrap()
            .iter()
            .map(|(tag, _)| *tag)
            .collect::<Vec<_>>(),
        order
    );
    for bad in [
        schedule_fixture(&order[..5]),
        schedule_fixture(&["u1", "p1", "p2", "u3", "u2", "p3"]),
        schedule_fixture(&["u1", "p1", "p2", "u2", "u3", "p2"]),
        valid.replacen("p2au complete\n", "", 1),
        valid.replacen(&"a".repeat(64), &"c".repeat(64), 1),
        valid.replace(&"b".repeat(64), &"a".repeat(64)),
    ] {
        assert!(schedule(&bad).is_err());
    }
}

#[test]
fn rejects_wrong_node_slot_and_missing_clean_exit() {
    let audit_router = "id=1 groups=2 boot=623f06e8-9363-459a-b884-685e5a6ea7ac\nROUTER_COMPLETE\nFORGE_VM_EXIT=0\n";
    assert!(logs::node(audit_router, 1, Phase::Audit).is_ok());
    assert!(logs::node(audit_router, 2, Phase::Audit).is_err());
    assert!(
        logs::node(
            &audit_router.replace("FORGE_VM_EXIT=0", "FORGE_VM_EXIT=1"),
            1,
            Phase::Audit
        )
        .is_err()
    );
    assert!(
        logs::node(
            &audit_router.replace("FORGE_VM_EXIT=0", "FORGE_VM_EXIT=1\nFORGE_VM_EXIT=0"),
            1,
            Phase::Audit
        )
        .is_err()
    );
}

#[test]
fn refuses_a_self_consistent_forged_placement_count() {
    let profile = evidence::Profile {
        seed: 512,
        reads: 128,
        writes: 64,
        after: 64,
    };
    let expected = Expected::new(profile).unwrap();
    let audit = |first, count: u64, original, incoming| {
        let bytes = count * evidence::BLOB_BYTES;
        logs::Event::Load(json!({
            "mode":"audit-append", "workload":"guest-load-v1", "port":19090,
            "first":first, "count": count, "blobBytes":evidence::BLOB_BYTES, "totalBytes":bytes,
            "batchItems":16,"rpcCalls":count.div_ceil(16),"elapsedMs":100,
            "rpcMs":{"p50":1,"p95":1,"p99":1},
            "group":1,"groups":2,"weight":1,"bucketCounts":[32768,32768],
            "expectation":"selected-final-group-only","passed":true,
            "expectedGroupCounts":[original,incoming],
            "present":incoming,"expectedPresent":incoming,"notFound":original,"expectedAbsent":original,
            "verifiedBytes":incoming * evidence::BLOB_BYTES,
        }))
    };
    let later = || audit(576, 64, 32, 32);
    assert_eq!(
        expected
            .audit(&[audit(0, 576, 272, 304), later()], 1)
            .unwrap(),
        (336, 304)
    );
    assert!(
        expected
            .audit(&[audit(0, 576, 273, 303), later()], 1)
            .is_err()
    );
}
