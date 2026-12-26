use super::*;
use crate::frontend::cluster::catalog::capacity::{catalog_quotas, owner_group, quota};
use crate::frontend::cluster::catalog::record::Usage;
use crate::wire::forge::migration::v1::{CapacityQuota, CapacityResponse};
use serde_json::json;

fn disk() -> CapacityResponse {
    let quota = |limit, used| {
        Some(CapacityQuota {
            limit,
            used,
            remaining: limit - used,
        })
    };
    CapacityResponse {
        bytes: quota(100, 40),
        objects: quota(8, 3),
        parts: quota(10, 4),
        committed_end_bytes: 40,
        segment_writable: true,
        payload_filesystem_available_bytes: Some(u64::MAX),
        index_filesystem_available_bytes: Some(52),
        ..CapacityResponse::default()
    }
}

fn observation(two_copy: bool) -> Observation {
    let reads = [Ok(disk()), Ok(disk()), Ok(disk())];
    let (complete, group) = owner_group(0, [19101, 19102, 19103], 1, 65_536, reads);
    Observation {
        complete,
        rebuilding: None,
        report: json!({
            "state":"active", "generation":7, "revision":42, "acks": if two_copy { 2 } else { 3 },
            "groups":[group], "destination":null,
            "catalog": catalog_quotas(Usage::default(), two_copy.then_some(3)).unwrap(),
            "replacement_history": two_copy.then(|| quota(1, 32).unwrap()),
            "repair_admission":two_copy,
        }),
    }
}

#[test]
fn active_reports_exact_quota_units_and_distinguishes_policy() {
    let active = render(&observation(true)).unwrap();
    for expected in [
        "active | generation 7 | CONFIG revision 42 | required ACKs: 2",
        "Capacity observation: complete",
        "Pending repairs: 3 / 4096",
        "Replacement history: 1 / 32 used (31 slots remaining)",
        "Group quota minima: 60 B, 5 objects, 6 parts",
        "Group filesystem minima: payload 18446744073709551615 B, index 52 B",
        "Port 19103: pinned sample",
    ] {
        assert!(active.contains(expected), "{expected}: {active}");
    }
    let strict = render(&observation(false)).unwrap();
    assert!(strict.contains("required ACKs: 3"));
    assert!(strict.contains("disabled in three-ACK mode"));
    assert!(!strict.contains("admission enabled"));
}

#[test]
fn partial_observation_preserves_known_limits_without_leaking_fields() {
    let mut observation = observation(true);
    let mut full = disk();
    full.bytes = Some(CapacityQuota {
        limit: 40,
        used: 40,
        remaining: 0,
    });
    full.payload_filesystem_available_bytes = Some(0);
    full.index_filesystem_available_bytes = None;
    let mut fenced = disk();
    fenced.segment_writable = false;
    let (complete, group) = owner_group(
        0,
        [19101, 19102, 19103],
        1,
        65_536,
        [Err("identity_mismatch"), Ok(full), Ok(fenced)],
    );
    observation.complete = complete;
    observation.report["groups"][0] = group;
    observation.report["groups"][0]["owners"][0]["expected_member"] = json!("private pin");
    observation.report["groups"][0]["owners"][1]["capacity"]["path"] = json!("/private/home");
    let text = render(&observation).unwrap();
    assert!(text.contains("Capacity observation: incomplete"));
    assert!(text.contains("Group quota minima: unknown"));
    assert!(text.contains("Port 19101: identity mismatch; capacity unknown"));
    assert!(text.contains("Port 19102: pinned sample; quota 0 B, 5 objects, 6 parts; filesystem payload 0 B, index unknown"));
    assert!(text.contains("Port 19103: pinned sample; payload write-fenced"));
    assert!(text.contains("Verify the enrolled owner and its original volume"));
    assert!(!text.contains("private") && !text.contains("healthy"));
}

#[test]
fn transition_labels_and_exhausted_resources_are_separate() {
    let mut observation = observation(true);
    let (_, destination) = owner_group(
        1,
        [19104, 19105, 19106],
        2,
        32_768,
        [Ok(disk()), Ok(disk()), Ok(disk())],
    );
    observation.report["state"] = json!("copying");
    observation.report["destination"] = destination;
    observation.report["repair_admission"] = json!(false);
    let growing = render(&observation).unwrap();
    assert!(growing.contains("Group 1 (prepared destination), weight 2"));
    assert!(growing.contains("Pending repairs: 3 / 4096 (admission paused)"));
    assert!(growing.contains("Check live growth progress"));

    observation.report["state"] = json!("rebuilding");
    observation.report["destination"] = Value::Null;
    observation.report["repair_admission"] = json!(true);
    observation.rebuilding = Some((2, 19103));
    let rebuilding = render(&observation).unwrap();
    assert!(rebuilding.contains("Rebuilding owner: group 0, slot 2, port 19103"));
    assert!(rebuilding.contains("Check rebuild progress"));
    observation.report["catalog"]["receipts"] = quota(65_536, 65_536).unwrap();
    observation.report["catalog"]["repairs"] = quota(4_096, 4_096).unwrap();
    observation.report["replacement_history"] = quota(32, 32).unwrap();
    let full = render(&observation).unwrap();
    assert!(full.contains("Catalog headroom: 0 receipts"));
    assert!(full.contains("Pending repairs: 4096 / 4096"));
    assert!(full.contains("Replacement history: 32 / 32 used (0 slots remaining)"));
    assert!(full.contains("Check exhausted quotas or filesystem space"));
}

#[test]
fn limits_rendering_to_the_bounded_roster_and_fixed_statuses() {
    let mut observation = observation(true);
    let groups = (0..MAX_GROUPS)
        .map(|group| {
            let first = 19101 + group as u16 * 3;
            owner_group(
                group,
                [first, first + 1, first + 2],
                1,
                8192,
                [Ok(disk()), Ok(disk()), Ok(disk())],
            )
            .1
        })
        .collect::<Vec<_>>();
    observation.report["groups"] = json!(groups);
    let text = render(&observation).unwrap();
    assert!(text.len() <= MAX_REPORT);
    assert_eq!(text.matches("pinned sample").count(), 3 * MAX_GROUPS);
    observation.report["groups"][0]["owners"][0]["status"] = json!("unchecked private value");
    assert!(render(&observation).is_err());
    observation.report["groups"] = json!([]);
    assert!(render(&observation).is_err());
}
