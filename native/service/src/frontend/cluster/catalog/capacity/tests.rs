use super::*;
use crate::wire::forge::migration::v1::{CapacityQuota, CapacityResponse};

const PORTS: Ports = [19101, 19102, 19103];

fn disk(payload: Option<u64>, index: Option<u64>) -> CapacityResponse {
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
        committed_end_bytes: 30,
        reserved_tail_bytes: 10,
        segment_writable: true,
        payload_filesystem_available_bytes: payload,
        index_filesystem_available_bytes: index,
        ..CapacityResponse::default()
    }
}

#[test]
fn catalog_counts_show_full_limits_and_strict_repair_is_inapplicable() {
    let usage = Usage {
        blobs: 65_536,
        actions: 16_384,
        action_bytes: 67_108_864,
    };
    let full = catalog_quotas(usage, Some(4096)).unwrap();
    assert_eq!(
        full,
        json!({
            "receipts": {"used":"65536","limit":"65536","remaining":"0"},
            "actions": {"used":"16384","limit":"16384","remaining":"0"},
            "action_bytes": {"used":"67108864","limit":"67108864","remaining":"0"},
            "repairs": {"used":"4096","limit":"4096","remaining":"0"}
        })
    );
    let fresh = catalog_quotas(Usage::default(), None).unwrap();
    assert!(fresh["repairs"].is_null());
    assert_eq!(fresh["receipts"]["remaining"], "65536");
    assert!(catalog_quotas(usage, Some(4097)).is_err());
    assert!(
        catalog_quotas(
            Usage {
                actions: 16_385,
                ..usage
            },
            None
        )
        .is_err()
    );
}

#[test]
fn owner_group_reports_independent_disk_minima_even_when_zero() {
    let readings = [
        Ok(disk(Some(0), Some(u64::MAX))),
        Ok(disk(Some(70), Some(10))),
        Ok(disk(Some(50), Some(20))),
    ];
    let (complete, group) = owner_group(2, PORTS, 2, 32_768, readings);
    assert!(complete);
    assert_eq!(group["ports"], json!(PORTS));
    assert_eq!(group["weight"], 2);
    assert_eq!(group["buckets"], 32_768);
    assert_eq!(
        group["filesystem_available_bytes"],
        json!({"payload":"0","index":"10"})
    );
    assert_eq!(
        group["quota_headroom"],
        json!({"bytes":"60","objects":"5","parts":"6"})
    );
    assert_eq!(
        group["owners"][0]["capacity"]["index_filesystem_available_bytes"],
        u64::MAX.to_string()
    );
}

#[test]
fn failed_fenced_or_unknown_sample_cannot_supply_group_disk_headroom() {
    let known = disk(Some(50), Some(40));
    for (middle, quota_known) in [
        (Err("identity_mismatch"), false),
        (
            Ok(CapacityResponse {
                segment_writable: false,
                ..known.clone()
            }),
            false,
        ),
        (Ok(disk(Some(20), None)), true),
    ] {
        let (complete, group) = owner_group(
            0,
            PORTS,
            1,
            65_536,
            [Ok(known.clone()), middle, Ok(known.clone())],
        );
        assert!(!complete);
        assert!(group["filesystem_available_bytes"].is_null());
        assert_eq!(!group["quota_headroom"].is_null(), quota_known);
        assert_eq!(
            group["owners"][0]["capacity"]["payload_filesystem_available_bytes"],
            "50"
        );
    }
}
