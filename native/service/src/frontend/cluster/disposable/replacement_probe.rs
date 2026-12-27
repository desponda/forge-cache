//! Point-in-time admission checks for a stopped-authority replacement.
//!
//! The caller must fence the old owner, obtain the new pin from
//! `prepare-member` on the fresh candidate, and exclude all candidate
//! writers until cutover. Capacity checks the live store revision and
//! observes the payload pathname separately. It cannot identify the mount
//! or attest to placement records, repair rows, tombstones or in-flight
//! uploads. The ordinary standard owner's QueryWriteStatus is a per-digest
//! CAS lookup and cannot enumerate upload state.

use super::{super::capacity::Reading, Frontend, Result, capacity};

// Roster validation already guarantees distinct addresses and pins. All
// probes go through the same capacity decoder, body pool and deadline.
pub(super) async fn preflight(owners: &[Frontend], slot: usize) -> Result<()> {
    if slot >= owners.len() {
        return Err("invalid disposable replacement slot".into());
    }
    for (index, reading) in capacity::observe(owners).await?.into_iter().enumerate() {
        check_reading(reading, index == slot)
            .map_err(|reason| format!("disposable owner slot {index}: {reason}"))?;
    }
    Ok(())
}

fn check_reading(reading: Reading, candidate: bool) -> Result<(), &'static str> {
    let sample = reading?;
    if !sample.segment_writable {
        return Err("write_fenced");
    }
    if !candidate {
        return Ok(());
    }

    let [Some(bytes), Some(objects), Some(parts)] = [sample.bytes, sample.objects, sample.parts]
    else {
        return Err("missing candidate quotas");
    };
    let quotas = [bytes, objects, parts];
    if quotas.iter().any(|quota| quota.limit == 0) {
        return Err("candidate has a zero quota");
    }
    if quotas.iter().any(|quota| quota.used != 0)
        || sample.committed_end_bytes != 0
        || sample.reserved_tail_bytes != 0
        || sample.action_result_bytes != 0
        || sample.indexed_chunk_bytes.is_some_and(|used| used != 0)
    {
        return Err("candidate store is not empty");
    }
    match sample.payload_file_bytes {
        Some(0) => Ok(()),
        Some(_) => Err("candidate payload file is not empty"),
        None => Err("candidate payload file length is unknown"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wire::forge::migration::v1::{CapacityQuota, CapacityResponse};

    fn fresh() -> CapacityResponse {
        let quota = CapacityQuota {
            limit: 1,
            used: 0,
            remaining: 1,
        };
        CapacityResponse {
            bytes: Some(quota),
            objects: Some(quota),
            parts: Some(quota),
            segment_writable: true,
            payload_file_bytes: Some(0),
            ..CapacityResponse::default()
        }
    }

    #[test]
    fn replacement_rejects_bad_pin_and_write_fence_for_any_slot() {
        for candidate in [false, true] {
            assert_eq!(
                check_reading(Err("identity_mismatch"), candidate),
                Err("identity_mismatch")
            );
            let fenced = CapacityResponse {
                segment_writable: false,
                ..fresh()
            };
            assert_eq!(check_reading(Ok(fenced), candidate), Err("write_fenced"));
        }
    }

    #[test]
    fn only_the_candidate_must_be_empty() {
        assert_eq!(check_reading(Ok(fresh()), true), Ok(()));
        let used = Some(CapacityQuota {
            limit: 1,
            used: 1,
            remaining: 0,
        });
        // A zero-byte ActionResult still consumes an object and a part.
        let occupied = CapacityResponse {
            objects: used,
            parts: used,
            ..fresh()
        };
        assert!(check_reading(Ok(occupied), true).is_err());
        assert_eq!(check_reading(Ok(occupied), false), Ok(()));
    }

    #[test]
    fn candidate_requires_a_measured_empty_payload_and_rejects_nonzero_usage() {
        for sample in [
            CapacityResponse {
                payload_file_bytes: None,
                ..fresh()
            },
            CapacityResponse {
                payload_file_bytes: Some(1),
                ..fresh()
            },
            CapacityResponse {
                indexed_chunk_bytes: Some(1),
                ..fresh()
            },
            CapacityResponse {
                committed_end_bytes: 1,
                ..fresh()
            },
            CapacityResponse {
                reserved_tail_bytes: 1,
                ..fresh()
            },
            CapacityResponse {
                action_result_bytes: 1,
                ..fresh()
            },
            CapacityResponse {
                parts: None,
                ..fresh()
            },
            CapacityResponse {
                bytes: Some(CapacityQuota::default()),
                ..fresh()
            },
        ] {
            assert!(check_reading(Ok(sample), true).is_err());
        }
    }
}
