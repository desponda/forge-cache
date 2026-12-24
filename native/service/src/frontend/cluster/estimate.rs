//! Estimate incoming logical volume from one live inventory page.
use super::{
    members::{Members, lock},
    placement::Placement,
    read_layout, union,
};
use crate::parse_hash;
use forge_service::store::OBJECT_LIMIT;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    error::Error,
    io::{self, Write},
    path::Path,
};

type Result<T> = std::result::Result<T, Box<dyn Error>>;
type Key = [u8; 32];
const MAX_ROWS: usize = 128;
const DESTINATION_COPIES: u64 = 3;
const PLAN_CURSOR_PREFIX: &str = "plan:";

struct CursorScope(Sha256);

impl CursorScope {
    fn new(membership: &[u8], weight: u16, group: usize) -> Self {
        Self(
            Sha256::new()
                .chain_update(b"forge-estimate-growth-v1\0")
                .chain_update(membership)
                .chain_update(weight.to_le_bytes())
                .chain_update((group as u64).to_le_bytes()),
        )
    }

    fn encode(&self, key: Key) -> String {
        let check = self.0.clone().chain_update(key).finalize();
        format!("{check:x}:{:x}", sha2::digest::Output::<Sha256>::from(key))
    }

    fn after(&self, cursor: &str) -> Result<Option<Key>> {
        if cursor == "start" {
            return Ok(None);
        }
        let err = "invalid estimate cursor for this membership, weight or group";
        let (_, hex) = cursor.split_once(':').ok_or(err)?;
        let key = parse_hash(hex).map_err(|_| err)?;
        if self.encode(key) != cursor {
            return Err(err.into());
        }
        Ok(Some(key))
    }

    fn next(&self, rows: &[(Key, u64)], more: bool, planning: bool) -> Result<String> {
        if !more {
            return Ok("done".to_owned());
        }
        // Advance by the last union row even on a historical-only page.
        let key = rows.last().ok_or("estimate made no progress")?.0;
        let cursor = self.encode(key);
        Ok(if planning {
            format!("{PLAN_CURSOR_PREFIX}{cursor}")
        } else {
            cursor
        })
    }
}

#[derive(Clone, Copy, Default, Debug, PartialEq, Eq)]
struct Volume {
    rows: usize,
    logical_bytes: u64,
}

impl Volume {
    fn add(&mut self, size: u64) -> Result<()> {
        *self = self.sum(Self {
            rows: 1,
            logical_bytes: size,
        })?;
        Ok(())
    }

    fn sum(self, other: Self) -> Result<Self> {
        Ok(Self {
            rows: self
                .rows
                .checked_add(other.rows)
                .ok_or("estimate row count overflow")?,
            logical_bytes: self
                .logical_bytes
                .checked_add(other.logical_bytes)
                .ok_or("estimate logical bytes overflow")?,
        })
    }

    fn json(&self) -> Value {
        json!({ "rows": self.rows, "logical_bytes": self.logical_bytes })
    }
}

#[derive(Default, Debug, PartialEq, Eq)]
struct PageEstimate {
    moving: Volume,
    retained: Volume,
    largest_moving_object_bytes: u64,
}

fn replicated_bytes(bytes: u64) -> Result<u64> {
    Ok(bytes
        .checked_mul(DESTINATION_COPIES)
        .ok_or("estimate replica bytes overflow")?)
}

fn fraction_ppm(part: u64, total: u64) -> Result<Option<u64>> {
    if total == 0 {
        return Ok(None);
    }
    Ok(Some(
        part.checked_mul(1_000_000)
            .ok_or("estimate fraction overflow")?
            / total,
    ))
}

impl PageEstimate {
    fn report(
        &self,
        generation: u64,
        weight: u16,
        group: usize,
        scanned_rows: usize,
        next_cursor: &str,
    ) -> Result<Value> {
        let current = self.moving.sum(self.retained)?;
        let historical_rows = scanned_rows
            .checked_sub(current.rows)
            .ok_or("estimate counts more rows than scanned")?;
        Ok(json!({
            "version": 1,
            "inventory": "live",
            "generation": generation,
            "weight": weight,
            "group": group,
            "scanned_rows": scanned_rows,
            "historical_rows": historical_rows,
            "current": current.json(),
            "moving": self.moving.json(),
            "retained": self.retained.json(),
            "destination_copies": DESTINATION_COPIES,
            "three_copy_logical_bytes": replicated_bytes(self.moving.logical_bytes)?,
            "next_cursor": next_cursor,
        }))
    }

    fn planning(&self, group: usize, current: &Placement, proposed: &Placement) -> Result<Value> {
        let new_group = current.weights().len();
        let sources = source_breakdown(current, proposed, group, self.moving)?;
        let owned = self.moving.sum(self.retained)?;
        let object_limit_payload = u64::try_from(self.moving.rows)?
            .checked_mul(OBJECT_LIMIT as u64)
            .ok_or("estimate object limit bytes overflow")?;
        Ok(json!({
            "scope": "page",
            "source_groups": sources,
            "destination": {
                "group": new_group,
                "copies": DESTINATION_COPIES,
                "worst_case_payload_bytes_per_owner": self.moving.logical_bytes,
                "worst_case_payload_bytes_all_replicas": replicated_bytes(self.moving.logical_bytes)?,
                "at_object_limit_payload_bytes_per_owner": object_limit_payload,
                "at_object_limit_payload_bytes_all_replicas": replicated_bytes(object_limit_payload)?,
            },
            "skew": {
                "moving_row_fraction_ppm": fraction_ppm(u64::try_from(self.moving.rows)?, u64::try_from(owned.rows)?)?,
                "moving_byte_fraction_ppm": fraction_ppm(self.moving.logical_bytes, owned.logical_bytes)?,
                "largest_moving_object_bytes": self.largest_moving_object_bytes,
            },
        }))
    }
}

fn source_breakdown(
    current: &Placement,
    proposed: &Placement,
    sampled_group: usize,
    moving: Volume,
) -> Result<Vec<Value>> {
    let new_group = current.weights().len();
    if proposed.weights().len() != new_group + 1
        || current.buckets().len() != proposed.buckets().len()
        || sampled_group >= new_group
    {
        return Err("invalid placement append for estimate".into());
    }
    // One pass over the fixed 65,536 buckets. At most seven old groups.
    let mut counts = vec![(0u64, 0u64); new_group];
    for (&old, &next) in current.buckets().iter().zip(proposed.buckets()) {
        let (owned, moved) = counts
            .get_mut(usize::from(old))
            .ok_or("invalid estimate source bucket")?;
        *owned += 1;
        if old != next {
            if usize::from(next) != new_group {
                return Err("estimate append moved a bucket to an existing group".into());
            }
            *moved += 1;
        }
    }
    counts
        .into_iter()
        .enumerate()
        .map(|(group, (owned, moved))| {
            Ok(json!({
                "group": group,
                "current_buckets": owned,
                "moving_buckets": moved,
                "moving_bucket_fraction_ppm": fraction_ppm(moved, owned)?,
                "page_moving": (group == sampled_group).then(|| moving.json()),
            }))
        })
        .collect()
}

fn estimate_page(
    rows: &[(Key, u64)],
    group: usize,
    current: &Placement,
    previous: &[Placement],
    proposed: &Placement,
) -> Result<PageEstimate> {
    let mut estimate = PageEstimate::default();
    // The union bounds this page to 128 distinct digests of at most 16 MiB.
    for (key, size) in rows {
        if current.route(key) != group {
            // Stopped growth tolerates only copies from an actual past assignment.
            if !previous
                .iter()
                .any(|placement| placement.route(key) == group)
            {
                return Err("unexpected inventory row on estimate source group".into());
            }
            continue;
        }
        if proposed.route(key) == group {
            estimate.retained.add(*size)?;
        } else {
            estimate.moving.add(*size)?;
            estimate.largest_moving_object_bytes = estimate.largest_moving_object_bytes.max(*size);
        }
    }
    Ok(estimate)
}

pub(crate) async fn estimate(
    dir: &str,
    weight: u16,
    group: usize,
    max_rows: usize,
    cursor: &str,
) -> Result<()> {
    if !(1..=MAX_ROWS).contains(&max_rows) {
        return Err("expected 1..128 inventory rows".into());
    }
    let root = Path::new(dir);
    let guard = lock(root, true)?;
    let base = read_layout(dir)?;
    let members = Members::snapshot(root, &base)?;
    // Encoding replays the placement history. Release those maps before building the estimate.
    let scope = CursorScope::new(&members.encode(&base)?, weight, group);
    let placements = members.placements(&base)?;
    let (current, previous) = placements.split_last().ok_or("missing placement")?;
    if group >= current.weights().len() {
        return Err("unknown estimate source group".into());
    }
    let proposed = current.append(weight)?;
    let planning_cursor = cursor.strip_prefix(PLAN_CURSOR_PREFIX);
    let planning = planning_cursor.is_some();
    let cursor = planning_cursor.unwrap_or(cursor);
    let after = scope.after(cursor)?;
    let owners = members.connect(&base)?;
    let (rows, more) = union::page(&owners[group], after, max_rows).await?;
    drop(guard);

    let next_cursor = scope.next(&rows, more, planning)?;
    let page = estimate_page(&rows, group, current, previous, &proposed)?;
    let mut report = page.report(members.generation, weight, group, rows.len(), &next_cursor)?;
    if planning {
        report["planning"] = page.planning(group, current, &proposed)?;
    }
    writeln!(io::stdout().lock(), "{report}")?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cursor_binds_scope_and_key() {
        let scope = CursorScope::new(b"generation-one identities", 2, 0);
        assert_eq!(scope.after("start").unwrap(), None);
        let key = [42; 32];
        let token = scope.encode(key);
        assert_eq!(scope.after(&token).unwrap(), Some(key));
        assert_eq!(scope.next(&[(key, 1)], true, false).unwrap(), token);
        let planned = scope.next(&[(key, 1)], true, true).unwrap();
        assert_eq!(planned, format!("{PLAN_CURSOR_PREFIX}{token}"));
        assert_eq!(
            scope
                .after(planned.strip_prefix(PLAN_CURSOR_PREFIX).unwrap())
                .unwrap(),
            Some(key)
        );
        assert_eq!(scope.next(&[], false, true).unwrap(), "done");
        assert!(scope.next(&[], true, true).is_err());
        for other in [
            CursorScope::new(b"generation-two identities", 2, 0),
            CursorScope::new(b"generation-one identities", 1, 0),
            CursorScope::new(b"generation-one identities", 2, 1),
        ] {
            assert!(other.after(&token).is_err());
        }
        let (check, _) = token.split_once(':').unwrap();
        assert!(
            scope
                .after(&format!("{check}:{}", "00".repeat(32)))
                .is_err()
        );
        assert!(scope.after("done").is_err());
    }

    #[test]
    fn counts_each_visible_current_row_and_excludes_historical_bytes() {
        let initial = Placement::initial(2).unwrap();
        let current = initial.append(2).unwrap();
        let next = current.append(4).unwrap();
        let key = |predicate: fn(usize, usize) -> bool| {
            (0..=u16::MAX)
                .step_by(2)
                .find_map(|bucket| {
                    let mut key = [0; 32];
                    key[..2].copy_from_slice(&bucket.to_le_bytes());
                    predicate(current.route(&key), next.route(&key)).then_some(key)
                })
                .unwrap()
        };
        let rows = [
            (key(|old, new| old == 0 && new == 3), 17),
            (key(|old, new| old == 0 && new == 0), 31),
            (key(|old, _| old == 2), 99),
        ];
        let previous = [initial];
        let page = estimate_page(&rows, 0, &current, &previous, &next).unwrap();
        assert_eq!((page.moving.rows, page.moving.logical_bytes), (1, 17));
        assert_eq!((page.retained.rows, page.retained.logical_bytes), (1, 31));
        let report = page.report(2, 4, 0, rows.len(), "done").unwrap();
        assert_eq!(
            report,
            json!({
                "version": 1, "inventory": "live", "generation": 2, "weight": 4, "group": 0,
                "scanned_rows": 3, "historical_rows": 1, "current": {"rows": 2, "logical_bytes": 48},
                "moving": {"rows": 1, "logical_bytes": 17}, "retained": {"rows": 1, "logical_bytes": 31},
                "destination_copies": 3, "three_copy_logical_bytes": 51, "next_cursor": "done",
            })
        );
        let plan = page.planning(0, &current, &next).unwrap();
        assert_eq!(
            plan["source_groups"],
            json!([
                {"group": 0, "current_buckets": 16384, "moving_buckets": 8192,
                 "moving_bucket_fraction_ppm": 500000, "page_moving": {"rows": 1, "logical_bytes": 17}},
                {"group": 1, "current_buckets": 16384, "moving_buckets": 8192,
                 "moving_bucket_fraction_ppm": 500000, "page_moving": null},
                {"group": 2, "current_buckets": 32768, "moving_buckets": 16384,
                 "moving_bucket_fraction_ppm": 500000, "page_moving": null}
            ])
        );
        assert_eq!(
            plan["skew"],
            json!({
                "moving_row_fraction_ppm": 500000, "moving_byte_fraction_ppm": 354166,
                "largest_moving_object_bytes": 17,
            })
        );
        assert_eq!(
            plan["destination"],
            json!({
                "group": 3, "copies": 3,
                "worst_case_payload_bytes_per_owner": 17,
                "worst_case_payload_bytes_all_replicas": 51,
                "at_object_limit_payload_bytes_per_owner": 16777216,
                "at_object_limit_payload_bytes_all_replicas": 50331648,
            })
        );
        assert_eq!(
            estimate_page(&rows[2..], 0, &current, &previous, &next).unwrap(),
            PageEstimate::default(),
        );
        assert!(estimate_page(&[([1; 32], 17)], 0, &current, &previous, &next).is_err());
    }

    #[test]
    fn empty_sample_reports_zero_capacity_and_unknown_skew() {
        let current = Placement::initial(2).unwrap();
        let next = current.append(2).unwrap();
        let page = estimate_page(&[], 1, &current, &[], &next).unwrap();
        let plan = page.planning(1, &current, &next).unwrap();
        assert_eq!(plan["source_groups"][0]["page_moving"], Value::Null);
        assert_eq!(
            plan["source_groups"][1]["page_moving"],
            json!({"rows": 0, "logical_bytes": 0})
        );
        assert_eq!(
            plan["destination"]["worst_case_payload_bytes_all_replicas"],
            0
        );
        assert_eq!(
            plan["destination"]["at_object_limit_payload_bytes_all_replicas"],
            0
        );
        assert_eq!(plan["skew"]["moving_row_fraction_ppm"], Value::Null);
        assert_eq!(plan["skew"]["moving_byte_fraction_ppm"], Value::Null);
        assert_eq!(plan["skew"]["largest_moving_object_bytes"], 0);
        assert!(page.planning(2, &current, &next).is_err());
        assert!(page.planning(0, &current, &current).is_err());
    }

    #[test]
    fn full_page_at_maximum_object_size_accounts_for_each_replica() {
        let current = Placement::initial(1).unwrap();
        let next = current.append(1).unwrap();
        let prefix = next.buckets().iter().position(|&group| group == 1).unwrap() as u16;
        let rows: Vec<_> = (0..MAX_ROWS)
            .map(|i| {
                let mut key = [0; 32];
                key[..2].copy_from_slice(&prefix.to_le_bytes());
                key[31] = i as u8;
                (key, OBJECT_LIMIT as u64)
            })
            .collect();
        let plan = estimate_page(&rows, 0, &current, &[], &next)
            .unwrap()
            .planning(0, &current, &next)
            .unwrap();
        let destination = &plan["destination"];
        assert_eq!(
            destination["worst_case_payload_bytes_per_owner"],
            2_147_483_648u64
        );
        assert_eq!(
            destination["worst_case_payload_bytes_all_replicas"],
            6_442_450_944u64
        );
        assert_eq!(
            destination["at_object_limit_payload_bytes_all_replicas"],
            6_442_450_944u64
        );
        assert_eq!(plan["skew"]["moving_byte_fraction_ppm"], 1_000_000);
    }

    #[test]
    fn report_arithmetic_fails_closed_on_invalid_totals() {
        let mut volume = Volume {
            rows: usize::MAX,
            logical_bytes: 0,
        };
        assert!(volume.add(1).is_err());
        assert_eq!(volume.rows, usize::MAX);
        let mut volume = Volume {
            rows: 1,
            logical_bytes: u64::MAX,
        };
        assert!(volume.add(1).is_err());
        assert_eq!(volume.logical_bytes, u64::MAX);
        assert!(replicated_bytes(u64::MAX).is_err());
        assert!(fraction_ppm(u64::MAX, u64::MAX).is_err());
        let page = PageEstimate {
            moving: Volume {
                rows: 1,
                logical_bytes: 1,
            },
            ..Default::default()
        };
        assert!(page.report(1, 1, 0, 0, "done").is_err());
    }
}
