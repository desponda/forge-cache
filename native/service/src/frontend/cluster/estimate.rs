//! Estimate incoming logical volume from one live inventory page.
use super::{
    members::{Members, lock},
    placement::Placement,
    read_layout, union,
};
use crate::parse_hash;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    error::Error,
    io::{self, Write},
    path::Path,
};

type Result<T> = std::result::Result<T, Box<dyn Error>>;
type Key = [u8; 32];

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
}

#[derive(Default, Debug, PartialEq, Eq)]
struct Volume {
    rows: usize,
    logical_bytes: u64,
}

impl Volume {
    fn add(&mut self, size: u64) {
        self.rows += 1;
        self.logical_bytes += size;
    }

    fn json(&self) -> Value {
        json!({ "rows": self.rows, "logical_bytes": self.logical_bytes })
    }
}

fn estimate_page(
    rows: &[(Key, u64)],
    group: usize,
    current: &Placement,
    previous: &[Placement],
    proposed: &Placement,
) -> Result<(Volume, Volume)> {
    let mut moving = Volume::default();
    let mut retained = Volume::default();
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
            retained.add(*size);
        } else {
            moving.add(*size);
        }
    }
    Ok((moving, retained))
}

pub(crate) async fn estimate(
    dir: &str,
    weight: u16,
    group: usize,
    max_rows: usize,
    cursor: &str,
) -> Result<()> {
    if !(1..=128).contains(&max_rows) {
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
    let after = scope.after(cursor)?;
    let owners = members.connect(&base)?;
    let (rows, more) = union::page(&owners[group], after, max_rows).await?;
    drop(guard);

    // Always advance by the last union row, even on a historical-only page.
    let next_cursor = if more {
        scope.encode(rows.last().ok_or("estimate made no progress")?.0)
    } else {
        "done".to_owned()
    };
    let (moving, retained) = estimate_page(&rows, group, current, previous, &proposed)?;
    let current = Volume {
        rows: moving.rows + retained.rows,
        logical_bytes: moving.logical_bytes + retained.logical_bytes,
    };
    let report = json!({
        "version": 1,
        "inventory": "live",
        "generation": members.generation,
        "weight": weight,
        "group": group,
        "scanned_rows": rows.len(),
        "historical_rows": rows.len() - current.rows,
        "current": current.json(),
        "moving": moving.json(),
        "retained": retained.json(),
        "destination_copies": 3,
        "three_copy_logical_bytes": moving.logical_bytes * 3,
        "next_cursor": next_cursor,
    });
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
        let (moving, retained) = estimate_page(&rows, 0, &current, &previous, &next).unwrap();
        assert_eq!((moving.rows, moving.logical_bytes), (1, 17));
        assert_eq!((retained.rows, retained.logical_bytes), (1, 31));
        assert_eq!(
            estimate_page(&rows[2..], 0, &current, &previous, &next).unwrap(),
            (Volume::default(), Volume::default())
        );
        assert!(estimate_page(&[([1; 32], 17)], 0, &current, &previous, &next).is_err());
    }
}
