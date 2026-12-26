//! Sample one bounded window at the pressure tick's catalog cut.
use super::{Candidate, Catalog, Snapshot, record};
use crate::frontend::cluster::catalog::{
    client::{Collection, Page},
    wire::Entry,
};
use tonic::Status;

#[cfg(test)]
mod rotation;

const ROW_LIMIT: usize = 16;
const VALUE_BUDGET: usize = 4 << 20;

pub(super) async fn choose(
    catalog: &Catalog,
    snapshot: &Snapshot,
    after: &mut Option<Vec<u8>>,
) -> Result<(Candidate, usize), Status> {
    sample(
        snapshot.usage,
        snapshot.epoch.origin,
        snapshot.revision,
        after,
        async |cursor| {
            catalog
                .client
                .inventory_page(Page {
                    epoch: snapshot.epoch.revision,
                    cut: Some(snapshot.cut),
                    cursor,
                    collection: Collection::Actions,
                    limit: 1,
                })
                .await
        },
    )
    .await
}

async fn sample(
    mut remaining: record::Usage,
    origin: i64,
    usage_revision: i64,
    after: &mut Option<Vec<u8>>,
    mut page: impl AsyncFnMut(Option<&[u8]>) -> Result<(Vec<Entry>, u64), Status>,
) -> Result<(Candidate, usize), Status> {
    // Probe the first row to check the full cardinality at this cut. A
    // previous key can have been deleted. Never trust a count from a prior
    // tick, or let a hot prefix starve the rest of the action index.
    let (first, total) = page(None).await?;
    if total != remaining.actions {
        return Err(count_mismatch());
    }
    let [first]: [Entry; 1] = first.try_into().map_err(|_| count_mismatch())?;
    let mut best = None::<Candidate>;
    let mut sampled = 0;
    let mut value_bytes = 0;
    let mut row = first;
    let mut suffix = total;
    if let Some(cursor) = after.as_deref().filter(|c| *c >= row.key.as_slice()) {
        let (rows, count) = page(Some(cursor)).await?;
        if cursor == row.key && count != total - 1 {
            return Err(count_mismatch());
        }
        match rows.len() {
            0 if count == 0 => {} // Wrap after the last surviving key.
            1 if count > 0 && count < total => {
                let skipped = candidate(&row, origin, usage_revision)?;
                remaining = remaining.retire_action(skipped.charged)?;
                value_bytes += row.value.len();
                row = rows.into_iter().next().unwrap();
                suffix = count;
            }
            _ => return Err(count_mismatch()),
        }
    }
    loop {
        let next = candidate(&row, origin, usage_revision)?;
        // The unsampled suffix must still be able to account for its share
        // of the charge. An exhausted suffix must leave exactly zero bytes.
        remaining = remaining.retire_action(next.charged)?;
        if best.as_ref().is_none_or(|prior| {
            (next.revision, next.digest, next.size) < (prior.revision, prior.digest, prior.size)
        }) {
            best = Some(next);
        }
        sampled += 1;
        value_bytes += row.value.len();
        suffix = suffix.checked_sub(1).ok_or_else(count_mismatch)?;
        if suffix == 0 || sampled == ROW_LIMIT || value_bytes >= VALUE_BUDGET {
            *after = Some(row.key);
            break;
        }
        let (rows, count) = page(Some(&row.key)).await?;
        if count != suffix {
            return Err(count_mismatch());
        }
        let [next]: [Entry; 1] = rows.try_into().map_err(|_| count_mismatch())?;
        row = next;
    }
    best.map(|row| (row, sampled)).ok_or_else(count_mismatch)
}

fn count_mismatch() -> Status {
    Status::data_loss("action row count disagrees with the catalog cut")
}

fn candidate(row: &Entry, origin: i64, usage_revision: i64) -> Result<Candidate, Status> {
    let (digest, size, charged) =
        super::super::inventory::pressure_row(row, origin, usage_revision)?;
    Ok(Candidate {
        digest,
        size,
        revision: row.revision,
        charged,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::{ActionResult, ExecutedActionMetadata, OutputFile};
    use forge_service::store::LARGE_OBJECT_LIMIT;
    use prost::Message;
    use std::collections::VecDeque;
    use tonic::Code;

    fn entry(digest: u8, size: u64, revision: i64, payload: &[u8]) -> Entry {
        let key = record::action_key([digest; 32], size);
        Entry {
            value: record::seal_action(&key, payload).unwrap(),
            key,
            created: revision,
            revision,
            version: 1,
            lease: 0,
        }
    }

    fn usage(actions: u64, action_bytes: u64) -> record::Usage {
        record::Usage {
            actions,
            action_bytes,
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn samples_exact_prefix_and_chooses_oldest_then_smallest_key() {
        let mut entries: VecDeque<_> = [
            Entry {
                created: 3,
                version: 2,
                ..entry(1, 8, 12, &[])
            },
            entry(2, 3, 9, &[]),
            entry(2, 4, 9, &[]),
            entry(3, 2, 9, &[]),
        ]
        .into();
        entries.extend((4..=15).map(|i| entry(i, 1, 10, &[])));
        let last = entries.back().unwrap().key.clone();
        entries.push_back(entry(17, 1, 8, &[]));
        let mut prior = None;
        let (best, count) = sample(usage(17, 0), 2, 15, &mut None, async |cursor| {
            assert_eq!(cursor, prior.as_deref());
            let count = entries.len() as u64;
            let row = entries.pop_front().unwrap();
            prior = Some(row.key.clone());
            Ok((vec![row], count))
        })
        .await
        .unwrap();
        assert_eq!(count, 16);
        assert_eq!(
            (best.revision, best.digest, best.size, best.charged),
            (9, [2; 32], 3, 0)
        );
        assert_eq!(prior, Some(last));
        assert_eq!(entries.len(), 1);
    }

    #[tokio::test]
    async fn byte_budget_counts_sealed_values_and_allows_one_row_past_it() {
        for (short, expected) in [(0, 4), (1, 5)] {
            let bytes = record::MAX_PAYLOAD - record::HEADER_LEN - short;
            // Both protobuf lengths use three bytes and both tags one.
            let payload = ActionResult {
                execution_metadata: Some(ExecutedActionMetadata {
                    worker: "w".repeat(bytes - 8),
                    ..Default::default()
                }),
                ..Default::default()
            }
            .encode_to_vec();
            assert_eq!(payload.len(), bytes);
            let mut count = 0;
            let (best, sampled) =
                sample(usage(6, 6 * bytes as u64), 2, 20, &mut None, async |_| {
                    let row = entry(count as u8, 1, 3 + count, &payload);
                    let remaining = 6 - count as u64;
                    count += 1;
                    Ok((vec![row], remaining))
                })
                .await
                .unwrap();
            assert_eq!((count as usize, sampled), (expected, expected));
            assert_eq!((best.revision, best.charged), (3, bytes as u64));
        }
    }

    #[tokio::test]
    async fn missing_suffix_or_contradictory_total_cannot_return_a_candidate() {
        let mut remaining = 2;
        let result = sample(usage(2, 0), 2, 20, &mut None, async |_| {
            let row = entry(3 - remaining, 1, 5, &[]);
            let count = u64::from(remaining);
            remaining -= 1;
            Ok((vec![row], if count == 1 { 0 } else { count }))
        })
        .await;
        assert_eq!(result.err().unwrap().code(), Code::DataLoss);

        for (row, bytes) in [(entry(1, 1, 5, &[]), 1), (entry(1, 1, 5, b"\x20\x07"), 0)] {
            let result = sample(usage(1, bytes), 2, 20, &mut None, async |_| {
                Ok((vec![row.clone()], 1))
            })
            .await;
            assert_eq!(result.err().unwrap().code(), Code::DataLoss);
        }
    }

    #[test]
    fn binds_row_history_size_seal_and_large_dependencies() {
        let action = |size_bytes| {
            ActionResult {
                output_files: vec![OutputFile {
                    path: "out".into(),
                    digest: Some(crate::api::Digest {
                        hash: "a1".repeat(32),
                        size_bytes,
                    }),
                    ..Default::default()
                }],
                ..Default::default()
            }
            .encode_to_vec()
        };
        let large = action(LARGE_OBJECT_LIMIT as i64);
        let valid = entry(1, i64::MAX as u64, 5, &large);
        assert_eq!(candidate(&valid, 1, 5).unwrap().charged, large.len() as u64);
        assert_eq!(
            candidate(&valid, 5, 5).err().unwrap().code(),
            Code::DataLoss
        );
        assert_eq!(
            candidate(&valid, 1, 4).err().unwrap().code(),
            Code::DataLoss
        );
        let mut broken = valid.clone();
        broken.value[1] ^= 1;
        for row in [
            broken,
            Entry {
                version: 2,
                ..valid
            },
            entry(1, i64::MAX as u64 + 1, 5, &large),
            entry(1, 1, 5, &action(LARGE_OBJECT_LIMIT as i64 + 1)),
            entry(1, 1, 5, &action(0)),
        ] {
            assert_eq!(candidate(&row, 1, 5).err().unwrap().code(), Code::DataLoss);
        }
    }
}
