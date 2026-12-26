//! Read-only selection for one bounded retirement cohort.
use super::super::client::{CANDIDATE_RECEIPT_LIMIT, CandidateReceiptPage, ReceiptBucket};
use super::{
    Catalog, Collection, Entry, Kind, LIMIT, Output, Page, Result, Role, Snapshot, Status,
    authenticate_receipt, damaged, decode_pair, growth, json, record, row_identity, visit_actions,
};
use crate::action_record::Edge;
use std::{
    io::{self, Write},
    time::Duration,
};

const MAX_CANDIDATES: usize = 16;
const DEADLINE: Duration = Duration::from_secs(300);

pub(in crate::frontend::cluster::catalog) async fn candidates(
    file: &str,
    limit: &str,
) -> Result<()> {
    let limit = parse_limit(limit)?;
    let report = tokio::time::timeout(DEADLINE, observe(file, limit))
        .await
        .map_err(|_| "receipt candidate scan timed out")??;
    writeln!(io::stdout().lock(), "{report}")?;
    Ok(())
}

fn parse_limit(limit: &str) -> Result<usize> {
    limit
        .parse::<usize>()
        .ok()
        .filter(|&count| (1..=MAX_CANDIDATES).contains(&count) && count.to_string() == limit)
        .ok_or_else(|| "candidate limit must be a decimal integer from 1 to 16".into())
}

struct Receipt {
    pair: Edge,
    created: i64,
    excluded: bool,
}

struct Receipts(Vec<Receipt>);

impl Receipts {
    fn get_mut(&mut self, pair: Edge) -> std::result::Result<&mut Receipt, Status> {
        let index = self
            .0
            .binary_search_by_key(&pair, |receipt| receipt.pair)
            .map_err(|_| Status::data_loss("catalog dependency or repair receipt is missing"))?;
        Ok(&mut self.0[index])
    }

    fn protect(&mut self, dependencies: &[Edge]) -> Result<()> {
        for &pair in dependencies {
            // The action decoder has already authenticated the implicit empty
            // digest. There is no receipt for it.
            if pair.1 != 0 {
                self.get_mut(pair)?.excluded = true;
            }
        }
        Ok(())
    }

    fn ticket(&mut self, pair: Edge, created: i64) -> std::result::Result<(), Status> {
        let receipt = self.get_mut(pair)?;
        if created < receipt.created {
            return Err(damaged());
        }
        receipt.excluded = true;
        Ok(())
    }

    fn eligible(&self) -> impl Iterator<Item = &Receipt> {
        let mut last = None;
        self.0.iter().filter(move |receipt| {
            let digest = receipt.pair.0;
            if receipt.excluded || last == Some(digest) {
                return false;
            }
            last = Some(digest);
            true
        })
    }
}

async fn observe(file: &str, limit: usize) -> Result<String> {
    let catalog = growth::open(file, Role::Operator).await?;
    let (snapshot, repairs) = catalog.repair_snapshot().await?;
    let epoch = &snapshot.epoch;
    let routes = &epoch.routes;
    if !catalog.base.two_copy
        || routes.state() != "active"
        || routes.serial() == 0
        || !routes.marked().is_empty()
    {
        return Err(Status::failed_precondition(
            "candidate selection requires an active two-ack turnover catalog with no mark",
        )
        .into());
    }

    let mut receipts = Receipts(Vec::with_capacity(snapshot.usage.blobs as usize));
    scan_receipts(
        snapshot.usage.blobs,
        async |bucket, cursor| {
            catalog
                .client
                .candidate_receipt_page(CandidateReceiptPage {
                    epoch: epoch.revision,
                    cut: snapshot.cut,
                    cursor,
                    bucket,
                })
                .await
        },
        |row| {
            let pair = row_identity(Kind::Receipts, row, epoch.origin)?;
            authenticate_receipt(row, &catalog.fingerprint)?;
            receipts.0.push(Receipt {
                pair,
                created: row.created,
                excluded: false,
            });
            Ok(())
        },
    )
    .await?;
    scan_repairs(&catalog, &snapshot, repairs, |row| {
        let pair = decode_pair(&row.key, record::DEBT_PREFIX)?;
        if row.created <= epoch.origin
            || row.version - 1 > row.revision - row.created
            || !Kind::Receipts.valid_size(pair.1)
            || record::open(&row.key, &row.value)? != catalog.fingerprint
        {
            return Err(damaged());
        }
        receipts.ticket(pair, row.created)
    })
    .await?;
    visit_actions(&catalog, &snapshot, |edges| receipts.protect(edges)).await?;

    let ports = routes.current.ports(&catalog.base.groups)?;
    let placement = routes
        .current
        .placements(&catalog.base.groups)?
        .pop()
        .ok_or_else(damaged)?;
    let entries: Vec<_> = receipts
        .eligible()
        .take(limit)
        .map(|row| {
            let (key, size) = row.pair;
            let group = placement.route(&key);
            Ok(json!({
                "sha256": format!("{:x}", Output::<sha2::Sha256>::from(key)),
                "size": size.to_string(),
                "created_revision": row.created.to_string(),
                "group": group,
                "ports": ports.get(group).ok_or_else(damaged)?,
            }))
        })
        .collect::<std::result::Result<_, Status>>()?;

    // Ordinary action and receipt updates may have happened after the cut.
    // The operator must still use mark and retire to recheck admissibility.
    let current = catalog.snapshot(&[]).await?;
    if current.epoch.revision != epoch.revision || current.epoch.bytes != epoch.bytes {
        return Err(
            Status::aborted("catalog configuration changed during candidate selection").into(),
        );
    }
    Ok(json!({
        "schema": "forge-quorum-turnover-candidates-v1",
        "revision": snapshot.cut,
        "placement_revision": epoch.revision,
        "generation": routes.current.generation,
        "entries": entries,
    })
    .to_string())
}

async fn scan_receipts(
    mut remaining: u64,
    mut page: impl AsyncFnMut(
        ReceiptBucket,
        Option<&[u8]>,
    ) -> std::result::Result<(Vec<Entry>, u64), Status>,
    mut visit: impl FnMut(&Entry) -> std::result::Result<(), Status>,
) -> Result<()> {
    // Exhaust even empty ranges after the sealed count has been accounted for.
    for bucket in ReceiptBucket::all(remaining) {
        let mut after = None::<Vec<u8>>;
        let mut suffix = None;
        loop {
            let (rows, count) = page(bucket, after.as_deref()).await?;
            let received = rows.len() as u64;
            if count > remaining
                || suffix.is_some_and(|expected| count != expected)
                || received != count.min(CANDIDATE_RECEIPT_LIMIT as u64)
            {
                return Err(candidate_count_mismatch().into());
            }
            for row in rows {
                visit(&row)?;
                after = Some(row.key);
            }
            remaining -= received;
            let left = count - received;
            if left == 0 {
                break;
            }
            suffix = Some(left);
        }
    }
    if remaining != 0 {
        return Err(candidate_count_mismatch().into());
    }
    Ok(())
}

fn candidate_count_mismatch() -> Status {
    Status::data_loss("catalog row count disagrees with the candidate cut")
}

async fn scan_repairs(
    catalog: &Catalog,
    snapshot: &Snapshot,
    mut remaining: u64,
    mut visit: impl FnMut(&Entry) -> std::result::Result<(), Status>,
) -> Result<()> {
    let mut after = None;
    loop {
        let (rows, count) = catalog
            .client
            .inventory_page(Page {
                epoch: snapshot.epoch.revision,
                cut: Some(snapshot.cut),
                cursor: after.as_deref(),
                collection: Collection::Repairs,
                limit: LIMIT,
            })
            .await?;
        if count != remaining {
            return Err(candidate_count_mismatch().into());
        }
        remaining -= rows.len() as u64;
        for row in rows {
            visit(&row)?;
            after = Some(row.key);
        }
        if remaining == 0 {
            return Ok(());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tonic::Code;

    fn receipt(digest: u8, size: u64, created: i64) -> Receipt {
        Receipt {
            pair: ([digest; 32], size),
            created,
            excluded: false,
        }
    }

    fn fixture_key(bucket: usize, index: usize) -> Vec<u8> {
        let mut hash = [0; 32];
        hash[0] = 16 * bucket as u8;
        hash[24..].copy_from_slice(&(index as u64).to_be_bytes());
        record::object_key(hash, 1)
    }

    fn fixture_row(bucket: usize, index: usize) -> Entry {
        Entry {
            key: fixture_key(bucket, index),
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn full_receipt_walk_is_ordered_and_at_most_143_pages() {
        let mut skewed = [1; 16];
        skewed[0] = 65_521;
        let mut one_bucket = [0; 16];
        one_bucket[0] = 65_536;
        for (counts, expected_calls) in [([4096; 16], 128), (skewed, 143), (one_bucket, 143)] {
            let mut ranges = 0;
            let mut requests = 0;
            let mut next = counts.iter().enumerate().flat_map(|(bucket, &count)| {
                (0..count).map(move |index| fixture_key(bucket, index))
            });
            scan_receipts(
                65_536,
                async |_, cursor: Option<&[u8]>| {
                    requests += 1;
                    let start = match cursor {
                        Some(key) => {
                            let (prefix, _) = Collection::Receipts.bounds();
                            let (_, hash_and_size) = key.split_at(prefix.len());
                            assert_eq!(hash_and_size[0], 16 * (ranges - 1) as u8);
                            let last =
                                u64::from_be_bytes(hash_and_size[24..32].try_into().unwrap());
                            last as usize + 1
                        }
                        None => {
                            ranges += 1;
                            0
                        }
                    };
                    let bucket = ranges - 1;
                    let count = counts[bucket];
                    Ok((
                        (start..count.min(start + 512))
                            .map(|index| fixture_row(bucket, index))
                            .collect(),
                        (count - start) as u64,
                    ))
                },
                |row| {
                    assert_eq!(Some(&row.key), next.next().as_ref());
                    Ok(())
                },
            )
            .await
            .unwrap();
            assert!(next.next().is_none());
            assert_eq!(ranges, 16);
            assert_eq!(requests, expected_calls);
        }
    }

    #[tokio::test]
    async fn receipt_walk_requires_empty_ranges_and_reconciles_counts() {
        let mut calls = 0;
        scan_receipts(
            0,
            async |_, cursor: Option<&[u8]>| {
                assert!(cursor.is_none());
                calls += 1;
                Ok((vec![], 0))
            },
            |_| panic!("no row expected"),
        )
        .await
        .unwrap();
        assert_eq!(calls, 1);

        for (expected, first, second, calls_expected) in [
            (0, 1, 0, 1),     // a row beyond sealed usage
            (1, 0, 0, 1),     // missing a row at the final range
            (514, 514, 1, 2), // remaining suffix decreased too far
        ] {
            let mut calls = 0;
            let err = scan_receipts(
                expected,
                async |_, cursor: Option<&[u8]>| {
                    assert_eq!(cursor.is_none(), calls == 0);
                    let count = if calls == 0 { first } else { second };
                    calls += 1;
                    Ok((
                        (0..count.min(512))
                            .map(|index| fixture_row(0, index))
                            .collect(),
                        count as u64,
                    ))
                },
                |_| Ok(()),
            )
            .await
            .unwrap_err();
            assert_eq!(err.downcast_ref::<Status>().unwrap().code(), Code::DataLoss);
            assert_eq!(calls, calls_expected);
        }
    }

    #[test]
    fn candidates_exclude_exact_dependencies_and_ticketed_receipts() {
        let mut receipts = Receipts(vec![
            receipt(1, 5, 10),
            receipt(1, 7, 11),
            receipt(2, 9, 12),
            receipt(3, 11, 13),
            receipt(4, 13, 14),
            receipt(4, 15, 15),
        ]);
        receipts
            .protect(&[([1; 32], 5), ([2; 32], 9), ([3; 32], 11)])
            .unwrap();
        receipts.ticket(([4; 32], 13), 14).unwrap();
        let selected: Vec<_> = receipts.eligible().map(|r| (r.pair, r.created)).collect();
        assert_eq!(selected, [(([1; 32], 7), 11), (([4; 32], 15), 15)]);
    }

    #[test]
    fn missing_dependencies_and_invalid_ticket_incarnations_fail_closed() {
        let mut receipts = Receipts(vec![receipt(1, 5, 10)]);
        assert!(receipts.protect(&[([1; 32], 6)]).is_err());
        for result in [
            receipts.ticket(([1; 32], 5), 9),
            receipts.ticket(([2; 32], 5), 11),
        ] {
            assert_eq!(result.unwrap_err().code(), Code::DataLoss);
        }
        assert_eq!(receipts.eligible().count(), 1);
    }

    #[test]
    fn full_table_excludes_decoded_tree_closure_and_returns_only_the_requested_rows() {
        let make_pair = |n: u32| {
            let mut key = [0x55; 32];
            key[28..].copy_from_slice(&n.to_be_bytes());
            (key, 5)
        };
        let stdout = ([0x11; 32], 7);
        let tree = ([0x22; 32], 41);
        let nested = make_pair(0);
        let (row, _) = super::super::turnover_tests::tree_row(&[stdout, tree, nested]);
        let action = super::super::action_row(&row).unwrap();
        let mut receipts = Receipts(
            [stdout, tree]
                .into_iter()
                .chain((0..record::MAX_BLOBS as u32 - 2).map(make_pair))
                .map(|pair| Receipt {
                    pair,
                    created: 10,
                    excluded: false,
                })
                .collect(),
        );
        assert_eq!(receipts.0.len() as u64, record::MAX_BLOBS);
        receipts.protect(&action.dependencies).unwrap();
        let chosen = receipts
            .eligible()
            .take(MAX_CANDIDATES)
            .map(|receipt| receipt.pair);
        assert!(chosen.eq((1..=MAX_CANDIDATES as u32).map(make_pair)));
    }

    #[test]
    fn output_is_bounded_and_uses_distinct_digests_in_table_order() {
        let rows = (0..=u8::MAX)
            .flat_map(|digest| [receipt(digest, 1, 10), receipt(digest, 2, 11)])
            .collect();
        let receipts = Receipts(rows);
        let selected: Vec<_> = receipts
            .eligible()
            .take(parse_limit("16").unwrap())
            .map(|r| r.pair)
            .collect();
        assert!(
            selected
                .into_iter()
                .eq((0..16).map(|digest| ([digest; 32], 1)))
        );
        for invalid in ["0", "17", "01", "+1", " 1", ""] {
            assert!(parse_limit(invalid).is_err());
        }
    }
}
