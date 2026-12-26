//! Read-only selection for one bounded retirement cohort.
use super::{
    Catalog, Collection, Kind, LIMIT, Output, Page, Result, Role, Snapshot, Status,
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
    scan(
        &catalog,
        &snapshot,
        Collection::Receipts,
        snapshot.usage.blobs,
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
    scan(&catalog, &snapshot, Collection::Repairs, repairs, |row| {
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

async fn scan(
    catalog: &Catalog,
    snapshot: &Snapshot,
    collection: Collection,
    mut remaining: u64,
    mut visit: impl FnMut(&super::Entry) -> std::result::Result<(), Status>,
) -> Result<()> {
    let mut after = None;
    loop {
        let (rows, count) = catalog
            .client
            .inventory_page(Page {
                epoch: snapshot.epoch.revision,
                cut: Some(snapshot.cut),
                cursor: after.as_deref(),
                collection,
                limit: LIMIT,
            })
            .await?;
        if count != remaining {
            return Err(
                Status::data_loss("catalog row count disagrees with the candidate cut").into(),
            );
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
