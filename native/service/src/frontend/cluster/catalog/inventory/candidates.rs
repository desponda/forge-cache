//! Read-only selection for one bounded retirement cohort.
use super::super::{
    super::{Ports, placement::MAX_GROUPS},
    client::{CANDIDATE_RECEIPT_LIMIT, CandidateReceiptPage, ReceiptBucket},
    credits::Credits,
    ledger::LANES,
};
use super::{
    Catalog, Collection, Entry, Kind, LIMIT, Output, Page, Result, Role, Snapshot, Status,
    authenticate_receipt, damaged, decode_pair, growth, json, record, row_identity,
    snapshot_profile, visit_actions,
};
use crate::{action_record::Edge, actions::OutputProfile};
use serde_json::Value;
use std::{
    io::{self, Write},
    time::Duration,
};

const MAX_CANDIDATES: usize = 16;
const DEADLINE: Duration = Duration::from_secs(300);

pub(in crate::frontend::cluster::catalog) async fn candidates(
    file: &str,
    limit: &str,
    plan: bool,
    large: bool,
) -> Result<()> {
    let limit = parse_limit(limit)?;
    let report = tokio::time::timeout(DEADLINE, observe(file, limit, plan, large))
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
    referenced: bool,
    repair_excluded: bool,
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
                self.get_mut(pair)?.referenced = true;
            }
        }
        Ok(())
    }

    fn ticket(&mut self, pair: Edge, created: i64) -> std::result::Result<(), Status> {
        let receipt = self.get_mut(pair)?;
        if created < receipt.created {
            return Err(damaged());
        }
        receipt.repair_excluded = true;
        Ok(())
    }

    // Yield every row for exact pressure accounting. Preview entries still
    // select only the first eligible size per digest.
    fn classified(&self) -> impl Iterator<Item = (&Receipt, bool)> {
        let mut last = None;
        self.0.iter().map(move |receipt| {
            let digest = receipt.pair.0;
            let first = receipt.eligible() && last != Some(digest);
            if first {
                last = Some(digest);
            }
            (receipt, first)
        })
    }

    fn select(
        &self,
        limit: usize,
        plan: bool,
        ports: &[Ports],
        route: impl Fn(&record::Key) -> usize,
    ) -> std::result::Result<Selection, Status> {
        let mut entries = Vec::with_capacity(limit);
        let mut pressure = plan.then(Pressure::default);
        for (row, first) in self.classified() {
            if pressure.is_none() && entries.len() == limit {
                break;
            }
            let preview = first && entries.len() < limit;
            if pressure.is_none() && !preview {
                continue;
            }
            let (key, size) = row.pair;
            let group = route(&key);
            let assigned = ports.get(group).ok_or_else(damaged)?;
            if let Some(pressure) = &mut pressure {
                pressure.total.observe(row);
                pressure
                    .by_group
                    .get_mut(group)
                    .ok_or_else(damaged)?
                    .observe(row);
                pressure.eligible_distinct_digests += u64::from(first);
            }
            if preview {
                entries.push(json!({
                    "sha256": format!("{:x}", Output::<sha2::Sha256>::from(key)),
                    "size": size.to_string(),
                    "created_revision": row.created.to_string(),
                    "group": group,
                    "ports": assigned,
                }));
            }
        }
        Ok(Selection { entries, pressure })
    }
}

impl Receipt {
    fn authenticate(
        row: &Entry,
        origin: i64,
        fingerprint: &record::Key,
        profile: OutputProfile,
    ) -> std::result::Result<Self, Status> {
        let pair = row_identity(Kind::Receipts, row, origin, profile)?;
        authenticate_receipt(row, fingerprint)?;
        Ok(Self {
            pair,
            created: row.created,
            referenced: false,
            repair_excluded: false,
        })
    }

    fn eligible(&self) -> bool {
        !self.referenced && !self.repair_excluded
    }
}

#[derive(Default)]
struct Counts {
    receipts: u64,
    referenced: u64,
    repair_excluded: u64,
    overlap: u64,
    eligible_rows: u64,
    eligible_logical_bytes: u64,
}

impl Counts {
    fn observe(&mut self, receipt: &Receipt) {
        self.receipts += 1;
        self.referenced += u64::from(receipt.referenced);
        self.repair_excluded += u64::from(receipt.repair_excluded);
        self.overlap += u64::from(receipt.referenced && receipt.repair_excluded);
        if receipt.eligible() {
            self.eligible_rows += 1;
            // At most MAX_BLOBS rows of at most LARGE_OBJECT_LIMIT bytes each.
            self.eligible_logical_bytes += receipt.pair.1;
        }
    }
}

#[derive(Default)]
struct Pressure {
    total: Counts,
    by_group: [Counts; MAX_GROUPS],
    eligible_distinct_digests: u64,
}

impl Pressure {
    fn report(&self, ports: &[Ports], usage: record::Usage) -> Value {
        let total = &self.total;
        let by_group: Vec<_> = self
            .by_group
            .iter()
            .zip(ports)
            .enumerate()
            .map(|(group, (counts, ports))| {
                json!({
                    "group": group,
                    "ports": ports,
                    "receipts": counts.receipts,
                    "referenced": counts.referenced,
                    "repair_excluded": counts.repair_excluded,
                    "referenced_and_repair_excluded": counts.overlap,
                    "eligible_rows": counts.eligible_rows,
                    "eligible_logical_bytes": counts.eligible_logical_bytes.to_string(),
                })
            })
            .collect();
        json!({
            "referenced": total.referenced,
            "repair_excluded": total.repair_excluded,
            "referenced_and_repair_excluded": total.overlap,
            "eligible_rows": total.eligible_rows,
            "eligible_distinct_digests": self.eligible_distinct_digests,
            "eligible_logical_bytes": total.eligible_logical_bytes.to_string(),
            "by_group": by_group,
            "action_rows": usage.actions,
            "action_bytes": usage.action_bytes.to_string(),
        })
    }
}

struct Selection {
    entries: Vec<Value>,
    pressure: Option<Pressure>,
}

impl Selection {
    fn report(
        self,
        cut: i64,
        placement_revision: i64,
        generation: u64,
        ports: &[Ports],
        usage: record::Usage,
    ) -> Value {
        let mut report = json!({
            "schema": "forge-quorum-turnover-candidates-v1",
            "revision": cut,
            "placement_revision": placement_revision,
            "generation": generation,
            "entries": self.entries,
        });
        if let Some(pressure) = self.pressure {
            report["schema"] = json!("forge-quorum-turnover-plan-v1");
            report["pressure"] = pressure.report(ports, usage);
        }
        report
    }
}

async fn observe(file: &str, limit: usize, plan: bool, large: bool) -> Result<String> {
    let role = if large {
        Role::LargeTurnover
    } else {
        Role::Operator
    };
    let catalog = growth::open(file, role).await?;
    let (snapshot, repairs) = catalog.repair_snapshot().await?;
    let epoch = &snapshot.epoch;
    let routes = &epoch.routes;
    let profile = snapshot_profile(&snapshot);
    if large != (profile == OutputProfile::Large)
        || large && !routes.protected_turnover()
        || !catalog.base.two_copy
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
    let mut census = snapshot.credits.as_deref().map(receipt_census);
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
            let receipt = Receipt::authenticate(row, epoch.origin, &catalog.fingerprint, profile)?;
            if let Some(observe) = &mut census {
                observe(&receipt)?;
            }
            receipts.0.push(receipt);
            Ok(())
        },
    )
    .await?;
    scan_repairs(&catalog, &snapshot, repairs, |row| {
        let pair = repair_pair(row, epoch.origin, &catalog.fingerprint, profile)?;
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
    // Ordinary action and receipt updates may have happened after the cut.
    // The operator must still use mark and retire to recheck admissibility.
    let current = catalog.snapshot(&[]).await?;
    if current.epoch.revision != epoch.revision || current.epoch.bytes != epoch.bytes {
        return Err(
            Status::aborted("catalog configuration changed during candidate selection").into(),
        );
    }
    Ok(receipts
        .select(limit, plan, &ports, |key| placement.route(key))?
        .report(
            snapshot.cut,
            epoch.revision,
            routes.current.generation,
            &ports,
            snapshot.usage,
        )
        .to_string())
}

fn repair_pair(
    row: &Entry,
    origin: i64,
    fingerprint: &record::Key,
    profile: OutputProfile,
) -> std::result::Result<Edge, Status> {
    let pair = decode_pair(&row.key, record::DEBT_PREFIX)?;
    if row.created <= origin
        || row.version - 1 > row.revision - row.created
        || !Kind::Receipts.valid_size(pair.1, profile)
        || record::open(&row.key, &row.value)? != fingerprint
    {
        return Err(damaged());
    }
    Ok(pair)
}

fn receipt_census(
    credits: &Credits,
) -> impl FnMut(&Receipt) -> std::result::Result<(), Status> + '_ {
    let mut seen = [0; LANES];
    // The walk reconciles the total against the sum of the lane counts.
    // With each lane capped by its own count, that proves equality in every
    // lane. The authenticated receipt's creation and modification agree.
    move |receipt| {
        credits.observe_receipt(&mut seen, &receipt.pair.0, receipt.created)?;
        Ok(())
    }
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
    use forge_service::store::{LARGE_OBJECT_LIMIT, OBJECT_LIMIT};
    use tonic::Code;

    fn receipt(digest: u8, size: u64, created: i64) -> Receipt {
        Receipt {
            pair: ([digest; 32], size),
            created,
            referenced: false,
            repair_excluded: false,
        }
    }

    #[test]
    fn large_receipt_and_repair_rows_preserve_size_and_integrity_checks() {
        let fingerprint = [0xf0; 32];
        let key = [0x55; 32];
        let standard = OBJECT_LIMIT as u64;
        let large = LARGE_OBJECT_LIMIT as u64;
        for (profile, size, valid) in [
            (OutputProfile::Standard, 1, true),
            (OutputProfile::Standard, standard, true),
            (OutputProfile::Standard, standard + 1, false),
            (OutputProfile::Large, 0, false),
            (OutputProfile::Large, 1, true),
            (OutputProfile::Large, standard + 1, true),
            (OutputProfile::Large, large, true),
            (OutputProfile::Large, large + 1, false),
        ] {
            let row = |key: Vec<u8>| Entry {
                value: record::seal(&key, &fingerprint),
                key,
                created: 10,
                revision: 10,
                version: 1,
                lease: 0,
            };
            let mut receipt = row(record::object_key(key, size));
            let mut repair = row(record::ticket(key, size));
            assert_eq!(
                Receipt::authenticate(&receipt, 1, &fingerprint, profile)
                    .ok()
                    .map(|receipt| receipt.pair),
                valid.then_some((key, size))
            );
            assert_eq!(
                repair_pair(&repair, 1, &fingerprint, profile).ok(),
                valid.then_some((key, size))
            );
            if valid {
                // Bind the value to the exact row identity and catalog.
                assert!(Receipt::authenticate(&receipt, 10, &fingerprint, profile).is_err());
                assert!(repair_pair(&repair, 1, &[0x11; 32], profile).is_err());
                receipt.revision += 1;
                assert!(Receipt::authenticate(&receipt, 1, &fingerprint, profile).is_err());
                repair.key = record::ticket([0x66; 32], size);
                assert!(repair_pair(&repair, 1, &fingerprint, profile).is_err());
            }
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
    async fn striped_receipt_walk_refuses_balanced_lane_drift_and_stale_credit() {
        use super::super::super::ledger::{Slots, encode_actions, key};

        let fingerprint = [0xd0; 32];
        let digest = [3; 32];
        let rows = || {
            (1..=2)
                .map(|size| {
                    let key = record::object_key(digest, size);
                    let revision = 9 + size as i64;
                    Entry {
                        value: record::seal(&key, &fingerprint),
                        key,
                        created: revision,
                        revision,
                        version: 1,
                        lease: 0,
                    }
                })
                .collect()
        };
        let account = Entry {
            key: record::USAGE_KEY.to_vec(),
            value: encode_actions(record::Usage::default()),
            created: 1,
            revision: 1,
            version: 1,
            lease: 0,
        };

        for (lane_three, lane_four, lane_revision, valid) in
            [(2, 0, 11, true), (1, 1, 11, false), (2, 0, 10, false)]
        {
            let mut lanes = (0..LANES)
                .map(|lane| {
                    let mut slots = Slots::initial();
                    slots.used = match lane {
                        3 => lane_three,
                        4 => lane_four,
                        _ => 0,
                    };
                    let revision = if lane == 3 {
                        lane_revision
                    } else if slots.used == 0 {
                        1
                    } else {
                        11
                    };
                    Some(Entry {
                        key: key(lane),
                        value: slots.encode(lane),
                        created: 1,
                        revision,
                        version: if revision == 1 { 1 } else { 2 },
                        lease: 0,
                    })
                })
                .collect();
            let (usage, credits) = Credits::decode(&mut lanes, &account, true).unwrap();
            assert_eq!(usage.blobs, 2);

            let mut census = receipt_census(&credits);
            let result = scan_receipts(
                usage.blobs,
                async |_, cursor: Option<&[u8]>| {
                    assert!(cursor.is_none());
                    Ok((rows(), 2))
                },
                |row| {
                    let receipt =
                        Receipt::authenticate(row, 1, &fingerprint, OutputProfile::Standard)?;
                    census(&receipt)
                },
            )
            .await;
            if valid {
                result.unwrap();
            } else {
                assert_eq!(
                    result.unwrap_err().downcast_ref::<Status>().unwrap().code(),
                    Code::DataLoss
                );
            }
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
    fn pressure_plan_preserves_preview_and_counts_rows_and_digests_separately() {
        let stdout = ([0x11; 32], 7);
        let tree = ([0x22; 32], 41);
        let leaf = ([0x23; 32], 13);
        let mut receipts = Receipts(vec![
            receipt(0x11, 7, 10),
            receipt(0x11, 9, 11),
            receipt(0x11, 10, 12),
            receipt(0x12, 11, 13),
            receipt(0x22, 41, 14),
            receipt(0x23, 13, 15),
            receipt(0x24, 16, 16),
        ]);
        let (action, _) = super::super::turnover_tests::tree_row(&[stdout, tree, leaf]);
        let dependencies = super::super::action_row(&action, OutputProfile::Standard)
            .unwrap()
            .dependencies;
        receipts.protect(&dependencies).unwrap();
        receipts.protect(&[stdout]).unwrap();
        receipts.ticket(stdout, 10).unwrap();
        receipts.ticket(([0x12; 32], 11), 14).unwrap();

        let ports = [
            [19101, 19102, 19103],
            [19104, 19105, 19106],
            [19107, 19108, 19109],
        ];
        let route = |key: &record::Key| usize::from(key[0] >= 0x20);
        let usage = record::Usage {
            blobs: 7,
            actions: 2,
            action_bytes: 8193,
        };
        let render = |plan| {
            receipts
                .select(1, plan, &ports, route)
                .unwrap()
                .report(83, 63, 2, &ports, usage)
        };
        let preview = render(false);
        assert_eq!(
            preview,
            json!({
                "schema": "forge-quorum-turnover-candidates-v1",
                "revision": 83,
                "placement_revision": 63,
                "generation": 2,
                "entries": [{
                    "sha256": "11".repeat(32),
                    "size": "9",
                    "created_revision": "11",
                    "group": 0,
                    "ports": [19101, 19102, 19103],
                }],
            })
        );
        let mut plan = render(true);
        assert_eq!(plan["schema"], "forge-quorum-turnover-plan-v1");
        assert_eq!(
            plan["pressure"],
            json!({
                "referenced": 3,
                "repair_excluded": 2,
                "referenced_and_repair_excluded": 1,
                "eligible_rows": 3,
                "eligible_distinct_digests": 2,
                "eligible_logical_bytes": "35",
                "by_group": [
                    {
                        "group": 0, "ports": [19101, 19102, 19103], "receipts": 4,
                        "referenced": 1, "repair_excluded": 2,
                        "referenced_and_repair_excluded": 1, "eligible_rows": 2,
                        "eligible_logical_bytes": "19",
                    },
                    {
                        "group": 1, "ports": [19104, 19105, 19106], "receipts": 3,
                        "referenced": 2, "repair_excluded": 0,
                        "referenced_and_repair_excluded": 0, "eligible_rows": 1,
                        "eligible_logical_bytes": "16",
                    },
                    {
                        "group": 2, "ports": [19107, 19108, 19109], "receipts": 0,
                        "referenced": 0, "repair_excluded": 0,
                        "referenced_and_repair_excluded": 0, "eligible_rows": 0,
                        "eligible_logical_bytes": "0",
                    },
                ],
                "action_rows": 2,
                "action_bytes": "8193",
            })
        );
        plan.as_object_mut().unwrap().remove("pressure");
        plan["schema"] = preview["schema"].clone();
        assert_eq!(plan, preview);
    }

    #[test]
    fn pressure_plan_reports_all_eight_groups_when_empty() {
        let receipts = Receipts(Vec::new());
        let ports = std::array::from_fn::<_, 8, _>(|group| {
            let start = 19101 + 3 * group as u16;
            [start, start + 1, start + 2]
        });
        let plan = receipts
            .select(16, true, &ports, |_| unreachable!())
            .unwrap()
            .report(42, 40, 8, &ports, record::Usage::default());
        assert_eq!(plan["entries"], json!([]));
        assert_eq!(plan["pressure"]["eligible_distinct_digests"], 0);
        assert_eq!(plan["pressure"]["action_bytes"], "0");
        let groups = plan["pressure"]["by_group"].as_array().unwrap();
        assert_eq!(groups.len(), 8);
        for (group, row) in groups.iter().enumerate() {
            assert_eq!(row["group"], json!(group));
            assert_eq!(row["ports"], json!(ports[group]));
            assert_eq!(row["receipts"], 0);
            assert_eq!(row["eligible_logical_bytes"], "0");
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
        let selected: Vec<_> = receipts
            .classified()
            .filter_map(|(r, first)| first.then_some((r.pair, r.created)))
            .collect();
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
        assert_eq!(receipts.classified().filter(|(_, first)| *first).count(), 1);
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
        let action = super::super::action_row(&row, OutputProfile::Standard).unwrap();
        let mut receipts = Receipts(
            [stdout, tree]
                .into_iter()
                .chain((0..record::MAX_BLOBS as u32 - 2).map(make_pair))
                .map(|pair| Receipt {
                    pair,
                    created: 10,
                    referenced: false,
                    repair_excluded: false,
                })
                .collect(),
        );
        assert_eq!(receipts.0.len() as u64, record::MAX_BLOBS);
        receipts.protect(&action.dependencies).unwrap();
        let chosen = receipts
            .classified()
            .filter_map(|(receipt, first)| first.then_some(receipt.pair))
            .take(MAX_CANDIDATES);
        assert!(chosen.eq((1..=MAX_CANDIDATES as u32).map(make_pair)));
    }

    #[test]
    fn output_is_bounded_and_uses_distinct_digests_in_table_order() {
        let rows = (0..=u8::MAX)
            .flat_map(|digest| [receipt(digest, 1, 10), receipt(digest, 2, 11)])
            .collect();
        let receipts = Receipts(rows);
        let selected: Vec<_> = receipts
            .classified()
            .filter_map(|(r, first)| first.then_some(r.pair))
            .take(parse_limit("16").unwrap())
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
