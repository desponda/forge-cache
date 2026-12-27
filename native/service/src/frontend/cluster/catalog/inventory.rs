//! Read catalog rows at a bounded, placement-fenced historical revision.
use super::{
    Catalog, Role,
    client::{ActionBucket, ActionPage, Collection, LIMIT, Page},
    growth,
    operations::Snapshot,
    record::{self, Key},
    wire::Entry,
};
use crate::actions::{OutputProfile, stored_dependencies_with_profile};
use forge_service::store::{LARGE_OBJECT_LIMIT, OBJECT_LIMIT};
use serde_json::{Value, json};
use sha2::{Digest, Sha256, digest::Output};
use std::{
    error::Error,
    io::{self, Write},
    time::Duration,
};
use tonic::Status;

mod candidates;
mod cursor;
pub(super) use candidates::candidates;
use cursor::Cursor;

type Result<T> = std::result::Result<T, Box<dyn Error>>;
const SCHEMA: &str = "forge-quorum-inventory-v1";
const DEADLINE: Duration = Duration::from_secs(20);
const REPLY_LIMIT: usize = 32 << 10;
const ACTION_VALUE_BUDGET: usize = 4 << 20;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Kind {
    Receipts,
    Actions,
}

impl Kind {
    fn name(self) -> &'static str {
        match self {
            Self::Receipts => "receipts",
            Self::Actions => "actions",
        }
    }

    fn collection(self) -> Collection {
        match self {
            Self::Receipts => Collection::Receipts,
            Self::Actions => Collection::Actions,
        }
    }

    fn count_limit(self) -> u64 {
        match self {
            Self::Receipts => record::MAX_BLOBS,
            Self::Actions => record::MAX_ACTIONS,
        }
    }

    fn valid_size(self, size: u64, profile: OutputProfile) -> bool {
        match self {
            Self::Receipts => (1..=object_limit(profile)).contains(&size),
            Self::Actions => i64::try_from(size).is_ok(),
        }
    }
}

fn object_limit(profile: OutputProfile) -> u64 {
    match profile {
        OutputProfile::Standard => OBJECT_LIMIT as u64,
        OutputProfile::Large => LARGE_OBJECT_LIMIT as u64,
    }
}

fn snapshot_profile(snapshot: &Snapshot) -> OutputProfile {
    if snapshot.epoch.routes.current.large {
        OutputProfile::Large
    } else {
        OutputProfile::Standard
    }
}

pub(crate) async fn inventory(file: &str, kind: &str, limit: &str, cursor: &str) -> Result<()> {
    let kind = match kind {
        "receipts" => Kind::Receipts,
        "actions" => Kind::Actions,
        _ => return Err("quorum-inventory kind must be receipts or actions".into()),
    };
    let limit = limit
        .parse::<usize>()
        .ok()
        .filter(|&value| (1..=LIMIT).contains(&value) && value.to_string() == limit)
        .ok_or("quorum-inventory limit must be a decimal integer from 1 to 64")?;
    let cursor = if cursor == "-" {
        None
    } else {
        Some(Cursor::decode(cursor, kind)?)
    };
    let report = tokio::time::timeout(DEADLINE, observe(file, kind, limit, cursor))
        .await
        .map_err(|_| "quorum-inventory exceeded its 20 second deadline")??;
    if report.len() > REPLY_LIMIT {
        return Err("quorum-inventory report exceeds 32 KiB".into());
    }
    writeln!(io::stdout().lock(), "{report}")?;
    Ok(())
}

async fn observe(
    file: &str,
    kind: Kind,
    limit: usize,
    continuation: Option<Cursor>,
) -> Result<String> {
    let catalog = growth::open(file, Role::Inspect).await?;
    let snapshot = catalog.snapshot(&[]).await?;
    let epoch = &snapshot.epoch;
    let profile = snapshot_profile(&snapshot);
    let collection = kind.collection();
    let offset = match continuation {
        Some(cursor) => {
            cursor.check(catalog.fingerprint, epoch.revision, snapshot.cut)?;
            if cursor
                .after
                .is_some_and(|(_, size)| !kind.valid_size(size, profile))
            {
                return Err(cursor::invalid());
            }
            cursor
        }
        None => Cursor {
            fingerprint: catalog.fingerprint,
            epoch: epoch.revision,
            cut: snapshot.cut,
            remaining: match kind {
                Kind::Receipts => snapshot.usage.blobs,
                Kind::Actions => snapshot.usage.actions,
            },
            after: None,
        },
    };
    let (prefix, _) = collection.bounds();
    let mut after = offset
        .after
        .map(|(key, size)| record::digest_key(prefix, key, size));
    let mut last = offset.after;
    let mut entries = Vec::with_capacity(limit);
    let mut remaining = offset.remaining;
    let mut action_value_bytes = 0;

    // The action RPC reads at most one value (up to 1 MiB plus its seal).
    // Retain only compact row summaries. The last value can overshoot the
    // 4 MiB admission threshold by at most one value.
    loop {
        let (rows, count) = catalog
            .client
            .inventory_page(Page {
                epoch: offset.epoch,
                cut: Some(offset.cut),
                cursor: after.as_deref(),
                collection,
                limit: if kind == Kind::Actions { 1 } else { limit },
            })
            .await?;
        if count != remaining {
            return Err("inventory row count disagrees with the catalog cut".into());
        }
        remaining -= rows.len() as u64;
        for row in rows {
            let (key, size, summary) =
                summarize(kind, &row, epoch.origin, &catalog.fingerprint, profile)?;
            last = Some((key, size));
            action_value_bytes += row.value.len();
            after = Some(row.key);
            entries.push(summary);
        }
        if kind == Kind::Receipts
            || remaining == 0
            || entries.len() == limit
            || action_value_bytes >= ACTION_VALUE_BUDGET
        {
            break;
        }
    }

    let next_cursor = if remaining == 0 {
        None
    } else {
        Some(
            Cursor {
                remaining,
                after: last,
                ..offset
            }
            .encode(kind)?,
        )
    };
    Ok(json!({
        "schema": SCHEMA,
        "kind": kind.name(),
        "revision": offset.cut,
        "placement_revision": offset.epoch,
        "generation": epoch.routes.current.generation,
        "entries": entries,
        "remaining": remaining,
        "next_cursor": next_cursor,
    })
    .to_string())
}

/// Prove the marked receipt pairs are absent from all action closures at
/// the supplied cut. The caller must still fence the retirement transaction.
pub(super) async fn ensure_unreferenced(
    catalog: &Catalog,
    snapshot: &Snapshot,
    candidates: &[(Key, u64, i64)],
) -> Result<()> {
    validate_retirement_cohort(candidates, snapshot_profile(snapshot))?;
    visit_actions(catalog, snapshot, |dependencies| {
        reject_referenced(dependencies, candidates)
    })
    .await
}

fn validate_retirement_cohort(
    candidates: &[(Key, u64, i64)],
    profile: OutputProfile,
) -> std::result::Result<(), Status> {
    if !(1..=16).contains(&candidates.len()) {
        return Err(Status::invalid_argument(
            "invalid receipt retirement cohort size",
        ));
    }
    if candidates
        .iter()
        .any(|&(_, size, _)| !Kind::Receipts.valid_size(size, profile))
    {
        return Err(Status::invalid_argument(
            "invalid receipt retirement object size",
        ));
    }
    Ok(())
}

async fn visit_actions(
    catalog: &Catalog,
    snapshot: &Snapshot,
    visit: impl FnMut(&[crate::action_record::Edge]) -> Result<()>,
) -> Result<()> {
    scan_actions(
        snapshot.usage,
        snapshot.epoch.origin,
        snapshot_profile(snapshot),
        async |bucket, cursor| {
            catalog
                .client
                .action_page(ActionPage {
                    epoch: snapshot.epoch.revision,
                    cut: snapshot.cut,
                    cursor,
                    bucket,
                })
                .await
        },
        visit,
    )
    .await
}

async fn scan_actions(
    usage: record::Usage,
    origin: i64,
    profile: OutputProfile,
    mut page: impl AsyncFnMut(
        ActionBucket,
        Option<&[u8]>,
    ) -> std::result::Result<(Vec<Entry>, u64), Status>,
    mut visit: impl FnMut(&[crate::action_record::Edge]) -> Result<()>,
) -> Result<()> {
    let mut remaining = usage.actions;
    let mut bytes_left = usage.action_bytes;
    for bucket in ActionBucket::all(usage.actions, usage.action_bytes) {
        let mut after = None::<Vec<u8>>;
        let mut suffix = None;
        loop {
            let (rows, count) = page(bucket, after.as_deref()).await?;
            let received = rows.len() as u64;
            if count > remaining
                || suffix.is_some_and(|expected| count != expected)
                || received > count
                || count != 0 && received == 0
            {
                return Err(action_count_mismatch().into());
            }
            for row in rows {
                row_identity(Kind::Actions, &row, origin, profile)?;
                let action = action_row(&row, profile)?;
                bytes_left = bytes_left
                    .checked_sub(action.charged_bytes as u64)
                    .ok_or_else(action_bytes_mismatch)?;
                visit(&action.dependencies)?;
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
        return Err(action_count_mismatch().into());
    }
    if bytes_left != 0 {
        return Err(action_bytes_mismatch().into());
    }
    Ok(())
}

fn action_count_mismatch() -> Status {
    Status::data_loss("action row count disagrees with the catalog cut")
}

fn action_bytes_mismatch() -> Status {
    Status::data_loss("charged action bytes disagree with the catalog cut")
}

fn reject_referenced(
    dependencies: &[crate::action_record::Edge],
    candidates: &[(Key, u64, i64)],
) -> Result<()> {
    if dependencies.iter().any(|&(hash, size)| {
        candidates
            .iter()
            .any(|&(key, len, _)| (hash, size) == (key, len))
    }) {
        return Err(Status::failed_precondition("receipt is referenced by a stored action").into());
    }
    Ok(())
}

fn damaged() -> Status {
    Status::data_loss("invalid inventory row")
}

fn row_identity(
    kind: Kind,
    row: &Entry,
    origin: i64,
    profile: OutputProfile,
) -> std::result::Result<(Key, u64), Status> {
    let (prefix, _) = kind.collection().bounds();
    let (key, size) = decode_pair(&row.key, prefix)?;
    if row.created <= origin
        || !kind.valid_size(size, profile)
        || row.version - 1 > row.revision - row.created
    {
        return Err(damaged());
    }
    Ok((key, size))
}

fn decode_pair(raw: &[u8], prefix: &[u8]) -> std::result::Result<(Key, u64), Status> {
    raw.strip_prefix(prefix)
        .and_then(|key| key.split_first_chunk::<32>())
        .and_then(|(key, size)| Some((*key, u64::from_be_bytes(size.try_into().ok()?))))
        .ok_or_else(damaged)
}

struct ActionRow {
    result_bytes: usize,
    charged_bytes: usize,
    dependencies: Vec<crate::action_record::Edge>,
}

fn action_row(row: &Entry, profile: OutputProfile) -> Result<ActionRow> {
    let payload = record::open_action(&row.key, &row.value)?;
    let (result, _) = crate::action_record::split(payload)?;
    let dependencies = stored_dependencies_with_profile(payload, profile)?;
    for &(key, size) in &dependencies {
        if size > object_limit(profile) || size == 0 && key != <Key>::from(Sha256::digest([])) {
            return Err(damaged().into());
        }
    }
    Ok(ActionRow {
        result_bytes: result.len(),
        charged_bytes: payload.len(),
        dependencies,
    })
}

/// Check the same row and closure as inventory before considering an action
/// for pressure relief. A newer action than the usage row cannot be charged.
pub(super) fn pressure_row(
    row: &Entry,
    origin: i64,
    usage_revision: i64,
) -> std::result::Result<(Key, u64, u64), Status> {
    if row.revision > usage_revision {
        return Err(damaged());
    }
    let (digest, size) = row_identity(Kind::Actions, row, origin, OutputProfile::Large)?;
    let action = action_row(row, OutputProfile::Large).map_err(|_| damaged())?;
    Ok((digest, size, action.charged_bytes as u64))
}

fn summarize(
    kind: Kind,
    row: &Entry,
    origin: i64,
    fingerprint: &Key,
    profile: OutputProfile,
) -> Result<(Key, u64, Value)> {
    let (key, size) = row_identity(kind, row, origin, profile)?;
    let mut summary = json!({
        "sha256": format!("{:x}", Output::<Sha256>::from(key)),
        "size": size.to_string(),
        "mod_revision": row.revision.to_string(),
    });
    match kind {
        Kind::Receipts => authenticate_receipt(row, fingerprint)?,
        Kind::Actions => {
            let mut action = action_row(row, profile)?;
            action.dependencies.sort_unstable();
            let mut hash = Sha256::new().chain_update(b"forge-quorum-inventory-closure-v1\0");
            let mut bytes = 0_u64;
            for &(key, size) in &action.dependencies {
                hash.update(key);
                hash.update(size.to_be_bytes());
                bytes += size;
            }
            summary["result_bytes"] = json!(action.result_bytes.to_string());
            summary["charged_bytes"] = json!(action.charged_bytes.to_string());
            summary["record_bytes"] = json!(row.value.len().to_string());
            summary["dependency_count"] = json!(action.dependencies.len());
            summary["dependency_bytes"] = json!(bytes.to_string());
            summary["closure_sha256"] = json!(format!("{:x}", hash.finalize()));
        }
    }
    Ok((key, size, summary))
}

fn authenticate_receipt(row: &Entry, fingerprint: &Key) -> std::result::Result<(), Status> {
    if row.version != 1
        || row.revision != row.created
        || record::open(&row.key, &row.value)? != fingerprint
    {
        return Err(damaged());
    }
    Ok(())
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod turnover_tests;
