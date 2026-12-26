//! Read catalog rows at a bounded, placement-fenced historical revision.
use super::{
    Role,
    client::{Collection, LIMIT, Page},
    growth,
    record::{self, Key},
    wire::Entry,
};
use forge_service::store::OBJECT_LIMIT;
use serde_json::{Value, json};
use sha2::{Digest, Sha256, digest::Output};
use std::{
    error::Error,
    io::{self, Write},
    time::Duration,
};
use tonic::Status;

mod cursor;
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

    fn valid_size(self, size: u64) -> bool {
        match self {
            Self::Receipts => (1..=OBJECT_LIMIT as u64).contains(&size),
            Self::Actions => i64::try_from(size).is_ok(),
        }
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
    let catalog = growth::open(file, Role::Operator).await?;
    let snapshot = catalog.snapshot(&[]).await?;
    let epoch = &snapshot.epoch;
    let collection = kind.collection();
    let offset = match continuation {
        Some(cursor) => {
            cursor.check(catalog.fingerprint, epoch.revision, snapshot.cut)?;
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
            let (key, size, summary) = summarize(kind, &row, epoch.origin, &catalog.fingerprint)?;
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

fn damaged() -> Status {
    Status::data_loss("invalid inventory row")
}

fn summarize(kind: Kind, row: &Entry, origin: i64, fingerprint: &Key) -> Result<(Key, u64, Value)> {
    let (prefix, _) = kind.collection().bounds();
    let (key, size) = row
        .key
        .strip_prefix(prefix)
        .and_then(|key| key.split_first_chunk::<32>())
        .and_then(|(key, size)| Some((*key, u64::from_be_bytes(size.try_into().ok()?))))
        .ok_or_else(damaged)?;
    if row.created <= origin
        || !kind.valid_size(size)
        || row.version - 1 > row.revision - row.created
    {
        return Err(damaged().into());
    }

    let mut summary = json!({
        "sha256": format!("{:x}", Output::<Sha256>::from(key)),
        "size": size.to_string(),
        "mod_revision": row.revision.to_string(),
    });
    match kind {
        Kind::Receipts => {
            if row.version != 1
                || row.revision != row.created
                || record::open(&row.key, &row.value)? != fingerprint
            {
                return Err(damaged().into());
            }
        }
        Kind::Actions => {
            let payload = record::open_action(&row.key, &row.value)?;
            let (result, _) = crate::action_record::split(payload)?;
            let mut dependencies = crate::actions::stored_dependencies(payload)?;
            dependencies.sort_unstable();
            let mut hash = Sha256::new().chain_update(b"forge-quorum-inventory-closure-v1\0");
            let mut bytes = 0_u64;
            for &(key, size) in &dependencies {
                if size > OBJECT_LIMIT as u64 || size == 0 && key != <Key>::from(Sha256::digest([]))
                {
                    return Err(damaged().into());
                }
                hash.update(key);
                hash.update(size.to_be_bytes());
                bytes += size;
            }
            summary["result_bytes"] = json!(result.len().to_string());
            summary["charged_bytes"] = json!(payload.len().to_string());
            summary["record_bytes"] = json!(row.value.len().to_string());
            summary["dependency_count"] = json!(dependencies.len());
            summary["dependency_bytes"] = json!(bytes.to_string());
            summary["closure_sha256"] = json!(format!("{:x}", hash.finalize()));
        }
    }
    Ok((key, size, summary))
}

#[cfg(test)]
mod tests;
