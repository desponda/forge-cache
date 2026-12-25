//! Audit one etcdctl JSON snapshot from the fixed 24-record quorum drill.
#![forbid(unsafe_code)]

#[path = "quorum-audit/corpus.rs"]
mod corpus;
#[path = "quorum-audit/format.rs"]
mod format;
#[cfg(test)]
#[path = "quorum-audit/tests.rs"]
mod tests;

use serde_json::{Value, json};
use std::{
    collections::BTreeSet,
    fs::File,
    io::{self, Read},
    path::Path,
    process::ExitCode,
};

type Result<T> = std::result::Result<T, String>;

const MAX_INPUT: usize = 128 << 10;
const MAX_CONFIG: usize = 4096;
const CONFIG: &[u8] = b"/forge/v1/config";
const USAGE: &[u8] = b"/forge/v1/usage";
const BLOB: &[u8] = b"/forge/v1/b/";
const ACTION: &[u8] = b"/forge/v1/a/";
const ROWS: usize = 2 + 4 * corpus::RECORDS as usize;

fn bounded(input: impl Read, limit: usize) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    input
        .take(limit as u64 + 1)
        .read_to_end(&mut bytes)
        .map_err(|error| error.to_string())?;
    if bytes.len() > limit {
        return Err(format!("input exceeds the {limit}-byte audit limit"));
    }
    Ok(bytes)
}

fn config_file(path: &Path) -> Result<Vec<u8>> {
    let metadata = path.metadata().map_err(|error| error.to_string())?;
    if !metadata.is_file() || metadata.len() > MAX_CONFIG as u64 {
        return Err("expected a bounded regular configuration file".into());
    }
    bounded(
        File::open(path).map_err(|error| error.to_string())?,
        MAX_CONFIG,
    )
}

fn number(value: &Value, field: &str) -> Result<u64> {
    value[field]
        .as_u64()
        .ok_or_else(|| format!("expected numeric {field}"))
}

fn encoded(value: &Value, field: &str, limit: usize) -> Result<Vec<u8>> {
    value[field]
        .as_str()
        .ok_or_else(|| format!("missing {field}"))
        .and_then(|text| format::base64(text, limit).map_err(|error| format!("{field}: {error}")))
}

fn audit(snapshot: &[u8], expected_config: &[u8]) -> Result<Value> {
    let identity = format::configuration(expected_config)?;
    let document: Value = serde_json::from_slice(snapshot).map_err(|error| error.to_string())?;
    let rows = document["kvs"]
        .as_array()
        .ok_or("missing catalog snapshot rows")?;
    if rows.len() != ROWS
        || number(&document, "count")? != ROWS as u64
        || document
            .get("more")
            .is_some_and(|more| more.as_bool() != Some(false))
    {
        return Err(format!("expected exactly {ROWS} complete catalog rows"));
    }
    let header = &document["header"];
    let revision = number(header, "revision")?;
    if revision == 0
        || number(header, "cluster_id")? != identity.cluster
        || !identity.members.contains(&number(header, "member_id")?)
    {
        return Err("snapshot header does not match the pinned catalog".into());
    }

    let (mut blobs, mut actions) = corpus::expected();
    let mut seen = BTreeSet::new();
    let mut counted = [0u64; 3];
    let mut usage = None;
    for row in rows {
        let key = encoded(row, "key", BLOB.len() + 40)?;
        if !seen.insert(key.clone()) {
            return Err("duplicate catalog key".into());
        }
        let value = encoded(row, "value", MAX_CONFIG)?;
        let create = number(row, "create_revision")?;
        let modified = number(row, "mod_revision")?;
        let version = number(row, "version")?;
        if create == 0
            || create > modified
            || modified > revision
            || version == 0
            || version > modified - create + 1
            || row
                .get("lease")
                .is_some_and(|lease| lease.as_u64() != Some(0))
        {
            return Err("invalid catalog key revision or nonzero lease".into());
        }
        if (key == CONFIG || key.starts_with(BLOB)) && (version != 1 || create != modified) {
            return Err("immutable catalog key was modified".into());
        }
        if key == CONFIG {
            if value != expected_config {
                return Err("catalog configuration differs from the canonical file".into());
            }
            continue;
        }
        let payload = format::payload(&key, &value)?;
        if key == USAGE {
            let mut fields = payload;
            let counters = [
                u64::from_be_bytes(format::field(&mut fields)?),
                u64::from_be_bytes(format::field(&mut fields)?),
                u64::from_be_bytes(format::field(&mut fields)?),
            ];
            if !fields.is_empty() {
                return Err("invalid usage record length".into());
            }
            usage = Some(counters);
        } else if let Some(suffix) = key.strip_prefix(BLOB) {
            let digest = format::digest_key(suffix)?;
            if !blobs.remove(&digest) {
                return Err("unexpected blob digest or declared size".into());
            }
            if payload != identity.fingerprint {
                return Err("blob fingerprint differs from the canonical configuration".into());
            }
            counted[0] += 1;
        } else if let Some(suffix) = key.strip_prefix(ACTION) {
            let digest = format::digest_key(suffix)?;
            let expected = actions
                .remove(&digest)
                .ok_or("unexpected action digest or declared size")?;
            if payload != expected {
                return Err("action payload differs from the final committed result".into());
            }
            counted[1] += 1;
            counted[2] += payload.len() as u64;
        } else {
            return Err("unexpected catalog key prefix".into());
        }
    }
    if !seen.contains(CONFIG) || !blobs.is_empty() || !actions.is_empty() {
        return Err("missing expected configuration, blob or action keys".into());
    }
    if usage != Some(counted) {
        return Err(
            "usage does not match the observed catalog counts or logical action bytes".into(),
        );
    }
    Ok(json!({
        "revision": revision,
        "records": corpus::RECORDS,
        "blob_keys": counted[0],
        "action_keys": counted[1],
        "action_bytes": counted[2],
    }))
}

fn run() -> Result<()> {
    let mut args = std::env::args_os().skip(1);
    let Some(path) = args.next() else {
        return Err("usage: quorum-audit CONFIG < ETCDCTL_RANGE_JSON".into());
    };
    if args.next().is_some() {
        return Err("usage: quorum-audit CONFIG < ETCDCTL_RANGE_JSON".into());
    }
    let config = config_file(Path::new(&path))?;
    let input = bounded(io::stdin().lock(), MAX_INPUT)?;
    println!("{}", audit(&input, &config)?);
    Ok(())
}

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("quorum-audit: {error}");
            ExitCode::FAILURE
        }
    }
}
