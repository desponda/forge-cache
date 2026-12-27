//! Audit the fixed quorum race or shared large-cache fixture.
#![forbid(unsafe_code)]

#[path = "quorum-audit/corpus.rs"]
mod corpus;
#[path = "support/evidence_json.rs"]
mod evidence_json;
#[path = "quorum-audit/format.rs"]
mod format;
#[path = "quorum-audit/large.rs"]
mod large;
#[path = "quorum-audit/striped.rs"]
mod striped;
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

fn audit(snapshot: &[u8], expected_config: &[u8], post_race: bool) -> Result<Value> {
    let identity = format::configuration(expected_config)?;
    let (mut blobs, mut actions) = corpus::expected();
    let mut races = if post_race {
        corpus::race(&mut blobs)
    } else {
        Default::default()
    };
    let mut stripes = striped::Ledger::new(identity.profile);
    let controls = stripes.as_ref().map_or(0, striped::Ledger::control_rows);
    let expected_rows = 2 + controls + blobs.len() + actions.len() + races.len();
    let extra_rows = stripes
        .as_ref()
        .map_or(0, |ledger| ledger.ticket_limit(blobs.len()));
    let records = blobs.len() / 3;
    let document = if stripes.is_some() {
        let text = std::str::from_utf8(snapshot).map_err(|error| error.to_string())?;
        evidence_json::parse(text).map_err(|error| error.to_string())?
    } else {
        serde_json::from_slice(snapshot).map_err(|error| error.to_string())?
    };
    let rows = document["kvs"]
        .as_array()
        .ok_or("missing catalog snapshot rows")?;
    if !(expected_rows..=expected_rows + extra_rows).contains(&rows.len())
        || number(&document, "count")? != rows.len() as u64
        || document
            .get("more")
            .is_some_and(|more| more.as_bool() != Some(false))
    {
        if extra_rows == 0 {
            return Err(format!(
                "expected exactly {expected_rows} complete catalog rows"
            ));
        }
        return Err("expected a complete catalog range with bounded repair tickets".into());
    }
    let header = &document["header"];
    let revision = number(header, "revision")?;
    if revision == 0
        || (stripes.is_some() && revision > i64::MAX as u64)
        || number(header, "cluster_id")? != identity.cluster
        || !identity.members.contains(&number(header, "member_id")?)
    {
        return Err("snapshot header does not match the pinned catalog".into());
    }

    let mut seen = BTreeSet::new();
    let mut counted = [0u64; 3];
    let mut config_origin = None;
    let mut usage = None;
    let mut earliest_publication = revision;
    let mut latest_publication = 0;
    let mut winners = [0; corpus::RACE_ROUNDS];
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
            || (stripes.is_some() && version == 1 && create != modified)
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
            config_origin = Some(create);
            continue;
        }
        let payload = format::payload(&key, &value)?;
        if key == USAGE {
            let mut fields = payload;
            let blobs = if stripes.is_some() {
                0
            } else {
                u64::from_be_bytes(format::field(&mut fields)?)
            };
            let counters = [
                blobs,
                u64::from_be_bytes(format::field(&mut fields)?),
                u64::from_be_bytes(format::field(&mut fields)?),
            ];
            if !fields.is_empty() {
                return Err("invalid usage record length".into());
            }
            usage = Some((create, modified, counters));
            continue;
        }
        if let Some(ledger) = &mut stripes
            && ledger.control_or_ticket(&key, payload, create, modified, &identity.fingerprint)?
        {
            continue;
        }
        earliest_publication = earliest_publication.min(create);
        if stripes.is_none() || key.starts_with(ACTION) {
            latest_publication = latest_publication.max(modified);
        }
        if let Some(suffix) = key.strip_prefix(BLOB) {
            let digest = format::digest_key(suffix)?;
            if !blobs.remove(&digest) {
                return Err("unexpected blob digest or declared size".into());
            }
            if payload != identity.fingerprint {
                return Err("blob fingerprint differs from the canonical configuration".into());
            }
            if let Some(ledger) = &mut stripes {
                ledger.receipts.insert(digest, create);
            }
            counted[0] += 1;
        } else if let Some(suffix) = key.strip_prefix(ACTION) {
            let digest = format::digest_key(suffix)?;
            if let Some(expected) = actions.remove(&digest) {
                if payload != expected {
                    return Err("action payload differs from the final committed result".into());
                }
                if version != 2 {
                    return Err("expected the original action and its replacement".into());
                }
            } else if let Some(race) = races.remove(&digest) {
                if version != 3 {
                    return Err("expected the initial race action and two overwrites".into());
                }
                let winner = race
                    .candidates
                    .iter()
                    .position(|candidate| candidate == payload)
                    .ok_or("race action differs from either exact winner")?;
                winners[race.round] = winner + 1;
            } else {
                return Err("unexpected action digest or declared size".into());
            }
            counted[1] += 1;
            counted[2] += payload.len() as u64;
        } else {
            return Err("unexpected catalog key prefix".into());
        }
    }
    if !seen.contains(CONFIG) || !blobs.is_empty() || !actions.is_empty() || !races.is_empty() {
        return Err("missing expected configuration, blob or action keys".into());
    }
    let (usage_origin, usage_revision, counters) = usage.ok_or("missing catalog usage row")?;
    let mut usage_counts = counted;
    if stripes.is_some() {
        usage_counts[0] = 0;
    }
    if counters != usage_counts {
        return Err(
            "usage does not match the observed catalog counts or logical action bytes".into(),
        );
    }
    // Bootstrap creates CONFIG and usage together. Every action publication
    // updates usage in the same transaction. Striped receipts update lanes.
    if config_origin != Some(usage_origin) {
        return Err("configuration and usage creation revisions differ".into());
    }
    if earliest_publication <= usage_origin {
        return Err("publication was created before or with the catalog".into());
    }
    if latest_publication > usage_revision {
        return Err("publication is newer than the usage revision".into());
    }
    let mut receipt = json!({
        "revision": revision,
        "records": records,
        "blob_keys": counted[0],
        "action_keys": counted[1],
        "action_bytes": counted[2],
        "config_sha256": format::hex(identity.fingerprint),
        "owner_pins": identity.pins.map(format::hex),
    });
    if let Some(ledger) = stripes {
        let (lanes, tickets) = ledger.verify(usage_origin)?;
        receipt["receipt_lanes"] = json!(lanes);
        receipt["repair_tickets"] = json!(tickets);
    }
    if post_race {
        receipt["race_winners"] = json!(winners);
    }
    Ok(receipt)
}

fn run() -> Result<()> {
    const USAGE: &str = concat!(
        "usage: quorum-audit CONFIG [--post-race] < ETCDCTL_RANGE_JSON\n",
        "       quorum-audit large-health REPORT\n",
        "       quorum-audit large-action empty|seeded STATUS RECEIPTS ACTIONS",
    );
    let mut args = std::env::args_os().skip(1);
    let Some(path) = args.next() else {
        return Err(USAGE.into());
    };
    if path == "large-health" {
        let report = args.next().filter(|_| args.next().is_none()).ok_or(USAGE)?;
        return large::health(&large::document(Path::new(&report))?);
    }
    if path == "large-action" {
        let (Some(phase), Some(status), Some(receipts), Some(actions), None) = (
            args.next(),
            args.next(),
            args.next(),
            args.next(),
            args.next(),
        ) else {
            return Err(USAGE.into());
        };
        let phase = match phase.to_str() {
            Some("empty") => large::Phase::Empty,
            Some("seeded") => large::Phase::Seeded,
            _ => return Err(USAGE.into()),
        };
        let status = large::document(Path::new(&status))?;
        let receipts = large::document(Path::new(&receipts))?;
        let actions = large::document(Path::new(&actions))?;
        println!("{}", large::action(phase, &status, &receipts, &actions)?);
        return Ok(());
    }
    let post_race = match args.next() {
        None => false,
        Some(flag) if flag == "--post-race" && args.next().is_none() => true,
        Some(_) => return Err(USAGE.into()),
    };
    let config = config_file(Path::new(&path))?;
    let input = bounded(io::stdin().lock(), MAX_INPUT)?;
    println!("{}", audit(&input, &config, post_race)?);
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
