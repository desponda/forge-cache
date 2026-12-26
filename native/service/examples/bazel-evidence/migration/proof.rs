use crate::{evidence, evidence::Result, evidence_json};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, File},
    io::{self, Read},
    path::{Component, Path, PathBuf},
};

const MAX_FILE: u64 = 128 << 20;
const MAX_PHASE_BYTES: u64 = 256 << 20;

#[derive(Debug, PartialEq, Eq)]
pub(super) struct Artifact {
    pub(super) bytes: u64,
    pub(super) sha256: String,
}

#[derive(Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct Action {
    target: String,
    mnemonic: String,
    outputs: Vec<String>,
}

#[derive(Debug, PartialEq, Eq)]
pub(super) struct ActionEvidence {
    spawn: [u8; 32],
    action_digest: (String, u64),
}

#[derive(Debug, PartialEq, Eq)]
pub(super) struct Observation {
    pub(super) actions: BTreeMap<Action, ActionEvidence>,
    pub(super) outputs: Vec<(String, Artifact)>,
}

pub(super) fn artifacts(
    base: &Path,
    bin: &Path,
    selected: &[PathBuf],
) -> Result<Vec<(String, Artifact)>> {
    if !fs::symlink_metadata(base).is_ok_and(|metadata| metadata.is_dir())
        || evidence::canonicalize(bin)?.as_os_str() != bin.as_os_str()
        || !bin.is_dir()
    {
        return Err("expected a real Bazel bin directory in the fresh output base".into());
    }
    let relative = bin
        .strip_prefix(base)
        .map_err(|_| "Bazel bin directory is outside the fresh output base")?;
    let components: Vec<_> = relative.components().collect();
    let [
        Component::Normal(execroot),
        Component::Normal(_),
        Component::Normal(output),
        Component::Normal(_),
        Component::Normal(leaf),
    ] = components.as_slice()
    else {
        return Err("unexpected Bazel output tree layout".into());
    };
    if *execroot != "execroot" || *output != "bazel-out" || *leaf != "bin" {
        return Err("unexpected Bazel output tree layout".into());
    }

    let prefix: PathBuf = components[2..]
        .iter()
        .map(|part| part.as_os_str())
        .collect();
    let mut remaining = MAX_PHASE_BYTES;
    let mut result = Vec::with_capacity(selected.len());
    for relative in selected {
        let path = bin.join(relative);
        if evidence::canonicalize(&path)?.as_os_str() != path.as_os_str() {
            return Err("selected output uses a symlink".into());
        }
        let metadata = fs::symlink_metadata(&path).map_err(|error| error.to_string())?;
        if !metadata.is_file() || metadata.len() > remaining.min(MAX_FILE) {
            return Err("expected a regular output within the migration byte limits".into());
        }
        let mut hash = Sha256::new();
        let limit = remaining.min(MAX_FILE);
        let bytes = io::copy(
            &mut File::open(&path)
                .map_err(|error| error.to_string())?
                .take(limit + 1),
            &mut hash,
        )
        .map_err(|error| error.to_string())?;
        if bytes != metadata.len() || bytes > limit {
            return Err(
                "output changed while hashing or exceeded the migration byte limits".into(),
            );
        }
        remaining -= bytes;
        let key = prefix
            .join(relative)
            .into_os_string()
            .into_string()
            .map_err(|_| "selected output path is not UTF-8")?;
        result.push((
            key,
            Artifact {
                bytes,
                sha256: format!("{:x}", hash.finalize()),
            },
        ));
    }
    Ok(result)
}

pub(super) fn check_log(
    text: &str,
    outputs: &[(String, Artifact)],
    remote: bool,
) -> Result<BTreeMap<Action, ActionEvidence>> {
    if text.len() > evidence::LOG_LIMIT {
        return Err("execution log exceeds the migration byte limit".into());
    }
    let mut records = serde_json::Deserializer::from_str(text).into_iter::<Value>();
    let mut actions = BTreeMap::new();
    let mut verified = BTreeSet::new();
    for index in 0..=evidence::RECORD_LIMIT {
        let start = records.byte_offset();
        let Some(value) = records.next() else { break };
        if index == evidence::RECORD_LIMIT {
            return Err("execution log exceeds the migration record limit".into());
        }
        let invalid = || format!("record {}: invalid execution log JSON", index + 1);
        value.map_err(|_| invalid())?;
        let row =
            evidence_json::parse(&text[start..records.byte_offset()]).map_err(|_| invalid())?;
        let action = checked_action(&row, remote)
            .map_err(|error| format!("record {}: {error}", index + 1))?;
        for (id, (path, artifact)) in outputs.iter().enumerate() {
            if action.outputs.contains(path) {
                verify_output(&row, path, artifact)?;
                if !verified.insert(id) {
                    return Err("selected output has more than one recorded producer".into());
                }
            }
        }
        let proof =
            action_evidence(&row).map_err(|error| format!("record {}: {error}", index + 1))?;
        if actions.insert(action, proof).is_some() {
            return Err("duplicate recorded action identity".into());
        }
    }
    if actions.is_empty() || verified.len() != outputs.len() {
        return Err(
            "expected recorded actions and a verified producer for every selected file".into(),
        );
    }
    Ok(actions)
}

fn checked_action(row: &Value, remote: bool) -> Result<Action> {
    if row
        .get("status")
        .is_some_and(|value| value.as_str() != Some(""))
        || row
            .get("exitCode")
            .is_some_and(|value| value.as_i64() != Some(0))
    {
        return Err("recorded action was unsuccessful".into());
    }
    let local = matches!(
        row["runner"].as_str(),
        Some("local" | "linux-sandbox" | "processwrapper-sandbox" | "worker" | "sandboxed-worker")
    );
    let hit = row.get("cacheHit");
    let accepted = if remote {
        row["runner"] == "remote cache hit" && hit.and_then(Value::as_bool) == Some(true)
    } else {
        local && hit.is_none_or(|value| value.as_bool() == Some(false))
    };
    if !accepted {
        return Err(if remote {
            "expected a remote hit"
        } else {
            "expected a local execution"
        }
        .into());
    }
    let target = row
        .get("targetLabel")
        .map_or(Some(""), Value::as_str)
        .ok_or("invalid target label in execution log")?
        .to_owned();
    let mnemonic = row["mnemonic"]
        .as_str()
        .filter(|part| !part.is_empty())
        .ok_or("missing execution mnemonic")?
        .to_owned();
    let mut outputs = row["listedOutputs"]
        .as_array()
        .filter(|paths| !paths.is_empty())
        .ok_or("missing listed outputs")?
        .iter()
        .map(|part| {
            part.as_str()
                .filter(|path| !path.is_empty())
                .map(str::to_owned)
                .ok_or("invalid listed output")
        })
        .collect::<std::result::Result<Vec<_>, _>>()?;
    outputs.sort_unstable();
    if outputs.windows(2).any(|pair| pair[0] == pair[1]) {
        return Err("duplicate listed output".into());
    }
    Ok(Action {
        target,
        mnemonic,
        outputs,
    })
}

fn byte_count(value: Option<&Value>) -> Option<u64> {
    value.map_or(Some(0), |value| {
        let raw = value.as_str()?;
        let size = raw.parse::<u64>().ok()?;
        (size.to_string() == raw && size <= i64::MAX as u64).then_some(size)
    })
}

fn text_field<'a>(item: &'a Value, field: &str) -> Option<&'a str> {
    item.get(field).map_or(Some(""), Value::as_str)
}

fn is_sha256(hash: &str) -> bool {
    hash.len() == 64 && hash.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

fn digest(value: &Value) -> Option<(&str, u64)> {
    let algorithm = value["hashFunctionName"].as_str()?;
    if !matches!(algorithm, "SHA-256" | "SHA256") {
        return None;
    }
    let hash = value["hash"].as_str().filter(|hash| is_sha256(hash))?;
    Some((hash, byte_count(value.get("sizeBytes"))?))
}

fn named_values(rows: &[Value]) -> Option<BTreeMap<&str, &str>> {
    let mut values = BTreeMap::new();
    for row in rows {
        let name = row["name"].as_str().filter(|name| !name.is_empty())?;
        if values.insert(name, text_field(row, "value")?).is_some() {
            return None;
        }
    }
    Some(values)
}

fn action_evidence(row: &Value) -> Result<ActionEvidence> {
    let command = row["commandArgs"]
        .as_array()
        .filter(|args| {
            args.first()
                .and_then(Value::as_str)
                .is_some_and(|arg| !arg.is_empty())
        })
        .filter(|args| args.iter().all(Value::is_string))
        .ok_or("missing or invalid spawn command")?;
    let environment = row["environmentVariables"]
        .as_array()
        .and_then(|env| named_values(env))
        .ok_or("missing or invalid spawn environment")?;
    let entries = row["inputs"].as_array().ok_or("missing spawn inputs")?;
    let mut inputs = BTreeMap::new();
    for input in entries {
        let path = input["path"]
            .as_str()
            .filter(|path| !path.is_empty())
            .ok_or("invalid spawn input path")?;
        let link = text_field(input, "symlinkTargetPath").ok_or("invalid spawn input symlink")?;
        let tool = input
            .get("isTool")
            .map_or(Some(false), Value::as_bool)
            .ok_or("invalid spawn tool marker")?;
        let verified = match input.get("digest") {
            None | Some(Value::Null) if !link.is_empty() => None,
            Some(value) => Some(digest(value).ok_or("invalid spawn input digest")?),
            None => return Err("missing spawn input digest".into()),
        };
        if inputs.insert(path, (verified, link, tool)).is_some() {
            return Err("duplicate spawn input path".into());
        }
    }
    let platform = match row.get("platform") {
        None | Some(Value::Null) => BTreeMap::new(),
        Some(value) if value.is_object() => match value.get("properties") {
            None => BTreeMap::new(),
            Some(properties) => properties
                .as_array()
                .and_then(|rows| named_values(rows))
                .ok_or("invalid spawn platform properties")?,
        },
        Some(_) => return Err("invalid spawn platform".into()),
    };
    let timeout = byte_count(row.get("timeoutMillis")).ok_or("invalid spawn timeout")?;
    // The pinned Bazel emits the REAPI Action digest on both the local
    // upload path and cache hits. Require evidence even for the seed.
    let (action_hash, action_size) = digest(&row["digest"])
        .filter(|&(_, size)| size != 0)
        .ok_or("missing or invalid spawn action digest")?;
    Ok(ActionEvidence {
        spawn: fingerprint(&serde_json::json!([
            command,
            environment,
            inputs,
            platform,
            timeout
        ]))?,
        action_digest: (action_hash.to_owned(), action_size),
    })
}

fn fingerprint(value: &Value) -> Result<[u8; 32]> {
    let mut hash = Sha256::new();
    serde_json::to_writer(&mut hash, value).map_err(|_| "could not fingerprint spawn identity")?;
    Ok(hash.finalize().into())
}

fn verify_output(row: &Value, path: &str, artifact: &Artifact) -> Result<()> {
    let mut matches = row["actualOutputs"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|entry| entry["path"].as_str() == Some(path));
    let entry = matches
        .next()
        .ok_or("selected output has no recorded digest")?;
    let digest = &entry["digest"];
    let bytes = byte_count(digest.get("sizeBytes"));
    if matches.next().is_some()
        || entry
            .get("symlinkTargetPath")
            .is_some_and(|link| link.as_str() != Some(""))
        || digest["hashFunctionName"] != "SHA-256"
        || digest["hash"] != artifact.sha256
        || bytes != Some(artifact.bytes)
    {
        return Err("selected output digest or length disagrees with the recorded file".into());
    }
    Ok(())
}

#[cfg(test)]
mod tests;
