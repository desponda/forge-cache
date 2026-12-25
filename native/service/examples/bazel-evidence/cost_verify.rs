//! Verify the fixed cost workload independently of Bazel's summary and stdout.
use crate::{
    cost_fixture::payload,
    evidence::{self, Report, Result},
};
use serde_json::Value;
use std::{collections::BTreeMap, fs, path::Path};

#[path = "../support/evidence_json.rs"]
mod evidence_json;

const PARTS: usize = 64;
const MNEMONIC: &str = "ForgeArtifact";

#[derive(Clone, Copy)]
enum Phase {
    Miss,
    Warm,
    Edit,
    Reopen,
}

impl Phase {
    fn parse(name: &str) -> Result<Self> {
        match name {
            "control" | "cold" => Ok(Self::Miss),
            "warm" => Ok(Self::Warm),
            "edit" => Ok(Self::Edit),
            "reopen" => Ok(Self::Reopen),
            _ => Err(format!("invalid Bazel cost phase {name:?}")),
        }
    }

    fn hit(self, index: usize) -> bool {
        match self {
            Self::Miss => false,
            Self::Warm | Self::Reopen => true,
            Self::Edit => !index.is_multiple_of(4),
        }
    }
}

pub(crate) fn verify(root: &Path, phase: &str) -> Result<Report> {
    let expected = Phase::parse(phase)?;
    let workspace = root.join("fixture");
    let base = root.join(phase);
    if !fs::symlink_metadata(&base)
        .map_err(|error| format!("{}: {error}", base.display()))?
        .is_dir()
    {
        return Err(format!(
            "{}: expected a real output base directory",
            base.display()
        ));
    }
    let base = evidence::canonicalize(&base)?;
    let bin = evidence::canonicalize(&workspace.join("bazel-bin"))?;
    let prefix = bin
        .strip_prefix(base.join("execroot/cost_fixture"))
        .ok()
        .and_then(Path::to_str)
        .filter(|prefix| {
            let mut components = prefix.split('/');
            components.next() == Some("bazel-out")
                && components.next().is_some_and(|config| !config.is_empty())
                && components.next() == Some("bin")
                && components.next().is_none()
        })
        .ok_or("bazel-bin points outside the current cost output tree")?;

    let names: [String; PARTS] = std::array::from_fn(|index| format!("part{index:02}.blob"));
    let by_name: BTreeMap<_, _> = names
        .iter()
        .enumerate()
        .map(|(index, name)| (name.as_str(), index))
        .collect();
    let log = root.join(format!("{phase}.json"));
    let bytes = evidence::read_file(&log, evidence::LOG_LIMIT)?;
    let text =
        std::str::from_utf8(&bytes).map_err(|error| format!("{}: {error}", log.display()))?;
    let hits = verify_log(text, prefix, &by_name, expected)
        .map_err(|error| format!("{}: {error}", log.display()))?;
    let edited = matches!(expected, Phase::Edit | Phase::Reopen);
    let mut artifacts = BTreeMap::new();
    for (index, name) in names.into_iter().enumerate() {
        let expected = payload(index, edited);
        let source = workspace.join(format!("part{index:02}.in"));
        if evidence::read_file(&source, expected.len())? != expected {
            return Err(format!(
                "{}: input bytes differ from the cost fixture",
                source.display()
            ));
        }
        let artifact = evidence::verify_file(&bin.join(&name), &expected)?;
        artifacts.insert(name, artifact);
    }
    Ok(Report {
        hits,
        misses: PARTS - hits,
        artifacts,
    })
}

fn verify_log(
    text: &str,
    prefix: &str,
    names: &BTreeMap<&str, usize>,
    phase: Phase,
) -> Result<usize> {
    // Bazel can write either adjacent JSON values or pretty-printed records.
    // Use the streaming decoder for framing, then reject duplicate JSON keys
    // in the exact record before using any evidence from it.
    let mut records = serde_json::Deserializer::from_str(text).into_iter::<Value>();
    let mut seen = [false; PARTS];
    let mut hits = 0;
    for index in 0..=evidence::RECORD_LIMIT {
        let start = records.byte_offset();
        let Some(value) = records.next() else { break };
        if index == evidence::RECORD_LIMIT {
            return Err(format!(
                "execution log exceeds {} records",
                evidence::RECORD_LIMIT
            ));
        }
        value.map_err(|error| format!("record {}: {error}", index + 1))?;
        let row = evidence_json::parse(&text[start..records.byte_offset()])
            .map_err(|error| format!("record {}: {error}", index + 1))?;
        if !row.is_object() {
            return Err(format!("record {} is not a JSON object", index + 1));
        }
        let outputs = row["listedOutputs"].as_array().map(Vec::as_slice);
        if row["mnemonic"].as_str() != Some(MNEMONIC) {
            if outputs
                .into_iter()
                .flatten()
                .filter_map(Value::as_str)
                .any(|path| {
                    path.rsplit('/')
                        .next()
                        .is_some_and(|name| names.contains_key(name))
                })
            {
                return Err(format!(
                    "record {} lists a cost output with the wrong mnemonic",
                    index + 1
                ));
            }
            continue;
        }
        let Some([output]) = outputs else {
            return Err(format!(
                "record {} ({MNEMONIC}) must list one output",
                index + 1
            ));
        };
        let path = output.as_str().unwrap_or_default();
        let (directory, name) = path.rsplit_once('/').unwrap_or_default();
        let part = names
            .get(name)
            .copied()
            .filter(|_| directory == prefix)
            .ok_or_else(|| format!("unexpected {MNEMONIC} output {path:?}"))?;
        if std::mem::replace(&mut seen[part], true) {
            return Err(format!("duplicate action record for {name}"));
        }
        let runner = row["runner"].as_str().unwrap_or_default();
        let hit = match runner {
            "remote cache hit" => true,
            "linux-sandbox" | "processwrapper-sandbox" | "local" => false,
            _ => return Err(format!("{name}: unsupported runner {runner:?}")),
        };
        if row["cacheHit"].as_bool() != Some(hit) {
            return Err(format!("{name}: cacheHit disagrees with runner {runner:?}"));
        }
        if hit != phase.hit(part) {
            let expected = if hit {
                "local execution"
            } else {
                "remote cache hit"
            };
            return Err(format!(
                "{name}: expected {expected}, got runner {runner:?}"
            ));
        }
        hits += usize::from(hit);
    }
    for (&name, &index) in names {
        if !seen[index] {
            return Err(format!("missing action record for {name}"));
        }
    }
    Ok(hits)
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use serde_json::json;
    use std::os::unix::fs::{DirBuilderExt, symlink};
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};

    const PREFIX: &str = "bazel-out/k8-fastbuild/bin";

    fn rows(hits: impl Fn(usize) -> bool) -> Vec<Value> {
        (0..64)
            .rev()
            .map(|index| {
                let hit = hits(index);
                json!({
                    "mnemonic": "ForgeArtifact",
                    "listedOutputs": [format!("{PREFIX}/part{index:02}.blob")],
                    "cacheHit": hit,
                    "runner": if hit { "remote cache hit" } else { "local" },
                })
            })
            .collect()
    }

    fn serialized(rows: &[Value]) -> String {
        rows.iter()
            .map(|row| serde_json::to_string_pretty(row).unwrap())
            .collect::<Vec<_>>()
            .join("\n")
    }

    fn verify_rows(rows: &str, phase: Phase) -> Result<usize> {
        let keys: Vec<_> = (0..64)
            .map(|index| format!("part{index:02}.blob"))
            .collect();
        let expected = keys
            .iter()
            .enumerate()
            .map(|(index, key)| (key.as_str(), index))
            .collect();
        verify_log(rows, PREFIX, &expected, phase)
    }

    #[test]
    fn exact_phase_hit_matrix_and_edit_positions() {
        let cold = serialized(&rows(|_| false));
        let warm = serialized(&rows(|_| true));
        let edit = serialized(&rows(|index| {
            ![0, 4, 8, 12, 16, 20, 24, 28, 32, 36, 40, 44, 48, 52, 56, 60].contains(&index)
        }));
        for (name, raw, hits) in [
            ("control", &cold, 0),
            ("cold", &cold, 0),
            ("warm", &warm, 64),
            ("edit", &edit, 48),
            ("reopen", &warm, 64),
        ] {
            assert_eq!(verify_rows(raw, Phase::parse(name).unwrap()).unwrap(), hits);
        }
        let same_count_wrong_keys = serialized(&rows(|index| index % 4 != 1));
        assert!(verify_rows(&same_count_wrong_keys, Phase::Edit).is_err());
        for phase in ["", "../warm", "fixture", "WARM", "restart"] {
            assert!(Phase::parse(phase).is_err());
        }
    }

    #[test]
    fn rejects_bad_evidence_including_records_after_the_expected_outputs() {
        let good = rows(|_| true);
        let raw = serialized(&good);
        for (changed, reason) in [
            (serialized(&good[..63]), "missing action record"),
            (format!("{raw}\n{}", good[0]), "duplicate action record"),
            (format!("{raw}\n{{"), "record 65:"),
            (format!("{raw}\nnull"), "not a JSON object"),
            (
                raw.replacen("part63.blob", "part64.blob", 1),
                "unexpected ForgeArtifact output",
            ),
            (
                raw.replacen("k8-fastbuild", "stale-opt", 1),
                "unexpected ForgeArtifact output",
            ),
            (raw.replacen("ForgeArtifact", "Other", 1), "wrong mnemonic"),
            (
                raw.replacen("\"cacheHit\": true", "\"cacheHit\": false", 1),
                "disagrees with runner",
            ),
            (
                raw.replacen(
                    "\"cacheHit\": true",
                    "\"cacheHit\": false, \"cacheHit\": true",
                    1,
                ),
                "duplicate JSON field",
            ),
        ] {
            let error = verify_rows(&changed, Phase::Warm).unwrap_err();
            assert!(error.contains(reason), "{error:?} lacks {reason:?}");
        }
    }

    struct Scratch(PathBuf);

    impl Scratch {
        fn new() -> Self {
            static NEXT: AtomicU64 = AtomicU64::new(0);
            loop {
                let id = NEXT.fetch_add(1, Ordering::Relaxed);
                let root =
                    std::env::temp_dir().join(format!("bazel-cost-{}-{id}", std::process::id()));
                match fs::DirBuilder::new().mode(0o700).create(&root) {
                    Ok(()) => return Self(root),
                    Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
                    Err(error) => panic!("{}: {error}", root.display()),
                }
            }
        }
    }

    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn catches_stale_output_bytes_and_a_previous_phases_tree() {
        let scratch = Scratch::new();
        let root = &scratch.0;
        let workspace = root.join("fixture");
        let edit = root.join("edit/execroot/cost_fixture").join(PREFIX);
        let cold = root.join("cold/execroot/cost_fixture").join(PREFIX);
        fs::create_dir(&workspace).unwrap();
        fs::create_dir_all(&edit).unwrap();
        fs::create_dir_all(&cold).unwrap();
        let bin = workspace.join("bazel-bin");
        symlink(&edit, &bin).unwrap();
        fs::write(
            root.join("edit.json"),
            serialized(&rows(|index| !index.is_multiple_of(4))),
        )
        .unwrap();
        for index in 0..64 {
            let bytes = payload(index, true);
            fs::write(workspace.join(format!("part{index:02}.in")), &bytes).unwrap();
            fs::write(edit.join(format!("part{index:02}.blob")), &bytes).unwrap();
        }
        let report = verify(root, "edit").unwrap();
        assert_eq!(
            (report.hits, report.misses, report.artifacts.len()),
            (48, 16, 64)
        );
        let changed = edit.join("part00.blob");
        fs::write(&changed, payload(0, false)).unwrap();
        let Err(error) = verify(root, "edit") else {
            panic!("accepted stale edited payload")
        };
        assert!(error.contains("part00.blob"), "{error}");

        fs::remove_file(&changed).unwrap();
        symlink(workspace.join("part00.in"), changed).unwrap();
        let Err(error) = verify(root, "edit") else {
            panic!("accepted a symlinked output")
        };
        assert!(error.contains("expected a regular file"), "{error}");

        fs::remove_file(&bin).unwrap();
        symlink(cold, bin).unwrap();
        let Err(error) = verify(root, "edit") else {
            panic!("accepted prior output tree")
        };
        assert!(
            error.contains("outside the current cost output tree"),
            "{error}"
        );
    }
}
