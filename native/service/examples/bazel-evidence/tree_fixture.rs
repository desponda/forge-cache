//! Offline Bazel workspace for a TreeArtifact and one downstream consumer.
use crate::evidence::{self, Report};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    error::Error,
    fs::{self, File, OpenOptions},
    io::{self, Read, Write},
    os::unix::fs::PermissionsExt,
    path::Path,
};

#[path = "../support/evidence_json.rs"]
mod evidence_json;

const WORKSPACE: &str = "workspace(name = \"tree_fixture\")\n";
const BUILD: &str = r#"load(":tree.bzl", "make_tree", "consume_tree")

make_tree(name = "artifact", data = "data.in", script = "run.in")
consume_tree(name = "consume", tree = ":artifact", out = "summary.bin")
"#;
const RULES: &str = r#"def _make_tree(ctx):
    tree = ctx.actions.declare_directory(ctx.label.name + ".tree")
    ctx.actions.run_shell(
        inputs = [ctx.file.data, ctx.file.script],
        outputs = [tree],
        arguments = [tree.path, ctx.file.data.path, ctx.file.script.path],
        command = """
set -eu
/bin/mkdir -p "$1/nested"
/bin/cp -- "$2" "$1/nested/data.bin"
/bin/cp -- "$3" "$1/run.sh"
: > "$1/nested/empty.bin"
/bin/chmod 0644 "$1/nested/data.bin" "$1/nested/empty.bin"
/bin/chmod 0755 "$1/run.sh"
""",
        mnemonic = "ForgeTree",
    )
    return [DefaultInfo(files = depset([tree]))]

make_tree = rule(
    implementation = _make_tree,
    attrs = {
        "data": attr.label(allow_single_file = True, mandatory = True),
        "script": attr.label(allow_single_file = True, mandatory = True),
    },
)

def _consume_tree(ctx):
    tree = ctx.file.tree
    output = ctx.outputs.out
    ctx.actions.run_shell(
        inputs = [tree],
        outputs = [output],
        arguments = [tree.path, output.path],
        command = """
set -eu
test -f "$1/nested/empty.bin"
test ! -s "$1/nested/empty.bin"
{ "$1/run.sh"; /bin/cat -- "$1/nested/data.bin"; } > "$2"
""",
        mnemonic = "ForgeTreeConsume",
    )
    return [DefaultInfo(files = depset([output]))]

consume_tree = rule(
    implementation = _consume_tree,
    attrs = {
        "tree": attr.label(allow_single_file = True, mandatory = True),
        "out": attr.output(mandatory = True),
    },
)
"#;

const ORIGINAL: &[u8] = b"forge\0seed\n";
const EDITED: &[u8] = b"forge\0edit\n";
const SCRIPT: &[u8] = b"#!/bin/sh\nprintf 'tree-v1\\n'\n";

/// Create a fresh workspace at `root/fixture`. Build `//:all` to request both
/// actions with the tree itself as a top-level output.
pub(super) fn fixture(root: &Path) -> Result<(), Box<dyn Error>> {
    let workspace = root.join("fixture");
    fs::create_dir(&workspace)?;
    for (name, bytes) in [
        ("WORKSPACE", WORKSPACE.as_bytes()),
        ("BUILD.bazel", BUILD.as_bytes()),
        ("tree.bzl", RULES.as_bytes()),
        ("data.in", ORIGINAL),
        ("run.in", SCRIPT),
    ] {
        File::create_new(workspace.join(name))?.write_all(bytes)?;
    }
    Ok(())
}

/// Change the single binary input in a quiescent fixture.
pub(super) fn edit(root: &Path) -> Result<(), Box<dyn Error>> {
    let workspace = root.join("fixture");
    let path = workspace.join("data.in");
    if !fs::symlink_metadata(&workspace)?.is_dir() || !fs::symlink_metadata(&path)?.is_file() {
        return Err(io::Error::other("expected a regular tree fixture input").into());
    }
    let mut original = Vec::new();
    File::open(&path)?
        .take(ORIGINAL.len() as u64 + 1)
        .read_to_end(&mut original)?;
    if original != ORIGINAL {
        return Err(io::Error::other("tree fixture input differs from its original bytes").into());
    }
    OpenOptions::new()
        .write(true)
        .open(path)?
        .write_all(EDITED)?;
    Ok(())
}

#[derive(Debug, PartialEq, Eq)]
pub(super) struct ExpectedFile {
    pub(super) path: &'static str,
    pub(super) bytes: &'static [u8],
    pub(super) must_be_executable: bool,
}

/// Exact regular files relative to `bazel-bin`. Require the script to be
/// executable and leave the modes of the other files to Bazel normalization.
pub(super) fn expected_files(edited: bool) -> [ExpectedFile; 4] {
    // Keep the oracle independent of the Starlark actions and their inputs.
    let (data, summary): (&[u8], &[u8]) = if edited {
        (b"forge\0edit\n", b"tree-v1\nforge\0edit\n")
    } else {
        (b"forge\0seed\n", b"tree-v1\nforge\0seed\n")
    };
    [
        ExpectedFile {
            path: "artifact.tree/nested/data.bin",
            bytes: data,
            must_be_executable: false,
        },
        ExpectedFile {
            path: "artifact.tree/nested/empty.bin",
            bytes: b"",
            must_be_executable: false,
        },
        ExpectedFile {
            path: "artifact.tree/run.sh",
            bytes: b"#!/bin/sh\nprintf 'tree-v1\\n'\n",
            must_be_executable: true,
        },
        ExpectedFile {
            path: "summary.bin",
            bytes: summary,
            must_be_executable: false,
        },
    ]
}

const ACTIONS: [(&str, &str); 2] = [
    ("ForgeTree", "artifact.tree"),
    ("ForgeTreeConsume", "summary.bin"),
];

/// Build with Bazel 7.6.1 using a fresh `--output_base=root/<phase>`,
/// `--execution_log_json_file=root/<phase>.json`, and `--remote_download_outputs=all`.
/// Verify before the next build updates `bazel-bin`. The log must list the
/// declared tree root. Its descendants are checked on disk.
pub(super) fn verify(root: &Path, phase: &str) -> evidence::Result<Report> {
    let (edited, hit) = phase_policy(phase)?;
    let workspace = root.join("fixture");
    let base = root.join(phase);
    require_directory(&base)?;
    let base = evidence::canonicalize(&base)?;
    let bin = evidence::canonicalize(&workspace.join("bazel-bin"))?;
    let prefix = bin
        .strip_prefix(base.join("execroot/tree_fixture"))
        .ok()
        .and_then(Path::to_str)
        .filter(|path| {
            let mut components = path.split('/');
            components.next() == Some("bazel-out")
                && components.next().is_some_and(|config| !config.is_empty())
                && components.next() == Some("bin")
                && components.next().is_none()
        })
        .ok_or_else(|| {
            format!(
                "{}: bazel-bin points outside the current tree output base",
                bin.display()
            )
        })?;

    let [data, empty, script, summary] = expected_files(edited);
    let log = root.join(format!("{phase}.json"));
    let bytes = evidence::read_file(&log, evidence::LOG_LIMIT)?;
    let text = std::str::from_utf8(&bytes).map_err(|err| format!("{}: {err}", log.display()))?;
    verify_log(text, prefix, [hit; 2], &data, &script, &summary)
        .map_err(|err| format!("{}: {err}", log.display()))?;

    evidence::verify_file(&workspace.join("data.in"), data.bytes)?;
    evidence::verify_file(&workspace.join("run.in"), script.bytes)?;
    check_children(&bin.join("artifact.tree"), &["nested", "run.sh"])?;
    check_children(
        &bin.join("artifact.tree/nested"),
        &["data.bin", "empty.bin"],
    )?;
    let mut artifacts = BTreeMap::new();
    for file in [data, empty, script, summary] {
        let path = bin.join(file.path);
        let verified = evidence::verify_file(&path, file.bytes)?;
        if file.must_be_executable
            && path
                .metadata()
                .map_err(|err| format!("{}: {err}", path.display()))?
                .permissions()
                .mode()
                & 0o100
                == 0
        {
            return Err(format!("{}: expected executable output", path.display()));
        }
        artifacts.insert(file.path.to_owned(), verified);
    }
    let hits = if hit { ACTIONS.len() } else { 0 };
    Ok(Report {
        hits,
        misses: ACTIONS.len() - hits,
        artifacts,
    })
}

fn phase_policy(phase: &str) -> evidence::Result<(bool, bool)> {
    match phase {
        "control" | "cold" => Ok((false, false)),
        "warm" => Ok((false, true)),
        "edit" => Ok((true, false)),
        "reopen" => Ok((true, true)),
        _ => Err(format!(
            "invalid tree phase {phase:?}; expected control, cold, warm, edit or reopen"
        )),
    }
}

fn require_directory(path: &Path) -> evidence::Result<()> {
    let metadata = path
        .symlink_metadata()
        .map_err(|err| format!("{}: {err}", path.display()))?;
    if !metadata.is_dir() {
        return Err(format!("{}: expected a real directory", path.display()));
    }
    Ok(())
}

fn check_children(parent: &Path, expected: &[&str]) -> evidence::Result<()> {
    require_directory(parent)?;
    let mut count = 0;
    let entries = fs::read_dir(parent).map_err(|err| format!("{}: {err}", parent.display()))?;
    for entry in entries {
        let entry = entry.map_err(|err| format!("{}: {err}", parent.display()))?;
        if !expected.iter().any(|name| entry.file_name() == *name) {
            return Err(format!("{}: unexpected tree entry", entry.path().display()));
        }
        count += 1;
    }
    if count != expected.len() {
        return Err(format!(
            "{}: expected tree entries {expected:?}",
            parent.display()
        ));
    }
    Ok(())
}

fn verify_log(
    text: &str,
    prefix: &str,
    hits: [bool; 2],
    data: &ExpectedFile,
    script: &ExpectedFile,
    summary: &ExpectedFile,
) -> evidence::Result<()> {
    let mut records = serde_json::Deserializer::from_str(text).into_iter::<Value>();
    let mut seen = [false; 2];
    for index in 0..=evidence::RECORD_LIMIT {
        let start = records.byte_offset();
        let Some(record) = records.next() else { break };
        if index == evidence::RECORD_LIMIT {
            return Err(format!(
                "execution log exceeds {} records",
                evidence::RECORD_LIMIT
            ));
        }
        let error = |err: &dyn std::fmt::Display| format!("record {}: {err}", index + 1);
        record.map_err(|err| error(&err))?;
        let row =
            evidence_json::parse(&text[start..records.byte_offset()]).map_err(|err| error(&err))?;
        if !row.is_object() {
            return Err(error(&"expected a JSON object"));
        }
        let outputs = match row.get("listedOutputs") {
            None => &[][..],
            Some(Value::Array(values)) if values.iter().all(Value::is_string) => values.as_slice(),
            _ => return Err(error(&"invalid listedOutputs")),
        };
        let Some(action) = ACTIONS
            .iter()
            .position(|&(mnemonic, _)| row["mnemonic"] == mnemonic)
        else {
            if outputs.iter().filter_map(Value::as_str).any(|path| {
                ACTIONS
                    .iter()
                    .any(|&(_, name)| path.rsplit('/').next() == Some(name))
            }) {
                return Err(error(&"tree fixture output has the wrong mnemonic"));
            }
            continue;
        };
        let (mnemonic, name) = ACTIONS[action];
        let output = format!("{prefix}/{name}");
        if !matches!(outputs, [only] if only.as_str() == Some(output.as_str())) {
            return Err(error(&format!("{mnemonic} must list exactly {output}")));
        }
        if std::mem::replace(&mut seen[action], true) {
            return Err(error(&format!("duplicate {mnemonic} record")));
        }
        if row["status"] != "" || row["exitCode"].as_i64() != Some(0) {
            return Err(error(&format!(
                "{mnemonic} did not report successful completion"
            )));
        }
        let runner = row["runner"].as_str().unwrap_or_default();
        let hit = match runner {
            "remote cache hit" => true,
            "linux-sandbox" | "processwrapper-sandbox" | "local" => false,
            _ => {
                return Err(error(&format!(
                    "{mnemonic} has unsupported runner {runner:?}"
                )));
            }
        };
        if row["cacheHit"].as_bool() != Some(hit) || hit != hits[action] {
            return Err(error(&format!(
                "{mnemonic} expected cache hit {}, got runner {runner:?} and cacheHit {}",
                hits[action], row["cacheHit"]
            )));
        }
        // Bind the log to the current edit using regular-file digests. Check
        // directory membership from disk, where Bazel materializes the tree.
        if action == 0 {
            verify_digest(&row, "inputs", "data.in", data.bytes).map_err(|err| error(&err))?;
            verify_digest(&row, "inputs", "run.in", script.bytes).map_err(|err| error(&err))?;
        } else {
            if !matches!(
                row["actualOutputs"].as_array().map(Vec::as_slice),
                Some([_])
            ) {
                return Err(error(&"ForgeTreeConsume must report one actual output"));
            }
            verify_digest(&row, "actualOutputs", &output, summary.bytes)
                .map_err(|err| error(&err))?;
        }
    }
    for ((mnemonic, _), present) in ACTIONS.into_iter().zip(seen) {
        if !present {
            return Err(format!("missing {mnemonic} action record"));
        }
    }
    Ok(())
}

fn verify_digest(row: &Value, field: &str, path: &str, bytes: &[u8]) -> evidence::Result<()> {
    let records = row[field]
        .as_array()
        .ok_or_else(|| format!("missing {field} for {path}"))?;
    let mut matches = records.iter().filter(|entry| entry["path"] == path);
    let entry = matches
        .next()
        .ok_or_else(|| format!("missing {path} in {field}"))?;
    let digest = &entry["digest"];
    if matches.next().is_some()
        || entry["symlinkTargetPath"] != ""
        || digest["hashFunctionName"] != "SHA-256"
        || digest["sizeBytes"] != bytes.len().to_string()
        || digest["hash"] != format!("{:x}", Sha256::digest(bytes))
    {
        return Err(format!("{path}: mismatched regular-file digest in {field}"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runner::Scratch;
    use serde_json::json;
    use std::os::unix::fs::symlink;

    const PREFIX: &str = "bazel-out/k8-fastbuild/bin";

    fn log(edited: bool, hits: [bool; 2]) -> [Value; 2] {
        let [data, _, script, summary] = expected_files(edited);
        let entry = |path: &str, bytes: &[u8]| {
            json!({
                "path": path, "symlinkTargetPath": "",
                "digest": {"hash": format!("{:x}", Sha256::digest(bytes)),
                    "hashFunctionName": "SHA-256", "sizeBytes": bytes.len().to_string()},
            })
        };
        let mut rows: [Value; 2] = std::array::from_fn(|i| {
            let (mnemonic, name) = ACTIONS[i];
            let hit = hits[i];
            json!({
                "mnemonic": mnemonic, "listedOutputs": [format!("{PREFIX}/{name}")],
                "runner": if hit { "remote cache hit" } else { "local" },
                "cacheHit": hit, "status": "", "exitCode": 0,
            })
        });
        rows[0]["inputs"] = json!([entry("data.in", data.bytes), entry("run.in", script.bytes)]);
        rows[1]["actualOutputs"] = json!([entry(&format!("{PREFIX}/summary.bin"), summary.bytes)]);
        rows
    }

    #[test]
    fn cli_phases_pin_revision_and_cache_expectations() {
        for (phase, expected) in [
            ("control", (false, false)),
            ("cold", (false, false)),
            ("warm", (false, true)),
            ("edit", (true, false)),
            ("reopen", (true, true)),
        ] {
            assert_eq!(phase_policy(phase), Ok(expected));
        }
        for phase in ["", "../warm", "fixture", "WARM", "restart"] {
            assert!(phase_policy(phase).is_err(), "accepted phase {phase:?}");
        }
    }

    #[test]
    fn logs_require_both_actions_and_current_input_and_output_digests() {
        let [data, _, script, summary] = expected_files(true);
        let hits = [true, false];
        let good = log(true, hits);
        let check = |rows: &[Value]| {
            let text = rows
                .iter()
                .map(Value::to_string)
                .collect::<Vec<_>>()
                .join("\n");
            verify_log(&text, PREFIX, hits, &data, &script, &summary)
        };
        check(&good).unwrap();
        assert!(
            check(&good[..1])
                .unwrap_err()
                .contains("missing ForgeTreeConsume")
        );
        let mut duplicate = good.to_vec();
        duplicate.push(good[0].clone());
        assert!(
            check(&duplicate)
                .unwrap_err()
                .contains("duplicate ForgeTree")
        );
        assert!(check(&log(false, hits)).unwrap_err().contains("data.in"));
        assert!(
            check(&log(true, [true; 2]))
                .unwrap_err()
                .contains("expected cache hit false")
        );
        let mut changed = good;
        changed[1]["actualOutputs"][0]["digest"]["hash"] = json!("0".repeat(64));
        assert!(check(&changed).unwrap_err().contains("summary.bin"));
    }

    #[test]
    fn verifies_downloads_and_rejects_stale_trees_and_bad_modes() {
        let scratch = Scratch::new(&std::env::temp_dir()).unwrap();
        let root = scratch.path();
        fixture(root).unwrap();
        let bin = root.join("warm/execroot/tree_fixture").join(PREFIX);
        fs::create_dir_all(bin.join("artifact.tree/nested")).unwrap();
        let link = root.join("fixture/bazel-bin");
        symlink(&bin, &link).unwrap();
        for file in expected_files(false) {
            let output = bin.join(file.path);
            fs::write(&output, file.bytes).unwrap();
            let mode = if file.must_be_executable {
                0o755
            } else {
                0o644
            };
            fs::set_permissions(&output, fs::Permissions::from_mode(mode)).unwrap();
        }
        let hits = [true; 2];
        let [producer, consumer] = log(false, hits);
        fs::write(root.join("warm.json"), format!("{producer}\n{consumer}")).unwrap();
        let report = verify(root, "warm").unwrap();
        assert_eq!(
            (report.hits, report.misses, report.artifacts.len()),
            (2, 0, 4)
        );
        let verify_error = || verify(root, "warm").err().expect("accepted bad tree");
        let empty = bin.join("artifact.tree/nested/empty.bin");
        fs::write(&empty, b"x").unwrap();
        assert!(verify_error().contains("empty.bin"));
        fs::write(empty, b"").unwrap();
        let extra = bin.join("artifact.tree/nested/extra.bin");
        fs::write(&extra, b"").unwrap();
        assert!(verify_error().contains("unexpected tree entry"));
        fs::remove_file(extra).unwrap();
        fs::set_permissions(
            bin.join("artifact.tree/run.sh"),
            fs::Permissions::from_mode(0o644),
        )
        .unwrap();
        assert!(verify_error().contains("expected executable output"));
        let stale = root.join("cold/execroot/tree_fixture").join(PREFIX);
        fs::create_dir_all(&stale).unwrap();
        fs::remove_file(&link).unwrap();
        symlink(stale, link).unwrap();
        assert!(verify_error().contains("outside the current tree output base"));
    }

    #[test]
    fn fixture_edit_changes_only_one_source_and_two_expected_outputs() {
        let scratch = Scratch::new(&std::env::temp_dir()).unwrap();
        let root = scratch.path();
        fixture(root).unwrap();
        assert!(fixture(root).is_err());
        let workspace = root.join("fixture");
        let before = expected_files(false);
        let after = expected_files(true);
        for file in ["WORKSPACE", "BUILD.bazel", "tree.bzl", "data.in", "run.in"] {
            assert!(workspace.join(file).is_file());
        }
        let data = workspace.join("data.in");
        let script = workspace.join("run.in");
        assert_eq!(fs::read(&data).unwrap(), before[0].bytes);
        edit(root).unwrap();
        assert!(edit(root).is_err());
        assert_eq!(fs::read(&data).unwrap(), after[0].bytes);
        assert_eq!(fs::read(&script).unwrap(), after[2].bytes);
        assert_ne!(before[0], after[0]);
        assert_eq!(before[1..3], after[1..3]);
        assert_ne!(before[3], after[3]);
    }
}
