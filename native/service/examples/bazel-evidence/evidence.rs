use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File};
use std::io::{ErrorKind, Read};
use std::path::Path;

pub(crate) type Result<T> = std::result::Result<T, String>;

const APPS: [&str; 3] = ["admin", "shop", "isolated"];
const SOURCES: [&str; 4] = ["admin", "shop", "isolated", "shared"];
pub(super) const LOG_LIMIT: usize = 4 * 1024 * 1024;
pub(super) const RECORD_LIMIT: usize = 1024;
const SOURCE_LIMIT: usize = 64 * 1024;

pub(crate) struct Artifact {
    pub(crate) bytes: usize,
    pub(crate) sha256: String,
}

pub(crate) struct Report {
    pub(crate) hits: usize,
    pub(crate) misses: usize,
    pub(crate) artifacts: BTreeMap<String, Artifact>,
}

pub(crate) fn create_fixture(root: &Path) -> Result<()> {
    let workspace = root.join("fixture");
    fs::create_dir(&workspace).map_err(|e| file_error(&workspace, e))?;
    for (name, content) in [
        (
            "BUILD.bazel",
            include_str!("../../../../test/bazel/BUILD.bazel"),
        ),
        (
            "bundle.bzl",
            include_str!("../../../../test/bazel/bundle.bzl"),
        ),
        ("WORKSPACE", "workspace(name = \"bundle_fixture\")\n"),
    ] {
        write_file(&workspace, name, content)?;
    }
    for name in SOURCES {
        write_file(
            &workspace,
            &format!("{name}.js"),
            &format!("// {name} version one\n"),
        )?;
    }
    Ok(())
}

pub(crate) fn verify(root: &Path, phase: &str, index: bool, misses: &[String]) -> Result<Report> {
    validate_phase(phase)?;
    let mut expected = BTreeMap::new();
    for app in APPS {
        expected.insert(format!("{app}.bundle"), "BundleJS");
        if index {
            expected.insert(format!("{app}.sources"), "SourceIndex");
        }
    }
    let mut cold = BTreeSet::new();
    for name in misses {
        if !expected.contains_key(name) || !cold.insert(name.as_str()) {
            return Err(format!("unknown or duplicate expected miss {name:?}"));
        }
    }

    let workspace = root.join("fixture");
    let output_base = root.join(phase);
    let metadata = fs::symlink_metadata(&output_base).map_err(|e| file_error(&output_base, e))?;
    if !metadata.is_dir() {
        return Err(file_error(
            &output_base,
            "expected a real output base directory",
        ));
    }
    let base = canonicalize(&output_base)?;
    let bin = canonicalize(&workspace.join("bazel-bin"))?;
    let execroot = base.join("execroot/bundle_fixture");
    let log_prefix = bin
        .strip_prefix(&execroot)
        .ok()
        .and_then(Path::to_str)
        .filter(|prefix| prefix.starts_with("bazel-out/") && prefix.ends_with("/bin"))
        .ok_or_else(|| {
            format!(
                "bazel-bin points outside the current output tree: {}",
                bin.display()
            )
        })?;

    let log = root.join(format!("{phase}.json"));
    let bytes = read_file(&log, LOG_LIMIT)?;
    verify_log(&bytes, log_prefix, &expected, &cold).map_err(|e| file_error(&log, e))?;

    let shared = read_file(&workspace.join("shared.js"), SOURCE_LIMIT)?;
    let mut artifacts = BTreeMap::new();
    for app in APPS {
        let leaf = read_file(&workspace.join(format!("{app}.js")), SOURCE_LIMIT)?;
        let mut bundle = Vec::new();
        if app != "isolated" {
            bundle.extend_from_slice(&shared);
        }
        bundle.extend_from_slice(&leaf);
        let name = format!("{app}.bundle");
        artifacts.insert(name.clone(), verify_file(&bin.join(name), &bundle)?);
        let name = format!("{app}.sources");
        let path = bin.join(&name);
        if index {
            let size = format!("{}\n", bundle.len());
            artifacts.insert(name, verify_file(&path, size.as_bytes())?);
        } else {
            match fs::symlink_metadata(&path) {
                Err(e) if e.kind() == ErrorKind::NotFound => {}
                Err(e) => return Err(file_error(&path, e)),
                Ok(_) => return Err(file_error(&path, "unexpected unrequested output")),
            }
        }
    }
    Ok(Report {
        hits: expected.len() - cold.len(),
        misses: cold.len(),
        artifacts,
    })
}

fn validate_phase(phase: &str) -> Result<()> {
    if phase.is_empty()
        || phase == "fixture"
        || phase == "user"
        || !phase
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
    {
        return Err(format!("invalid phase name {phase:?}"));
    }
    Ok(())
}

fn verify_log(
    bytes: &[u8],
    prefix: &str,
    expected: &BTreeMap<String, &str>,
    misses: &BTreeSet<&str>,
) -> Result<()> {
    let mut seen = BTreeSet::new();
    let records = serde_json::Deserializer::from_slice(bytes).into_iter::<Value>();
    for (i, record) in records.enumerate() {
        if i == RECORD_LIMIT {
            return Err(format!("execution log exceeds {RECORD_LIMIT} records"));
        }
        let row = record.map_err(|e| format!("record {}: {e}", i + 1))?;
        if !row.is_object() {
            return Err(format!("record {} is not a JSON object", i + 1));
        }
        let Some(mnemonic @ ("BundleJS" | "SourceIndex")) = row["mnemonic"].as_str() else {
            continue;
        };
        let Some([output]) = row["listedOutputs"].as_array().map(Vec::as_slice) else {
            return Err(format!(
                "record {} ({mnemonic}) must list one output",
                i + 1
            ));
        };
        let path = output.as_str().unwrap_or_default();
        let (directory, name) = path.rsplit_once('/').unwrap_or_default();
        if directory != prefix || expected.get(name) != Some(&mnemonic) {
            return Err(format!("unexpected {mnemonic} output {path:?}"));
        }
        if !seen.insert(name.to_owned()) {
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
        if hit == misses.contains(name) {
            let expected = if hit {
                "local execution"
            } else {
                "remote cache hit"
            };
            return Err(format!(
                "{name}: expected {expected}, got runner {runner:?}"
            ));
        }
    }
    for name in expected.keys() {
        if !seen.contains(name) {
            return Err(format!("missing action record for {name}"));
        }
    }
    Ok(())
}

pub(super) fn verify_file(path: &Path, expected: &[u8]) -> Result<Artifact> {
    // Bazel's bin-directory symlink is expected. Individual fixture outputs are regular files.
    let actual = read_file(path, expected.len())?;
    if actual != expected {
        return Err(file_error(
            path,
            "output bytes differ from the current fixture",
        ));
    }
    Ok(Artifact {
        bytes: actual.len(),
        sha256: format!("{:x}", Sha256::digest(&actual)),
    })
}

pub(super) fn read_file(path: &Path, limit: usize) -> Result<Vec<u8>> {
    let metadata = fs::symlink_metadata(path).map_err(|e| file_error(path, e))?;
    if !metadata.is_file() {
        return Err(file_error(path, "expected a regular file"));
    }
    if metadata.len() > limit as u64 {
        return Err(file_error(path, format!("file exceeds {limit} bytes")));
    }
    let mut bytes = Vec::new();
    File::open(path)
        .and_then(|file| file.take(limit as u64 + 1).read_to_end(&mut bytes))
        .map_err(|e| file_error(path, e))?;
    if bytes.len() > limit {
        return Err(file_error(path, format!("file exceeds {limit} bytes")));
    }
    Ok(bytes)
}

pub(super) fn canonicalize(path: &Path) -> Result<std::path::PathBuf> {
    path.canonicalize().map_err(|e| file_error(path, e))
}

fn write_file(directory: &Path, name: &str, content: &str) -> Result<()> {
    let path = directory.join(name);
    fs::write(&path, content).map_err(|e| file_error(&path, e))
}

fn file_error(path: &Path, error: impl std::fmt::Display) -> String {
    format!("{}: {error}", path.display())
}

#[cfg(all(test, unix))]
#[path = "tests.rs"]
mod tests;
