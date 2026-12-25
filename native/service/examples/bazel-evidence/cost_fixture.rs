//! Independent, fixed-size Bazel actions for the storage cost replay.
use crate::evidence::Result;
use sha2::{Digest, Sha256};
use std::{
    fmt::Write as _,
    fs::{self, File, OpenOptions},
    io::{Read, Seek, SeekFrom, Write},
    ops::Range,
    path::{Path, PathBuf},
};

const PARTS: usize = 64;
const BYTES: usize = 256 * 1024;
const EDIT: Range<usize> = 64 * 1024..68 * 1024;
const WORKSPACE: &str = "workspace(name = \"cost_fixture\")\n";
const RULE: &str = r#"def _artifact(ctx):
    source = ctx.file.src
    output = ctx.outputs.out
    ctx.actions.run_shell(
        inputs = [source],
        outputs = [output],
        arguments = [source.path, output.path],
        command = """exec /bin/cp -- "$1" "$2" """,
        mnemonic = "ForgeArtifact",
    )
    return [DefaultInfo(files = depset([output]))]

artifact = rule(
    implementation = _artifact,
    attrs = {
        "src": attr.label(allow_single_file = [".in"], mandatory = True),
        "out": attr.output(mandatory = True),
    },
)
"#;

pub(crate) fn payload(index: usize, edited: bool) -> Vec<u8> {
    let mut seed = Sha256::new();
    seed.update(b"forge-bazel-cost-v1\0");
    seed.update((index as u64).to_le_bytes());
    let mut bytes = Vec::with_capacity(BYTES);
    for block in 0..(BYTES / 32) as u32 {
        let mut hash = seed.clone();
        hash.update(block.to_le_bytes());
        bytes.extend(hash.finalize());
    }
    if edited && index.is_multiple_of(4) {
        change(&mut bytes[EDIT]);
    }
    bytes
}

fn change(window: &mut [u8]) {
    // XOR changes every byte in the window and preserves its entropy.
    for byte in window {
        *byte ^= 0xa5;
    }
}

pub(crate) fn create(root: &Path) -> Result<()> {
    let workspace = root.join("fixture");
    fs::create_dir(&workspace).map_err(|err| file_error(&workspace, err))?;
    let mut build = "load(\":artifact.bzl\", \"artifact\")\n\n".to_owned();
    for index in 0..PARTS {
        let name = format!("part{index:02}");
        writeln!(
            build,
            "artifact(name = \"{name}\", src = \"{name}.in\", out = \"{name}.blob\")"
        )
        .unwrap();
        create_file(&input(&workspace, index), &payload(index, false))?;
    }
    create_file(&workspace.join("WORKSPACE"), WORKSPACE.as_bytes())?;
    create_file(&workspace.join("artifact.bzl"), RULE.as_bytes())?;
    create_file(&workspace.join("BUILD.bazel"), build.as_bytes())
}

pub(crate) fn edit(root: &Path) -> Result<()> {
    let workspace = root.join("fixture");
    let metadata = fs::symlink_metadata(&workspace).map_err(|err| file_error(&workspace, err))?;
    if !metadata.is_dir() {
        return Err(file_error(&workspace, "expected a fixture directory"));
    }
    // Validate all inputs before changing any. Keep only the windows to edit
    // plus one bounded input buffer while checking the untouched sources.
    let mut updates = Vec::with_capacity(PARTS / 4);
    let mut actual = Vec::with_capacity(BYTES + 1);
    for index in 0..PARTS {
        let path = input(&workspace, index);
        let meta = fs::symlink_metadata(&path).map_err(|err| file_error(&path, err))?;
        if !meta.is_file() || meta.len() != BYTES as u64 {
            return Err(file_error(&path, "expected a 256 KiB regular input"));
        }
        actual.clear();
        File::open(&path)
            .and_then(|file| file.take((BYTES + 1) as u64).read_to_end(&mut actual))
            .map_err(|err| file_error(&path, err))?;
        if actual != payload(index, false) {
            return Err(file_error(&path, "input differs from the original fixture"));
        }
        if index.is_multiple_of(4) {
            let mut edited = actual[EDIT].to_vec();
            change(&mut edited);
            updates.push((path, edited));
        }
    }
    for (path, bytes) in updates {
        let mut file = OpenOptions::new()
            .write(true)
            .open(&path)
            .map_err(|err| file_error(&path, err))?;
        file.seek(SeekFrom::Start(EDIT.start as u64))
            .and_then(|_| file.write_all(&bytes))
            .map_err(|err| file_error(&path, err))?;
    }
    Ok(())
}

fn input(workspace: &Path, index: usize) -> PathBuf {
    workspace.join(format!("part{index:02}.in"))
}

fn create_file(path: &Path, bytes: &[u8]) -> Result<()> {
    File::create_new(path)
        .and_then(|mut file| file.write_all(bytes))
        .map_err(|err| file_error(path, err))
}

fn file_error(path: &Path, error: impl std::fmt::Display) -> String {
    format!("{}: {error}", path.display())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[cfg(unix)]
    use crate::runner::Scratch;

    #[test]
    fn payload_matches_independent_golden_bytes_and_edit_window() {
        let original = payload(0, false);
        let edited = payload(0, true);
        assert_eq!(original.len(), 262_144);
        assert_eq!(original[..65_536], edited[..65_536]);
        assert!(
            original[65_536..69_632]
                .iter()
                .zip(&edited[65_536..69_632])
                .all(|(left, right)| left != right)
        );
        assert_eq!(original[69_632..], edited[69_632..]);
        for (bytes, expected) in [
            (
                original,
                "df0af16626d9c289f4cd0aa7d443721b0469d05aa2c776184207097f34dafc5e",
            ),
            (
                edited,
                "f43e2fbc1628872d6fcfc38a3e2c228aca88f7c87f0c0a0b44af2bc02d77fa7e",
            ),
            (
                payload(63, false),
                "f8d5f79e0d102ba465471abc6fda48a51461e97c026a09cb94284b08f8262216",
            ),
        ] {
            assert_eq!(format!("{:x}", Sha256::digest(bytes)), expected);
        }
        assert_eq!(payload(63, false), payload(63, true));
    }

    #[cfg(unix)]
    #[test]
    fn fixture_has_exact_actions_and_refuses_edits_after_late_input_drift() {
        let scratch = Scratch::new(&std::env::temp_dir()).unwrap();
        let root = scratch.path();
        create(root).unwrap();
        let workspace = root.join("fixture");
        let build = fs::read_to_string(workspace.join("BUILD.bazel")).unwrap();
        let mut actions = build.lines().skip(2);
        for index in 0..64 {
            assert_eq!(
                actions.next().unwrap(),
                format!(
                    "artifact(name = \"part{index:02}\", src = \"part{index:02}.in\", out = \"part{index:02}.blob\")"
                )
            );
        }
        assert!(actions.next().is_none());
        assert_eq!(fs::read_dir(&workspace).unwrap().count(), 67);
        assert!(create(root).is_err());

        let first = workspace.join("part00.in");
        let last = workspace.join("part63.in");
        let mut changed = payload(63, false);
        changed[0] ^= 1;
        fs::write(&last, changed).unwrap();
        assert!(edit(root).unwrap_err().contains("part63.in"));
        assert_eq!(fs::read(&first).unwrap(), payload(0, false));

        fs::write(&last, payload(63, false)).unwrap();
        edit(root).unwrap();
        for index in 0..64 {
            let got = fs::read(workspace.join(format!("part{index:02}.in"))).unwrap();
            assert_eq!(got, payload(index, true));
            assert_eq!(got != payload(index, false), index % 4 == 0);
        }
        assert!(edit(root).is_err());
    }
}
