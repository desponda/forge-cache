//! Offline Bazel workspace for a TreeArtifact and one downstream consumer.
use std::{
    error::Error,
    fs::{self, File, OpenOptions},
    io::{self, Read, Write},
    path::Path,
};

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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runner::Scratch;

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
