//! Common enrollment and receipt plumbing for the rolling fleet fixtures.
use super::{fleet_command, setup};
use serde_json::Value;
use std::{
    fs,
    path::{Path, PathBuf},
    process::Command,
};

pub(super) struct Fleet<'a> {
    pub(super) map: &'a Path,
    pub(super) roots: [PathBuf; 2],
    ids: [String; 2],
    pub(super) digest: String,
}

impl<'a> Fleet<'a> {
    pub(super) fn enroll(map: &'a Path, roots: [PathBuf; 2]) -> Self {
        Self::enroll_with_follower_order(map, roots, [0, 1])
    }

    pub(super) fn enroll_with_follower_order(
        map: &'a Path,
        roots: [PathBuf; 2],
        follower_order: [usize; 2],
    ) -> Self {
        let mut members = roots.map(|root| {
            let output = setup(fleet_command("init", map, &root).args(["--rolling", "2"]));
            (identity(&output).to_owned(), root)
        });
        members.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        let [(lower, left), (higher, right)] = members;
        assert!(lower < higher);
        let roots = [left, right];
        let ids = [lower, higher];
        let bind = |index: usize, order: [usize; 2]| {
            let roster = order.map(|i| ids[i].as_str()).join(",");
            let output = setup(fleet_command("bind", map, &roots[index]).arg(roster));
            identity(&output).to_owned()
        };
        let digest = bind(0, [0, 1]);
        assert_eq!(bind(1, follower_order), digest);
        Self {
            map,
            roots,
            ids,
            digest,
        }
    }

    pub(super) fn command(&self, index: usize, verb: &str) -> Command {
        fleet_command(verb, self.map, &self.roots[index])
    }

    pub(super) fn edge_command(&self, index: usize, port: u16) -> Command {
        let mut command = self.command(index, "edge");
        command
            .arg(port.to_string())
            .args(["--fleet", &self.digest]);
        command
    }

    pub(super) fn check<'r>(
        &self,
        index: usize,
        row: &'r Value,
        phase: &str,
        generation: u64,
    ) -> &'r str {
        assert_eq!(row["phase"], phase, "{row}");
        assert_eq!(row["generation"].as_u64(), Some(generation), "{row}");
        assert_eq!(row["root_id"], self.ids[index], "{row}");
        assert_eq!(row["fleet_sha256"], self.digest, "{row}");
        hex(row["head_sha256"].as_str().expect("rolling head"))
    }

    pub(super) fn save(
        &self,
        index: usize,
        output: &str,
        phase: &str,
        generation: u64,
        path: &Path,
    ) -> Value {
        let row = report(output);
        self.check(index, &row, phase, generation);
        fs::write(path, output).unwrap();
        row
    }
}

fn identity(output: &str) -> &str {
    hex(output.strip_suffix('\n').expect("one LF-terminated ID"))
}

pub(super) fn hex(text: &str) -> &str {
    assert_eq!(text.len(), 64, "{text:?}");
    assert!(
        text.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')),
        "{text:?}"
    );
    assert!(text.bytes().any(|b| b != b'0'), "{text:?}");
    text
}

pub(super) fn report(output: &str) -> Value {
    let row: Value = serde_json::from_str(output).expect("one rolling receipt");
    assert!(row.is_object());
    assert_eq!(output, format!("{row}\n"), "canonical receipt stdout");
    row
}

pub(super) fn capture(command: &mut Command, path: Option<&Path>) -> Value {
    let output = setup(command);
    let row = report(&output);
    if let Some(path) = path {
        fs::write(path, output).unwrap();
    }
    row
}
