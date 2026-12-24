use super::*;
use serde_json::json;
use std::os::unix::fs::{DirBuilderExt, symlink};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

const PREFIX: &str = "bazel-out/k8-fastbuild/bin";
const BUNDLES: [&str; 3] = ["admin.bundle", "shop.bundle", "isolated.bundle"];
const INDEXES: [&str; 3] = ["admin.sources", "shop.sources", "isolated.sources"];

struct Fixture {
    root: PathBuf,
    bin: PathBuf,
}

impl Fixture {
    fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let root = loop {
            let id = NEXT.fetch_add(1, Ordering::Relaxed);
            let path =
                std::env::temp_dir().join(format!("bazel-evidence-{}-{id}", std::process::id()));
            match fs::DirBuilder::new().mode(0o700).create(&path) {
                Ok(()) => break path,
                Err(e) if e.kind() == ErrorKind::AlreadyExists => continue,
                Err(e) => panic!("cannot create {}: {e}", path.display()),
            }
        };
        let bin = root.join("phase/execroot/bundle_fixture").join(PREFIX);
        let fixture = Self { root, bin };
        create_fixture(&fixture.root).unwrap();
        fs::create_dir_all(&fixture.bin).unwrap();
        symlink(&fixture.bin, fixture.root.join("fixture/bazel-bin")).unwrap();
        fixture
    }

    // Keep byte counts and contents literal so the verifier's model cannot seed its own oracle.
    fn write_outputs(&self, edited: bool, index: bool) {
        for (app, body, size) in [
            (
                "admin",
                "// shared version one\n// admin version one\n",
                "43\n",
            ),
            (
                "shop",
                "// shared version one\n// shop version one\n",
                "42\n",
            ),
            ("isolated", "// isolated version one\n", "24\n"),
        ] {
            let (body, size) = if edited && app == "admin" {
                ("// shared version one\n// admin v2\n", "34\n")
            } else {
                (body, size)
            };
            fs::write(self.bin.join(format!("{app}.bundle")), body).unwrap();
            if index {
                fs::write(self.bin.join(format!("{app}.sources")), size).unwrap();
            }
        }
    }

    fn log(&self, rows: &[Value]) {
        let mut bytes = b"{\"mnemonic\":\"WorkspaceStatus\"}\n ".to_vec();
        for row in rows {
            bytes.extend(serde_json::to_vec_pretty(row).unwrap());
            bytes.extend(b"\n\t ");
        }
        fs::write(self.root.join("phase.json"), bytes).unwrap();
    }

    fn verify(&self, index: bool, misses: &[&str]) -> Result<Report> {
        let misses: Vec<_> = misses.iter().map(|name| (*name).to_owned()).collect();
        verify(&self.root, "phase", index, &misses)
    }

    fn reject(&self, index: bool, misses: &[&str], diagnostic: &str) {
        match self.verify(index, misses) {
            Ok(_) => panic!("verification unexpectedly succeeded, wanted {diagnostic}"),
            Err(error) => assert!(error.contains(diagnostic), "{error}"),
        }
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

fn rows(names: &[&str], misses: &[&str]) -> Vec<Value> {
    names
        .iter()
        .map(|name| {
            let hit = !misses.contains(name);
            json!({
                "mnemonic": if name.ends_with(".bundle") {"BundleJS"} else {"SourceIndex"},
                "listedOutputs": [format!("{PREFIX}/{name}")],
                "runner": if hit {"remote cache hit"} else {"linux-sandbox"},
                "cacheHit": hit,
            })
        })
        .collect()
}

#[test]
fn cold_warm_and_edited_have_exact_per_action_evidence() {
    let fixture = Fixture::new();
    fixture.write_outputs(false, false);
    fixture.log(&rows(&BUNDLES, &BUNDLES));
    let report = fixture.verify(false, &BUNDLES).unwrap();
    assert_eq!((report.hits, report.misses), (0, 3));
    assert_eq!(report.artifacts["admin.bundle"].bytes, 43);
    assert_eq!(
        report.artifacts["admin.bundle"].sha256,
        "f66a59746a704bd14f77ee8432c079845db1020c8680e008ef3773b9518aac74"
    );

    fixture.log(&rows(&BUNDLES, &[]));
    assert_eq!(fixture.verify(false, &[]).unwrap().hits, 3);
    fixture.reject(false, &BUNDLES, "expected local execution");

    let names = [BUNDLES, INDEXES].concat();
    fixture.write_outputs(false, true);
    fixture.log(&rows(&names, &INDEXES));
    assert_eq!(fixture.verify(true, &INDEXES).unwrap().hits, 3);

    let misses = ["admin.bundle", "admin.sources"];
    fs::write(fixture.root.join("fixture/admin.js"), "// admin v2\n").unwrap();
    fixture.log(&rows(&names, &misses));
    fixture.reject(true, &misses, "admin.bundle");
    fixture.write_outputs(true, true);
    assert_eq!(fixture.verify(true, &misses).unwrap().hits, 4);
    fs::write(fixture.bin.join("isolated.sources"), "25\n").unwrap();
    fixture.reject(true, &misses, "output bytes differ");
}

#[test]
fn shared_edit_requires_two_bundles_and_two_indexes_to_run() {
    let fixture = Fixture::new();
    let names = [BUNDLES, INDEXES].concat();
    let misses = [
        "admin.bundle",
        "shop.bundle",
        "admin.sources",
        "shop.sources",
    ];
    fixture.write_outputs(false, true);
    // A same-length edit keeps the .sources bytes identical but invalidates both index actions.
    fs::write(
        fixture.root.join("fixture/shared.js"),
        "// shared version TWO\n",
    )
    .unwrap();
    fixture.log(&rows(&names, &misses));
    fixture.reject(true, &misses, "output bytes differ");
    fs::write(
        fixture.bin.join("admin.bundle"),
        "// shared version TWO\n// admin version one\n",
    )
    .unwrap();
    fs::write(
        fixture.bin.join("shop.bundle"),
        "// shared version TWO\n// shop version one\n",
    )
    .unwrap();
    assert_eq!(fixture.verify(true, &misses).unwrap().hits, 2);

    // Equal aggregate counts cannot substitute for the missing shop index execution.
    let wrong = [
        "admin.bundle",
        "shop.bundle",
        "admin.sources",
        "isolated.sources",
    ];
    fixture.log(&rows(&names, &wrong));
    fixture.reject(true, &misses, "shop.sources: expected local execution");
}

#[test]
fn a_second_fixture_cannot_overwrite_sources() {
    let fixture = Fixture::new();
    let leaf = fixture.root.join("fixture/admin.js");
    fs::write(&leaf, "// local edit\n").unwrap();
    assert!(create_fixture(&fixture.root).is_err());
    assert_eq!(fs::read_to_string(leaf).unwrap(), "// local edit\n");
}

#[test]
fn refuses_missing_duplicate_and_wrong_action_evidence() {
    let fixture = Fixture::new();
    let warm = rows(&BUNDLES, &[]);
    fixture.log(&warm[..2]);
    fixture.reject(false, &[], "missing action record for isolated.bundle");

    for (field, replacement, diagnostic) in [
        ("cacheHit", json!(false), "cacheHit disagrees"),
        ("cacheHit", Value::Null, "cacheHit disagrees"),
        ("runner", json!("disk cache hit"), "unsupported runner"),
        ("listedOutputs", json!([]), "must list one output"),
        (
            "listedOutputs",
            json!(["another/tree/admin.bundle"]),
            "unexpected BundleJS output",
        ),
        (
            "mnemonic",
            json!("SourceIndex"),
            "unexpected SourceIndex output",
        ),
    ] {
        let mut wrong = warm.clone();
        wrong[0][field] = replacement;
        fixture.log(&wrong);
        fixture.reject(false, &[], diagnostic);
    }

    fixture.log(&[warm.clone(), vec![warm[0].clone()]].concat());
    fixture.reject(false, &[], "duplicate action record");
    fixture.log(&rows(&BUNDLES, &["isolated.bundle"]));
    fixture.reject(
        false,
        &["admin.bundle"],
        "admin.bundle: expected local execution",
    );
    fixture.reject(
        false,
        &["admin.bundle", "admin.bundle"],
        "duplicate expected miss",
    );
    fixture.reject(
        false,
        &["admin.sources"],
        "unknown or duplicate expected miss",
    );
}

#[test]
fn refuses_previous_base_and_individual_artifact_symlinks() {
    let fixture = Fixture::new();
    fixture.write_outputs(false, false);
    fixture.log(&rows(&BUNDLES, &[]));

    symlink(fixture.root.join("phase"), fixture.root.join("alias")).unwrap();
    match verify(&fixture.root, "alias", false, &[]) {
        Ok(_) => panic!("accepted an aliased phase directory"),
        Err(error) => assert!(error.contains("real output base directory"), "{error}"),
    }

    let prior = fixture
        .root
        .join("prior/execroot/bundle_fixture")
        .join(PREFIX);
    fs::create_dir_all(&prior).unwrap();
    let link = fixture.root.join("fixture/bazel-bin");
    fs::remove_file(&link).unwrap();
    symlink(&prior, &link).unwrap();
    fixture.reject(false, &[], "outside the current output tree");

    fs::remove_file(&link).unwrap();
    symlink(&fixture.bin, &link).unwrap();
    let name = "isolated.bundle";
    fs::rename(fixture.bin.join(name), prior.join(name)).unwrap();
    symlink(prior.join(name), fixture.bin.join(name)).unwrap();
    fixture.reject(false, &[], "expected a regular file");
}

#[test]
fn refuses_unrequested_index_even_if_its_symlink_is_dangling() {
    let fixture = Fixture::new();
    fixture.write_outputs(false, false);
    fixture.log(&rows(&BUNDLES, &[]));
    symlink(
        fixture.root.join("missing"),
        fixture.bin.join("admin.sources"),
    )
    .unwrap();
    fixture.reject(false, &[], "unexpected unrequested output");
}

#[test]
fn refuses_truncated_logs_and_enforces_bounds() {
    let fixture = Fixture::new();
    let path = fixture.root.join("phase.json");
    fs::write(&path, "{").unwrap();
    fixture.reject(false, &[], "record 1");
    fs::write(&path, "[]").unwrap();
    fixture.reject(false, &[], "not a JSON object");
    fs::write(&path, "{} ".repeat(RECORD_LIMIT + 1)).unwrap();
    fixture.reject(false, &[], "exceeds 1024 records");
    fs::write(&path, vec![b' '; LOG_LIMIT + 1]).unwrap();
    fixture.reject(false, &[], "exceeds 4194304 bytes");
}
