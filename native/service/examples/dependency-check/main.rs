use std::env;
use std::ffi::OsString;
#[cfg(test)]
use std::fs;
use std::path::Path;
#[cfg(test)]
use std::path::PathBuf;
use std::process::Command;
use std::time::Duration;

// The build-context wrapper uses its default capture limit.
#[allow(dead_code)]
#[path = "../forge-verify/process.rs"]
mod process;

const DEFAULT_MANIFEST: &str = "native/service/Cargo.toml";
const MAX_GRAPH_BYTES: usize = 4 * 1024 * 1024;
const EXPECTED_NORMAL: &[&str] = &[
    "forge-storage",
    "http-body-util",
    "hyper",
    "hyper-util",
    "prost",
    "prost-types",
    "redb",
    "rustix",
    "serde_json",
    "sha2",
    "tokio",
    "tokio-stream",
    "tonic",
    "tonic-prost",
    "tower",
];
const EXPECTED_BUILD: &[&str] = &["protox", "tonic-prost-build"];

fn tree_line(line: &str) -> &str {
    line.trim_start_matches(|ch: char| !ch.is_ascii_alphanumeric())
}

type Package<'a> = (&'a str, &'a str);

fn package(line: &str) -> Option<Package<'_>> {
    let (name, rest) = tree_line(line).split_once(' ')?;
    let (version, source) = rest.split_once(' ').unwrap_or((rest, ""));
    version
        .strip_prefix('v')?
        .chars()
        .next()?
        .is_ascii_digit()
        .then_some((name, source))
}

fn forbidden_findings(tree: &str) -> Vec<String> {
    let mut findings = Vec::new();
    for line in tree.lines() {
        let line = tree_line(line);
        for feature in ["reference", "default"] {
            if line.starts_with(&format!("forge-storage feature \"{feature}\"")) {
                let suffix = if feature == "default" {
                    "features are"
                } else {
                    "feature is"
                };
                findings.push(format!("forge-storage {feature} {suffix} active"));
            }
        }
        if let Some((name, _)) = package(line)
            && name.to_ascii_lowercase().contains("sqlite")
        {
            findings.push(format!("SQLite-related package is active: {name}"));
        }
    }
    findings.sort();
    findings.dedup();
    findings
}

fn inspect_tree(tree: &str) -> Result<(), Vec<String>> {
    let mut findings = forbidden_findings(tree);
    if !tree
        .lines()
        .any(|line| matches!(package(line), Some(("forge-storage", _))))
    {
        findings.push(
            "forge-service graph does not contain the expected forge-storage path dependency"
                .to_owned(),
        );
    }
    if findings.is_empty() {
        Ok(())
    } else {
        Err(findings)
    }
}

fn cargo_path() -> OsString {
    env::var_os("CARGO").unwrap_or_else(|| OsString::from("cargo"))
}

fn run_bounded(command: &mut Command) -> Result<Vec<u8>, String> {
    process::run_with_limit(command, Duration::from_secs(30), MAX_GRAPH_BYTES)
}

fn cargo_tree(manifest: &Path) -> Result<String, String> {
    cargo_output(manifest, &["--edges", "normal,build,features"])
}

fn cargo_direct_tree(manifest: &Path) -> Result<String, String> {
    cargo_output(manifest, &["--edges", "normal,build", "--depth", "1"])
}

fn cargo_output(manifest: &Path, extra: &[&str]) -> Result<String, String> {
    let manifest = manifest
        .canonicalize()
        .map_err(|_| "cannot resolve the requested Cargo manifest".to_owned())?;
    let output = run_bounded(
        Command::new(cargo_path())
            .args(["tree", "--offline", "--locked", "--manifest-path"])
            .arg(&manifest)
            .args([
                "--target",
                "x86_64-unknown-linux-gnu",
                "--package",
                "forge-service",
            ])
            .args(extra),
    )?;
    String::from_utf8(output).map_err(|_| "Cargo dependency graph was not UTF-8".to_owned())
}

fn direct_packages(tree: &str) -> (Vec<Package<'_>>, Vec<Package<'_>>) {
    let mut build = false;
    let mut normal_packages = Vec::new();
    let mut build_packages = Vec::new();
    for line in tree.lines().skip(1) {
        if line.trim() == "[build-dependencies]" {
            build = true;
        } else if let Some(entry) = package(line) {
            if build {
                build_packages.push(entry);
            } else {
                normal_packages.push(entry);
            }
        }
    }
    (normal_packages, build_packages)
}

fn direct_findings(tree: &str, storage: &Path) -> Vec<String> {
    let (normal, build) = direct_packages(tree);
    let mut findings = Vec::new();
    for (kind, expected, packages) in [
        ("normal", EXPECTED_NORMAL, normal.as_slice()),
        ("build", EXPECTED_BUILD, build.as_slice()),
    ] {
        for name in expected {
            if !packages.iter().any(|(found, _)| found == name) {
                findings.push(format!(
                    "expected direct service dependency is missing ({kind}): {name}"
                ));
            }
        }
        for (name, source) in packages {
            if !expected.contains(name) {
                findings.push(format!(
                    "unreviewed direct service dependency is active ({kind}): {name}"
                ));
            }
            if *name == "forge-storage"
                && !package_manifest(source).is_some_and(|path| path == storage)
            {
                findings.push(format!(
                    "expected forge-storage path dependency at {}",
                    storage.display()
                ));
            }
        }
    }
    findings
}

fn package_manifest(source: &str) -> Option<std::path::PathBuf> {
    let source = source.strip_suffix(" (*)").unwrap_or(source);
    let folder = source.strip_prefix('(')?.strip_suffix(')')?;
    let folder = Path::new(folder);
    if !folder.is_absolute() {
        return None;
    }
    folder.join("Cargo.toml").canonicalize().ok()
}

fn check_manifest(manifest: &Path) -> Result<(), String> {
    let manifest = manifest
        .canonicalize()
        .map_err(|error| format!("resolve service manifest: {error}"))?;
    let storage = manifest
        .parent()
        .and_then(Path::parent)
        .ok_or("service manifest has no storage parent")?
        .join("Cargo.toml")
        .canonicalize()
        .map_err(|error| format!("resolve native storage manifest: {error}"))?;
    let tree = cargo_tree(&manifest)?;
    inspect_tree(&tree).map_err(|findings| findings.join("\n"))?;
    let direct = cargo_direct_tree(&manifest)?;
    let findings = direct_findings(&direct, &storage);
    if findings.is_empty() {
        Ok(())
    } else {
        Err(findings.join("\n"))
    }
}

fn main() {
    let mut args = env::args_os().skip(1);
    let manifest = args
        .next()
        .unwrap_or_else(|| OsString::from(DEFAULT_MANIFEST));
    if args.next().is_some() {
        eprintln!("usage: dependency-check [FORGE_SERVICE_CARGO_TOML]");
        std::process::exit(2);
    }
    match check_manifest(Path::new(&manifest)) {
        Ok(()) => {
            println!("forge-service dependency graph excludes reference and SQLite dependencies")
        }
        Err(error) => {
            eprintln!("forge-service dependency graph rejected:\n{error}");
            std::process::exit(1);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::{SystemTime, UNIX_EPOCH};

    struct Scratch(PathBuf);

    impl Scratch {
        fn new() -> Self {
            static SEQUENCE: AtomicUsize = AtomicUsize::new(0);
            let nonce = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .expect("system clock after epoch")
                .as_nanos();
            let path = env::temp_dir().join(format!(
                "forge-dependency-check-{}-{nonce}-{}",
                std::process::id(),
                SEQUENCE.fetch_add(1, Ordering::Relaxed)
            ));
            fs::create_dir(&path).expect("create unique scratch directory");
            Self(path)
        }

        fn path(&self) -> &Path {
            &self.0
        }
    }

    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn put(path: impl AsRef<Path>, contents: &str) {
        let path = path.as_ref();
        fs::create_dir_all(path.parent().expect("parent directory"))
            .expect("create fixture parent");
        fs::write(path, contents).expect("write Cargo fixture");
    }

    fn fixture(
        sqlite_package: Option<&str>,
        default_features_off: bool,
        reference: bool,
    ) -> (Scratch, PathBuf) {
        let scratch = Scratch::new();
        let base = scratch.path();
        put(
            base.join("storage/Cargo.toml"),
            "[package]\nname = \"forge-storage\"\nversion = \"0.1.0\"\nedition = \"2024\"\n[features]\ndefault = [\"reference\"]\nreference = []\n",
        );
        put(base.join("storage/src/lib.rs"), "pub fn storage() {}\n");
        put(
            base.join("service/Cargo.toml"),
            &format!(
                "[package]\nname = \"forge-service\"\nversion = \"0.1.0\"\nedition = \"2024\"\n[dependencies]\nforge-storage = {{ path = \"../storage\"{}{} }}\n{}",
                if default_features_off {
                    ", default-features = false"
                } else {
                    ""
                },
                if reference {
                    ", features = [\"reference\"]"
                } else {
                    ""
                },
                sqlite_package.map_or_else(String::new, |name| format!(
                    "{name} = {{ path = \"../sqlite-fixture\" }}\n"
                )),
            ),
        );
        put(base.join("service/src/main.rs"), "fn main() {}\n");
        if let Some(name) = sqlite_package {
            put(
                base.join("sqlite-fixture/Cargo.toml"),
                &format!("[package]\nname = \"{name}\"\nversion = \"0.1.0\"\nedition = \"2024\"\n"),
            );
            put(
                base.join("sqlite-fixture/src/lib.rs"),
                "pub fn fixture() {}\n",
            );
        }
        let manifest = base.join("service/Cargo.toml");
        run_bounded(
            Command::new(cargo_path())
                .args(["generate-lockfile", "--offline", "--manifest-path"])
                .arg(&manifest),
        )
        .expect("run offline lockfile generation");
        (scratch, manifest)
    }

    fn fixture_check(manifest: &Path) -> Result<(), String> {
        let graph = cargo_tree(manifest)?;
        inspect_tree(&graph).map_err(|findings| findings.join("\n"))
    }

    #[test]
    fn production_service_graph_is_clean() {
        let manifest = option_env!("CARGO_MANIFEST_DIR")
            .map(|dir| Path::new(dir).join("Cargo.toml"))
            .unwrap_or_else(|| PathBuf::from(DEFAULT_MANIFEST));
        check_manifest(&manifest)
            .expect("production forge-service graph must exclude reference and SQLite");
    }

    #[test]
    fn direct_graph_oracle_rejects_an_unreviewed_dependency() {
        let tree = "forge-service v0.1.0\n├── forge-storage v0.1.0\n├── unreviewed v1.0.0\n[build-dependencies]\n├── protox v0.9.0\n└── tonic-prost-build v0.14.0\n";
        let findings = direct_findings(tree, Path::new("/native/Cargo.toml"));
        assert!(
            findings
                .iter()
                .any(|item| item.contains("unreviewed direct service dependency"))
        );
    }

    #[test]
    fn direct_graph_refuses_a_build_dependency_also_used_as_a_normal_dependency() {
        let tree =
            "forge-service v0.1.0\n└── protox v0.9.0\n[build-dependencies]\n└── protox v0.9.0\n";
        let findings = direct_findings(tree, Path::new("/native/Cargo.toml"));
        assert!(
            findings
                .iter()
                .any(|item| item.contains("active (normal): protox"))
        );
        assert!(
            !findings
                .iter()
                .any(|item| item.contains("active (build): protox"))
        );
    }

    #[test]
    fn direct_graph_requires_the_exact_local_storage_manifest() {
        let scratch = Scratch::new();
        let native = scratch.path().join("native (fixture)");
        let manifest = native.join("Cargo.toml");
        put(&manifest, "");
        let expected = manifest.canonicalize().unwrap();
        let source = format!(" ({})", native.display());
        for (suffix, valid) in [
            (source.trim_start(), true),
            ("", false),
            ("(/different/native)", false),
        ] {
            let tree = format!("forge-service v0.1.0\n└── forge-storage v0.1.0 {suffix}\n");
            let findings = direct_findings(&tree, &expected);
            assert_eq!(
                !findings
                    .iter()
                    .any(|item| item.contains("expected forge-storage path")),
                valid
            );
        }
    }

    #[test]
    fn sqlite_tokens_in_checkout_paths_are_not_package_names() {
        let tree = "forge-service v0.1.0 (/tmp/sqlite - reference/forge-storage feature \"default\")\n└── forge-storage v0.1.0 (/tmp/sqlite-reference)\n";
        assert!(inspect_tree(tree).is_ok());
        assert!(inspect_tree(&format!("{tree}└── custom-sqlite-adapter v0.1.0\n")).is_err());
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[test]
    fn deadline_covers_descendants_holding_pipes_after_cargo_exits() {
        let start = std::time::Instant::now();
        let error = process::run_with_limit(
            Command::new("sh").args(["-c", "sleep 5 & exit 0"]),
            Duration::from_millis(100),
            MAX_GRAPH_BYTES,
        )
        .unwrap_err();
        assert!(error.contains("command exceeded 100ms"), "{error}");
        assert!(
            start.elapsed() < Duration::from_secs(2),
            "pipe capture outlived deadline"
        );
    }

    #[test]
    fn real_cargo_fixture_accepts_disabled_reference_feature() {
        let (_scratch, manifest) = fixture(None, true, false);
        fixture_check(&manifest).expect("default-features=false graph should be clean");
    }

    #[test]
    fn real_cargo_fixture_rejects_reenabled_defaults() {
        let (_scratch, manifest) = fixture(None, false, false);
        let error = fixture_check(&manifest).expect_err("default features must be blocked");
        assert!(
            error.contains("forge-storage default features are active"),
            "{error}"
        );
    }

    #[test]
    fn real_cargo_fixture_rejects_explicit_reference_feature() {
        let (_scratch, manifest) = fixture(None, true, true);
        let error = fixture_check(&manifest).expect_err("reference feature must be blocked");
        assert!(
            error.contains("forge-storage reference feature is active"),
            "{error}"
        );
    }

    #[test]
    fn real_cargo_fixture_rejects_sqlite_crate_names() {
        for name in ["rusqlite", "libsqlite3-sys", "sqlite"] {
            let (_scratch, manifest) = fixture(Some(name), true, false);
            let error = fixture_check(&manifest).expect_err("SQLite package must be blocked");
            assert!(
                error.contains("SQLite-related package is active"),
                "{name}: {error}"
            );
        }
    }

    #[test]
    fn real_cargo_fixture_rejects_an_unreviewed_direct_dependency() {
        let (_scratch, manifest) = fixture(Some("unreviewed"), true, false);
        let tree = cargo_direct_tree(&manifest).expect("read real fixture direct dependency tree");
        let findings = direct_findings(&tree, Path::new("/native/Cargo.toml"));
        assert!(
            findings
                .iter()
                .any(|item| item.contains("unreviewed direct service dependency"))
        );
    }

    #[test]
    fn graph_oracle_rejects_malformed_or_missing_storage_graph() {
        assert!(inspect_tree("forge-service v0.1.0\n└── forge-storage v0.1.0\n").is_ok());
        assert!(inspect_tree("forge-service v0.1.0\n└── rusqlite v0.37.0\n").is_err());
        assert!(inspect_tree("forge-service v0.1.0\n").is_err());
    }
}
