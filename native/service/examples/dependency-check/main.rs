use std::env;
use std::ffi::OsString;
#[cfg(test)]
use std::fs;
use std::io::{self, Read};
use std::path::Path;
#[cfg(test)]
use std::path::PathBuf;
use std::process::{Command, Output, Stdio};
use std::thread;
use std::time::{Duration, Instant};

const DEFAULT_MANIFEST: &str = "native/service/Cargo.toml";
const MAX_GRAPH_BYTES: usize = 4 * 1024 * 1024;
const FORBIDDEN: &[&str] = &["rusqlite", "libsqlite3-sys", "sqlite3", "sqlite"];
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

fn forbidden_findings(tree: &str) -> Vec<String> {
    let lower = tree.to_ascii_lowercase();
    let mut findings = Vec::new();
    if lower.contains("forge-storage feature \"reference\"") {
        findings.push("forge-storage reference feature is active".to_owned());
    }
    if lower.contains("forge-storage feature \"default\"") {
        findings.push("forge-storage default features are active".to_owned());
    }
    for line in tree.lines() {
        let lower = line.to_ascii_lowercase();
        if FORBIDDEN.iter().any(|name| lower.contains(name)) {
            let package = line
                .trim_start_matches(|ch: char| !ch.is_ascii_alphanumeric())
                .split_whitespace()
                .next()
                .unwrap_or("SQLite-related dependency");
            findings.push(format!("SQLite-related package is active: {package}"));
        }
    }
    findings.sort();
    findings.dedup();
    findings
}

fn inspect_tree(tree: &str) -> Result<(), Vec<String>> {
    let mut findings = forbidden_findings(tree);
    if !tree.lines().any(|line| line.contains("forge-storage v")) {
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

fn run_bounded(command: &mut Command) -> io::Result<Output> {
    let mut child = command
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    let stdout = child.stdout.take().expect("piped child stdout");
    let stderr = child.stderr.take().expect("piped child stderr");
    let stdout_reader = thread::spawn(move || {
        let mut bytes = Vec::new();
        stdout
            .take((MAX_GRAPH_BYTES + 1) as u64)
            .read_to_end(&mut bytes)
            .map(|_| bytes)
    });
    let stderr_reader = thread::spawn(move || {
        let mut bytes = Vec::new();
        stderr
            .take((MAX_GRAPH_BYTES + 1) as u64)
            .read_to_end(&mut bytes)
            .map(|_| bytes)
    });
    let start = Instant::now();
    let mut timed_out = false;
    let status = loop {
        if let Some(status) = child.try_wait()? {
            break status;
        }
        if start.elapsed() >= Duration::from_secs(30) {
            timed_out = true;
            let _ = child.kill();
            break child.wait()?;
        }
        thread::sleep(Duration::from_millis(25));
    };
    let stdout = stdout_reader
        .join()
        .map_err(|_| io::Error::other("stdout reader panicked"))??;
    let stderr = stderr_reader
        .join()
        .map_err(|_| io::Error::other("stderr reader panicked"))??;
    if stdout.len() > MAX_GRAPH_BYTES || stderr.len() > MAX_GRAPH_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "Cargo dependency output exceeded 4 MiB",
        ));
    }
    if timed_out {
        return Err(io::Error::new(
            io::ErrorKind::TimedOut,
            "Cargo command exceeded 30 seconds",
        ));
    }
    Ok(Output {
        status,
        stdout,
        stderr,
    })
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
    )
    .map_err(|_| "could not execute Cargo".to_owned())?;
    if !output.status.success() {
        return Err(format!(
            "Cargo dependency graph failed with status {}",
            output.status
        ));
    }
    String::from_utf8(output.stdout).map_err(|_| "Cargo dependency graph was not UTF-8".to_owned())
}

fn direct_packages(tree: &str) -> (Vec<String>, Vec<String>) {
    let mut build = false;
    let mut normal_packages = Vec::new();
    let mut build_packages = Vec::new();
    for line in tree.lines() {
        if line.trim() == "[build-dependencies]" {
            build = true;
            continue;
        }
        let trimmed = line.trim_start_matches(|ch: char| !ch.is_ascii_alphanumeric());
        let Some(package) = trimmed.split_whitespace().next() else {
            continue;
        };
        if package == "forge-service" || package.starts_with('[') {
            continue;
        }
        let list = if build {
            &mut build_packages
        } else {
            &mut normal_packages
        };
        if !list.iter().any(|known| known == package) {
            list.push(package.to_owned());
        }
    }
    normal_packages.sort();
    build_packages.sort();
    (normal_packages, build_packages)
}

fn check_direct_dependencies(tree: &str) -> Result<(), Vec<String>> {
    let (normal, build) = direct_packages(tree);
    let mut findings = Vec::new();
    for package in EXPECTED_NORMAL {
        if !normal.iter().any(|found| found == package) {
            findings.push(format!(
                "expected direct service dependency is missing: {package}"
            ));
        }
    }
    for package in EXPECTED_BUILD {
        if !build.iter().any(|found| found == package) {
            findings.push(format!(
                "expected service build dependency is missing: {package}"
            ));
        }
    }
    for package in normal.iter().chain(build.iter()) {
        if !EXPECTED_NORMAL.contains(&package.as_str())
            && !EXPECTED_BUILD.contains(&package.as_str())
        {
            findings.push(format!(
                "unreviewed direct service dependency is active: {package}"
            ));
        }
    }
    if findings.is_empty() {
        Ok(())
    } else {
        Err(findings)
    }
}

fn check_manifest(manifest: &Path) -> Result<(), String> {
    let tree = cargo_tree(manifest)?;
    inspect_tree(&tree).map_err(|findings| findings.join("\n"))?;
    let direct = cargo_direct_tree(manifest)?;
    check_direct_dependencies(&direct).map_err(|findings| findings.join("\n"))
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
        let lock = run_bounded(
            Command::new(cargo_path())
                .args(["generate-lockfile", "--offline", "--manifest-path"])
                .arg(&manifest),
        )
        .expect("run offline lockfile generation");
        assert!(
            lock.status.success(),
            "offline fixture lock generation failed"
        );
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
        let findings = check_direct_dependencies(tree)
            .expect_err("unexpected direct dependency must be blocked");
        assert!(
            findings
                .iter()
                .any(|item| item.contains("unreviewed direct service dependency"))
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
        let findings = check_direct_dependencies(&tree)
            .expect_err("fixture dependency is outside the production direct package set");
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
