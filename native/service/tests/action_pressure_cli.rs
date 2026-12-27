//! Validate command dispatch and argument refusal without a running catalog.

#[path = "../../tests/support/cas_dir.rs"]
mod cas_dir;
#[path = "../examples/forge-verify/process.rs"]
#[allow(dead_code)]
mod process;

use cas_dir::Dir;
use std::{fs, path::Path, process::Command, time::Duration};

const USAGE: &str = "usage: forge-service quorum-action-pressure";
const NUMBERS: &str = "invalid pressure generation or placement revision";
const CONFIG: &str = "missing catalog.conf";

fn refuse(directory: &Path, args: &[&str], expected: &str) {
    let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    command
        .env_clear()
        .env("FORGE_MIRROR_ACKS", "2")
        .env("TOKIO_WORKER_THREADS", "2")
        .current_dir(directory)
        .arg("quorum-action-pressure")
        .args(args);
    let output = process::output(&mut command, Duration::from_secs(5), 8 * 1024)
        .unwrap_or_else(|error| panic!("{args:?}: {error}"));
    let stderr = String::from_utf8(output.stderr).expect("UTF-8 CLI diagnostic");
    assert_eq!(output.status.code(), Some(1), "{args:?}: {stderr}");
    assert!(output.stdout.is_empty(), "{args:?}: unexpected JSON output");
    assert!(
        stderr.contains(expected),
        "{args:?}: expected {expected:?}, got {stderr:?}"
    );
}

#[test]
fn action_pressure_requires_exact_arity_and_mode_first() {
    let dir = Dir::new();
    for args in [
        &[][..],
        &["1"],
        &["preview", CONFIG, "1"],
        &["once", CONFIG, "1", "1", "extra"],
        &["Preview", CONFIG, "1", "1"],
        &["retire", CONFIG, "bad", "bad"],
        &[CONFIG, "watch", "1", "1"],
    ] {
        refuse(&dir.0, args, USAGE);
    }
    assert_eq!(fs::read_dir(&dir.0).unwrap().count(), 0);
}

#[test]
fn action_pressure_rejects_noncanonical_positive_numbers_before_config() {
    let dir = Dir::new();
    // Use an existing invalid file too, so an eager CONFIG decode would
    // produce its own error instead of the required argument diagnostic.
    let malformed_config = "invalid catalog.conf";
    let path = dir.0.join(malformed_config);
    let bytes = b"these bytes are not a catalog configuration\n";
    fs::write(&path, bytes).unwrap();

    for bad in ["", "0", "01", "+1", "-1", " 1", "1 ", "1x"] {
        refuse(&dir.0, &["preview", CONFIG, bad, "1"], NUMBERS);
        refuse(&dir.0, &["once", malformed_config, "1", bad], NUMBERS);
    }
    refuse(
        &dir.0,
        &["watch", malformed_config, "18446744073709551616", "1"],
        NUMBERS,
    );
    refuse(
        &dir.0,
        &["watch", CONFIG, "1", "9223372036854775808"],
        NUMBERS,
    );
    assert_eq!(fs::read(path).unwrap(), bytes);
    assert!(!dir.0.join(CONFIG).exists());
}
