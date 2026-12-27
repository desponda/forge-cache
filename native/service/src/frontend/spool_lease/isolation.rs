//! A parallel test can spawn a child between opening and closing a lease.
//! The child holds the open file description until exec, even with CLOEXEC.
//! Run immediate last-close assertions away from unrelated process launches.
//! Do not retry a lock attempt or change the production lock lifetime.
use std::{env, process::Command, time::Duration};

#[allow(dead_code)]
#[path = "../../../examples/forge-verify/process.rs"]
mod process;

pub(crate) fn run(module: &str, test: &str, exercise: fn()) {
    const CHILD: &str = "KILN_TEST_LEASE_CASE";
    const DONE: &str = "lease assertions completed";
    let (_, path) = module.split_once("::").unwrap();
    let name = format!("{path}::{test}");
    if env::var_os(CHILD).as_deref() == Some(name.as_ref()) {
        exercise();
        println!("\n{DONE}");
        return;
    }

    let mut command = Command::new(env::current_exe().unwrap());
    command
        .args(["--exact", &name, "--test-threads=1", "--nocapture"])
        .env(CHILD, &name);
    let output = process::run_with_limit(&mut command, Duration::from_secs(10), 16 << 10)
        .unwrap_or_else(|err| panic!("{name}: {err}"));
    // A misspelled or obsolete filter also exits successfully.
    assert_eq!(
        String::from_utf8_lossy(&output)
            .lines()
            .filter(|line| *line == DONE)
            .count(),
        1,
        "{name} did not complete exactly once"
    );
}
