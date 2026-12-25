#![cfg(feature = "guest-lab")]
use std::process::Command;

#[test]
fn owner_directory_is_not_reparsed_as_a_command() {
    let output = Command::new(env!("CARGO_BIN_EXE_forge-service"))
        .args(["guest-owner", "enroll", "19100"])
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("expected guest port"),
        "{output:?}"
    );
}
