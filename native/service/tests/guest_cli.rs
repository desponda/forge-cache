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

#[test]
fn invalid_lab_group_counts_are_rejected_before_enrollment() {
    for groups in ["0", "3", "5", "8", "02", "19101,19102,19103"] {
        let output = Command::new(env!("CARGO_BIN_EXE_forge-service"))
            .args(["guest-router", "unused", groups])
            .output()
            .unwrap();
        assert!(!output.status.success());
        assert!(
            String::from_utf8_lossy(&output.stderr).contains("expected 1, 2 or 4 guest groups"),
            "{output:?}"
        );
    }
}

#[test]
fn unsupported_lab_owner_ports_are_rejected_before_store_open() {
    for port in ["0", "19100", "19113", "65535"] {
        let output = Command::new(env!("CARGO_BIN_EXE_forge-service"))
            .args(["guest-owner", "unused", port])
            .output()
            .unwrap();
        assert!(!output.status.success());
        assert!(
            String::from_utf8_lossy(&output.stderr)
                .contains("expected guest port 19101 through 19112"),
            "{output:?}"
        );
    }
}
