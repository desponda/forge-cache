//! The large CAS pair has its own index format and must be prepared explicitly.
use super::*;

pub(super) fn prepare_large(dir: &Path) -> String {
    prepared_pin(setup(
        command().args(["prepare-member", "--large"]).arg(dir),
    ))
}

pub(super) fn large_owner(root: &TestRoot, dir: &Path, port: u16) -> Service {
    configured_owner(root, dir, port, false)
}

pub(super) fn configured_owner(root: &TestRoot, dir: &Path, port: u16, verify: bool) -> Service {
    let mut cli = command();
    if verify {
        cli.env("FORGE_LOCAL_VERIFY", "1");
    }
    cli.arg(dir)
        .arg(port.to_string())
        .env("FORGE_LARGE_BLOBS", "1")
        .env("FORGE_MAX_BYTES", (129 << 20).to_string())
        .env("FORGE_REQUIRE_EXISTING_STORE", "1");
    let member = root
        .start(cli, START)
        .expect("strict dedicated large owner");
    assert_eq!(member.ready.address.port(), port);
    member
}

pub(super) fn edge_command(layout: &Path, spool: Option<&Path>) -> Command {
    let mut cli = command();
    cli.arg("disposable-edge").arg(layout).arg("0");
    if let Some(spool) = spool {
        cli.arg("--spool").arg(spool);
    }
    cli
}

pub(super) fn assert_empty(spool: &Path) {
    assert!(
        std::fs::read_dir(spool).unwrap().next().is_none(),
        "unexpected spool entry in {spool:?}"
    );
}

pub(super) fn refused(cli: &mut Command) {
    let result = process::output(cli, START, 8192)
        .unwrap_or_else(|error| panic!("refused command {cli:?}: {error}"));
    assert_eq!(result.status.code(), Some(1), "{cli:?}: {result:?}");
    assert!(result.stdout.is_empty(), "{cli:?}: {result:?}");
    assert!(!result.stderr.is_empty(), "{cli:?}: {result:?}");
}

pub(super) fn live_edge(map: &Path, state: &Path, spool: Option<&Path>) -> Command {
    let mut command = fleet_command("edge", map, state);
    command.arg("0");
    if let Some(path) = spool {
        command.arg("--spool").arg(path);
    }
    command
}

pub(super) fn inventory_owner(root: &TestRoot, dir: &Path, port: u16) -> Service {
    let mut child = command();
    child
        .arg(dir)
        .arg(port.to_string())
        .env("FORGE_LARGE_BLOBS", "1")
        .env("FORGE_LARGE_INVENTORY", "1")
        .env("FORGE_REQUIRE_EXISTING_STORE", "1")
        .env("FORGE_MAX_BYTES", (129 << 20).to_string());
    let service = root
        .start(child, START)
        .expect("strict inventory-enabled large owner");
    assert_eq!(service.ready.address.port(), port);
    service
}

pub(super) fn live_report(cmd: &mut Command) -> serde_json::Value {
    let output = setup(cmd);
    let line = output.strip_suffix('\n').expect("LF-terminated report");
    assert!(!line.contains('\n'), "{output:?}");
    serde_json::from_str(line).expect("one placement report")
}
