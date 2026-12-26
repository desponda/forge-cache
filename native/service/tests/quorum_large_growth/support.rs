//! Shared process setup for the standalone large append integration tests.
use super::{Service, TestRoot, Voters, process, protocol};
use std::{fs::File, io::Read as _, path::Path, process::Command, time::Duration};
use tonic::{
    metadata::{Ascii, MetadataValue},
    transport::Channel,
};

pub(super) type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
pub(super) type Pin = MetadataValue<Ascii>;
pub(super) const START: Duration = Duration::from_secs(15);
pub(super) const CAPTURE: usize = 16 << 10;
pub(super) const MAX_CONFIG: usize = 4096;

pub(super) fn service(verb: &str) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    command
        .env_clear()
        .env("TOKIO_WORKER_THREADS", "2")
        .env("FORGE_MIRROR_ACKS", "2")
        .arg(verb);
    command
}

pub(super) fn operator(verb: &str, config: &Path) -> Command {
    let mut command = service(verb);
    command.arg(config);
    command
}

pub(super) fn triple(ports: [u16; 3]) -> String {
    ports.map(|port| port.to_string()).join(",")
}

pub(super) fn append(verb: &str, config: &Path, weight: &str, ports: [u16; 3]) -> Command {
    let mut command = operator(verb, config);
    command.args(["1", weight, &triple(ports)]);
    command
}

pub(super) fn enroll(config: &Path, voters: &Voters, ports: [u16; 3]) -> Result<Vec<u8>> {
    let output = process::output(
        operator("quorum-init-large", config).args([voters.ports(), triple(ports)]),
        START,
        CAPTURE,
    )?;
    assert!(
        output.status.success() && output.stdout.is_empty() && output.stderr.is_empty(),
        "large catalog enrollment: {output:?}"
    );
    bootstrap(config)
}

pub(super) fn bootstrap(path: &Path) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    File::open(path)?
        .take(MAX_CONFIG as u64 + 1)
        .read_to_end(&mut bytes)?;
    assert!((1..=MAX_CONFIG).contains(&bytes.len()));
    Ok(bytes)
}

pub(super) fn owner_command(root: &TestRoot, dir: &Path, port: u16, strict: bool) -> Command {
    let mut command = root.owner(dir, port);
    command
        .env("TOKIO_WORKER_THREADS", "2")
        .env("FORGE_LARGE_BLOBS", "1")
        .env("FORGE_LARGE_INVENTORY", "1");
    if strict {
        command.env("FORGE_REQUIRE_EXISTING_STORE", "1");
    }
    command
}

pub(super) fn router(root: &TestRoot, config: &Path, spool: &Path, port: u16) -> Result<Service> {
    let mut command = operator("quorum-router", config);
    command
        .arg(port.to_string())
        .env("FORGE_CLUSTER_SPOOL_DIR", spool);
    Ok(root.start(command, START)?)
}

pub(super) async fn stop(mut service: Service) -> Result<()> {
    let exit = tokio::task::spawn_blocking(move || service.terminate(START)).await??;
    assert!(exit.status.success(), "{exit:?}");
    Ok(())
}

pub(super) async fn record_pin(channel: Channel, seen: &mut Vec<Pin>) -> Pin {
    let pin = protocol::owner_pin(channel, None).await;
    assert!(!seen.contains(&pin), "duplicate dedicated owner pin");
    seen.push(pin.clone());
    pin
}
