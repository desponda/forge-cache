//! Capture a complete or partial one-group capacity report with bounded output.
use crate::support::TestRoot;
use serde_json::Value;
use std::{
    io::{self, Read},
    path::Path,
    process::Command,
    time::Duration,
};

pub(crate) async fn report(root: &TestRoot, config: &Path, complete: bool) -> Value {
    let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    command
        .env_clear()
        .env("TOKIO_WORKER_THREADS", "2")
        .current_dir(root.path())
        .arg("cluster-capacity")
        .arg(config);
    let (reader, writer) = io::pipe().unwrap();
    let child = root.start_report(command, writer).unwrap();
    let stdout = tokio::task::spawn_blocking(move || {
        let mut buf = Vec::new();
        reader.take((32 << 10) + 1).read_to_end(&mut buf).unwrap();
        assert!(buf.len() <= 32 << 10);
        buf
    });
    let output = tokio::task::spawn_blocking(move || child.wait(Duration::from_secs(6)))
        .await
        .unwrap()
        .expect("bounded cluster-capacity invocation");
    assert_eq!(
        output.status.code(),
        Some(i32::from(!complete)),
        "{output:?}"
    );
    let json: Value =
        serde_json::from_slice(&stdout.await.unwrap()).expect("one JSON capacity report");
    assert_eq!(json["generation"], 1);
    assert_eq!(json["complete"], complete);
    assert_eq!(json["groups"].as_array().unwrap().len(), 1);
    json
}
