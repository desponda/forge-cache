use super::{RPC, START, TestRoot, wire, wire_io};
use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};
use std::{
    io::{self, Read as _},
    path::Path,
    process::Command,
    time::Duration,
};
use tokio::{
    task::JoinHandle,
    time::{sleep, timeout},
};
use tonic::{Request, transport::Channel};
use wire::google::bytestream::{ReadRequest, byte_stream_client::ByteStreamClient};
use wire_io::{Artifact, Pin};

pub(super) fn grow(
    root: &TestRoot,
    path: &Path,
    ports: [u16; 3],
    weight: u16,
) -> JoinHandle<(super::support::Exit, String)> {
    let [a, b, c] = ports;
    let mut cli = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    cli.env_clear().arg("grow-live").arg(path).args([
        "1",
        &weight.to_string(),
        &format!("{a},{b},{c}"),
    ]);
    let (output, writer) = io::pipe().unwrap();
    let child = root.start_report(cli, writer).unwrap();
    tokio::task::spawn_blocking(move || {
        let exit = child
            .wait(Duration::from_secs(60))
            .expect("growth command deadline");
        let mut response = String::new();
        output.take(4097).read_to_string(&mut response).unwrap();
        assert!(response.len() <= 4096, "oversized operator response");
        (exit, response)
    })
}

pub(super) fn refused(result: (super::support::Exit, String), reason: impl FnOnce(&str) -> bool) {
    let (exit, stdout) = result;
    assert_eq!(exit.status.code(), Some(1), "{exit:?}");
    assert!(
        stdout.is_empty(),
        "refusal emitted a success receipt: {stdout}"
    );
    assert!(
        exit.stderr.contains("live growth refused:") && reason(&exit.stderr),
        "{exit:?}"
    );
}

fn report(generation: u8, queued: Option<(usize, u64)>) -> Value {
    let groups = (0..usize::from(generation))
        .map(|group| {
            let bytes = queued
                .filter(|(expected, _)| *expected == group)
                .map_or(0, |(_, size)| size);
            json!({"group":group, "entries":usize::from(bytes != 0), "logical_bytes":bytes})
        })
        .collect::<Vec<_>>();
    json!({
        "version":1, "generation":generation.to_string(), "capacity":65536,
        "entries":usize::from(queued.is_some()), "logical_bytes":queued.map_or(0, |(_, size)| size),
        "groups":groups,
    })
}

pub(super) async fn ledger(
    root: &TestRoot,
    path: &Path,
    generation: u8,
    expected: Option<(usize, u64)>,
    draining: Option<(usize, u64)>,
) {
    let final_row = report(generation, expected);
    let previous = draining.map(|debt| report(generation, Some(debt)));
    timeout(RPC, async {
        loop {
            let mut cli = Command::new(env!("CARGO_BIN_EXE_forge-service"));
            cli.env_clear().arg("repair-status").arg(path);
            let (output, writer) = io::pipe().unwrap();
            let child = root.start_report(cli, writer).unwrap();
            let (exit, output) = tokio::task::spawn_blocking(move || {
                let exit = child.wait(START).expect("bounded repair-status");
                let mut data = Vec::new();
                output.take(4097).read_to_end(&mut data).unwrap();
                assert!(data.len() <= 4096);
                (exit, data)
            })
            .await
            .unwrap();
            if exit.status.success() {
                let row = serde_json::from_slice::<Value>(&output).unwrap();
                if row == final_row {
                    return;
                }
                assert_eq!(
                    Some(&row),
                    previous.as_ref(),
                    "unexpected generation or debt: {row}"
                );
            } else {
                assert_eq!(exit.status.code(), Some(1), "{exit:?}");
                assert!(output.is_empty());
                assert!(
                    exit.stderr.contains("repair status busy")
                        || exit.stderr.contains("action store busy"),
                    "{exit:?}"
                );
            }
            sleep(Duration::from_millis(1100)).await;
        }
    })
    .await
    .expect("matching repair ledger deadline");
}

pub(super) async fn verify(item: &Artifact, channel: Channel, pin: Option<&Pin>) {
    assert_eq!(
        item.query(channel.clone(), pin).await.unwrap(),
        (true, item.size() as i64)
    );
    let blob = format!(
        "blobs/{}/{}",
        item.key
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect::<String>(),
        item.size()
    );
    let mut request = Request::new(ReadRequest {
        resource_name: blob,
        ..Default::default()
    });
    request.set_timeout(RPC);
    if let Some(pin) = pin {
        request
            .metadata_mut()
            .insert("x-forge-static-replica-v1", pin.clone());
    }
    timeout(RPC, async {
        let mut stream = ByteStreamClient::new(channel)
            .max_decoding_message_size((64 << 10) + 16)
            .read(request)
            .await
            .unwrap()
            .into_inner();
        let mut bytes = 0;
        let mut hash = Sha256::new();
        while let Some(frame) = stream
            .message()
            .await
            .expect("verified read must finish cleanly")
        {
            assert!(!frame.data.is_empty());
            bytes += frame.data.len() as u64;
            assert!(bytes <= item.size(), "object overrun");
            hash.update(frame.data);
        }
        assert_eq!(bytes, item.size());
        assert_eq!(<[u8; 32]>::from(hash.finalize()), item.key);
    })
    .await
    .expect("full verification deadline");
}

pub(super) async fn ack(item: &Artifact, router: Channel) {
    assert_eq!(item.write(router, None).await.unwrap(), item.size() as i64);
}
