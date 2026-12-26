//! Exercise the operator CLI with real standard owners and three catalog voters.
use super::*;
use serde_json::{Value, json};
use std::io::{self, Read};
use tokio::net::TcpSocket;
use wire::build::bazel::remote::execution::v2 as api;

fn report(root: &TestRoot, config: &Path, status: i32) -> Value {
    let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    command.env_clear().arg("quorum-capacity").arg(config);
    let (read, write) = io::pipe().unwrap();
    let child = root.start_report(command, write).unwrap();
    let exit = child.wait(START).expect("quorum-capacity deadline");
    assert_eq!(exit.status.code(), Some(status), "{exit:?}");
    if status == 0 {
        assert!(exit.stderr.is_empty(), "{exit:?}");
    } else {
        assert!(
            exit.stderr.contains("lack a complete capacity observation"),
            "{exit:?}"
        );
    }
    let mut data = String::new();
    read.take(4097).read_to_string(&mut data).unwrap();
    assert!(data.len() <= 4096);
    serde_json::from_str(&data).unwrap_or_else(|error| panic!("{error}: {data:?}"))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn quorum_capacity_reports_live_limits_and_a_stopped_owner() {
    const LIMITS: [u64; 3] = [8192, 4096, 16_384];
    const PAYLOAD: &[u8] = b"capacity-smoke";
    let root = TestRoot::new().unwrap();
    let mut owners = LIMITS.map(|limit| {
        let dir = root.store(&format!("capacity-owner-{limit}")).unwrap();
        let mut command = root.owner(&dir, 0);
        command
            .env("FORGE_PREFILL_SOURCE", "1")
            .env("FORGE_MAX_BYTES", limit.to_string());
        root.start(command, START).expect("standard capacity owner")
    });
    let ports = owners.each_ref().map(|owner| owner.ready.address.port());
    let (a, b, c) = tokio::join!(pin(&owners[0]), pin(&owners[1]), pin(&owners[2]));
    let digest = api::Digest {
        hash: format!("{:x}", Sha256::digest(PAYLOAD)),
        size_bytes: PAYLOAD.len() as i64,
    };
    let batch = unary::<_, api::BatchUpdateBlobsResponse>(
        owners[1].ready.address,
        "/build.bazel.remote.execution.v2.ContentAddressableStorage/BatchUpdateBlobs",
        api::BatchUpdateBlobsRequest {
            digest_function: 1,
            requests: vec![api::batch_update_blobs_request::Request {
                digest: Some(digest.clone()),
                data: PAYLOAD.to_vec(),
                ..Default::default()
            }],
            ..Default::default()
        },
    )
    .await
    .unwrap()
    .into_inner();
    let [item] = batch.responses.as_slice() else {
        panic!("one owner write: {batch:?}");
    };
    assert_eq!(item.digest.as_ref(), Some(&digest));
    assert_eq!(item.status.as_ref().map_or(0, |status| status.code), 0);

    // Use the existing three-voter protocol fixture with known accounting,
    // independently of the physical store charges on the real owners.
    let mut lab = start_metadata(&root, ports, [a, b, c], |config| {
        let mut fixture = catalog_fixture(config);
        let usage = [65_535_u64, 16_382, 67_108_860];
        fixture.usage = seal(
            USAGE,
            &usage
                .into_iter()
                .flat_map(u64::to_be_bytes)
                .collect::<Vec<_>>(),
        );
        fixture
    })
    .await;
    let original_config = fs::read(&lab.config).unwrap();
    let full = report(&root, &lab.config, 0);
    assert_eq!(full["schema"], "forge-quorum-capacity-v1");
    assert_eq!(full["state"], "active");
    assert_eq!(full["revision"], 1);
    assert_eq!(full["generation"], 1);
    assert_eq!(full["acks"], 3);
    assert_eq!(full["complete"], true);
    assert!(full["destination"].is_null());
    assert_eq!(
        full["catalog"],
        json!({
            "receipts":{"used":"65535","limit":"65536","remaining":"1"},
            "actions":{"used":"16382","limit":"16384","remaining":"2"},
            "action_bytes":{"used":"67108860","limit":"67108864","remaining":"4"},
            "repairs":null,
        })
    );
    let [group] = full["groups"].as_array().unwrap().as_slice() else {
        panic!("{full}");
    };
    assert_eq!(group["ports"], json!(ports));
    assert_eq!(
        group["quota_headroom"]["bytes"],
        (LIMITS[1] - PAYLOAD.len() as u64).to_string()
    );
    assert!(
        group["filesystem_available_bytes"]["payload"]
            .as_str()
            .unwrap()
            .parse::<u64>()
            .is_ok()
    );
    assert_eq!(
        group["owners"][1]["capacity"]["bytes"]["used"],
        PAYLOAD.len().to_string()
    );

    stop(&mut owners[1]);
    let port = TcpSocket::new_v4().unwrap();
    port.set_reuseaddr(true).unwrap();
    port.bind(SocketAddrV4::new(Ipv4Addr::LOCALHOST, ports[1]).into())
        .unwrap();
    port.set_reuseaddr(false).unwrap();
    let partial = report(&root, &lab.config, 1);
    assert_eq!(partial["complete"], false);
    assert_eq!(partial["catalog"], full["catalog"]);
    assert_eq!(partial["revision"], full["revision"]);
    let group = &partial["groups"][0];
    assert!(group["quota_headroom"].is_null());
    assert!(group["filesystem_available_bytes"].is_null());
    assert_eq!(
        group["owners"][1],
        json!({
            "port": ports[1], "status": "transport_error", "capacity": null,
            "expected_member": format!("{:x}", sha2::digest::Output::<Sha256>::from(b))
        })
    );
    for index in [0, 2] {
        assert_eq!(group["owners"][index]["status"], "ok");
        assert_eq!(
            group["owners"][index]["capacity"]["bytes"]["limit"],
            LIMITS[index].to_string()
        );
    }
    assert_eq!(fs::read(&lab.config).unwrap(), original_config);
    stop(&mut owners[0]);
    stop(&mut owners[2]);
    lab.tasks.shutdown().await;
}
