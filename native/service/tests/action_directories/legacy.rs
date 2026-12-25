//! Exercise the Tree format fence with a real pre-directory binary.
use super::*;
use forge_service::store::inventory::Summary;
use std::{path::PathBuf, process::Command};
use tonic::transport::Endpoint;
use wire::build::bazel::remote::execution::v2::{
    GetCapabilitiesRequest, capabilities_client::CapabilitiesClient,
};

const PIN: &str = "x-forge-static-replica-v1";

fn legacy_binary() -> PathBuf {
    let path = std::env::var_os("FORGE_TEST_LEGACY_OWNER")
        .expect("FORGE_TEST_LEGACY_OWNER must point to a pre-directory forge-service executable");
    let path = std::fs::canonicalize(path).expect("resolve legacy owner executable");
    assert!(
        path.is_file(),
        "expected a regular legacy executable: {path:?}"
    );
    let current = std::fs::canonicalize(env!("CARGO_BIN_EXE_forge-service")).unwrap();
    assert_ne!(path, current, "supply a separately built legacy owner");
    path
}

fn legacy_command(binary: &Path, store: &Path, existing: bool) -> Command {
    let mut cmd = Command::new(binary);
    cmd.env_clear()
        .env("FORGE_MAX_BYTES", MAX_BYTES.to_string())
        .env("FORGE_MAX_OBJECTS", MAX_OBJECTS.to_string())
        .env("FORGE_MAX_PARTS", MAX_PARTS.to_string())
        .arg(store)
        .arg("0");
    if existing {
        cmd.env("FORGE_REQUIRE_EXISTING_STORE", "1");
    }
    cmd
}

async fn owner_pin(service: &Service) -> String {
    let endpoint = Endpoint::from_shared(format!("http://{}", service.ready.address)).unwrap();
    let reply = tokio::time::timeout(rpc::RPC_TIMEOUT, async {
        let channel = endpoint.connect().await.unwrap();
        CapabilitiesClient::new(channel)
            .max_decoding_message_size(4096)
            .get_capabilities(GetCapabilitiesRequest::default())
            .await
            .unwrap()
    })
    .await
    .expect("owner capability pin deadline");
    let headers = reply.metadata().get_all(PIN);
    let mut values = headers.iter();
    let pin = values
        .next()
        .expect("owner pin is required")
        .to_str()
        .unwrap();
    assert!(values.next().is_none(), "repeated owner pin");
    assert_eq!(pin.len(), 64);
    assert!(
        pin.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    );
    assert!(pin.bytes().any(|b| b != b'0'));
    pin.to_owned()
}

#[derive(Debug, PartialEq, Eq)]
struct Snapshot {
    pin: [u8; 32],
    usage: Summary,
    actions: [Vec<u8>; 2],
}

fn snapshot(path: &Path, keys: [&[u8]; 2], blobs: &[&Blob]) -> Snapshot {
    let store = Store::open_existing(path, MAX_BYTES, MAX_OBJECTS, MAX_PARTS).unwrap();
    let usage = store.inventory_summary().unwrap();
    assert_eq!(usage.actions, 2);
    assert_eq!(usage.objects, blobs.len() as u64);
    for blob in blobs {
        let expected = blob.bytes.as_slice();
        let recovered = store
            .get(Sha256::digest(expected).into(), expected.len() as u64)
            .unwrap();
        assert_eq!(recovered.as_deref(), Some(expected), "{}", blob.digest.hash);
    }
    Snapshot {
        pin: store.member_id().unwrap().expect("persisted owner pin"),
        usage,
        actions: keys.map(|input| {
            store
                .get_action(Sha256::digest(input).into(), input.len() as u64)
                .unwrap()
                .expect("acknowledged action missing")
        }),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires a separately built pre-directory forge-service in FORGE_TEST_LEGACY_OWNER"]
async fn legacy_owner_refuses_strict_reopen_after_tree_publication() {
    let binary = legacy_binary();
    let root = TestRoot::new().unwrap();
    let path = root.store("compatibility-owner").unwrap();
    let legacy_input = b"legacy-binary/file-only action";
    let tree_input = b"current-binary/directory action";
    let old_key = digest(legacy_input);
    let tree_key = digest(tree_input);
    let old_output = Blob::new(b"acknowledged by the pre-directory owner\0".to_vec());
    let old_result = ActionResult {
        output_files: vec![OutputFile {
            path: "legacy.bin".into(),
            digest: Some(old_output.digest.clone()),
            ..Default::default()
        }],
        ..Default::default()
    };
    let corpus = Corpus::new();
    let tree = corpus.tree(&corpus.leaf, |_| {});
    let tree_result = corpus.result(&tree);
    let mut tree_blobs = corpus.blobs().to_vec();
    tree_blobs.push(&tree);

    // The first legacy open initializes the volume and assigns the pin.
    // Check that the same binary can strictly reopen it before upgrading.
    let bootstrap = root
        .start(legacy_command(&binary, &path, false), OPEN)
        .unwrap();
    let pin = owner_pin(&bootstrap).await;
    let client = Client::connect(&bootstrap).await.unwrap();
    stop(bootstrap, client).await;

    let legacy = root
        .start(legacy_command(&binary, &path, true), OPEN)
        .unwrap();
    assert_eq!(owner_pin(&legacy).await, pin);
    let client = Client::connect(&legacy).await.unwrap();
    client.put(&[&old_output]).await.unwrap();
    assert_eq!(
        client.update(&old_key, &old_result).await.unwrap(),
        old_result
    );
    let disabled = client.update(&tree_key, &tree_result).await.unwrap_err();
    assert_eq!(disabled.code(), Code::Unimplemented);
    assert_eq!(
        disabled.message(),
        "directory output verification unavailable"
    );
    expect_code(client.action(&tree_key).await, Code::NotFound).unwrap();
    stop(legacy, client).await;

    let (current, client) = owner(&root, &path, true).await;
    assert_eq!(owner_pin(&current).await, pin);
    assert_eq!(client.action(&old_key).await.unwrap(), old_result);
    client.verify(&[&old_output], &[]).await.unwrap();
    client.put(&tree_blobs).await.unwrap();
    assert_eq!(
        client.update(&tree_key, &tree_result).await.unwrap(),
        tree_result
    );
    stop(current, client).await;

    let mut blobs = vec![&old_output];
    blobs.extend(tree_blobs);
    let before = snapshot(&path, [legacy_input, tree_input], &blobs);
    assert_eq!(
        before
            .pin
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>(),
        pin
    );
    let rejection = match root.start(legacy_command(&binary, &path, true), OPEN) {
        Err(rejection) => rejection,
        Ok(_) => panic!("legacy owner announced readiness on a Tree action store"),
    };
    assert!(rejection.cleanup_error.is_none(), "{rejection}");
    assert_eq!(
        rejection.error.to_string(),
        "process exited before readiness",
        "{rejection}"
    );
    let exit = rejection.exit.expect("reaped legacy exit");
    assert_eq!(exit.status.code(), Some(1), "{exit:?}");
    assert!(
        exit.stdout.is_empty(),
        "legacy owner wrote a serving announcement: {exit:?}"
    );
    assert!(
        exit.stderr.contains("inconsistent CAS index or payload"),
        "{exit:?}"
    );
    assert_eq!(snapshot(&path, [legacy_input, tree_input], &blobs), before);

    let (reopened, client) = owner(&root, &path, true).await;
    assert_eq!(owner_pin(&reopened).await, pin);
    assert_eq!(client.action(&old_key).await.unwrap(), old_result);
    assert_eq!(client.action(&tree_key).await.unwrap(), tree_result);
    client.verify(&blobs, &[]).await.unwrap();
    stop(reopened, client).await;
}
