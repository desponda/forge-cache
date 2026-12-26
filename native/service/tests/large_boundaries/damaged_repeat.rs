//! A committed manifest or an earlier successful repeat cannot authenticate a
//! later duplicate. Exercise the real large-owner ByteStream service against
//! a same-size wrong digest and a damaged committed extent.
//! Register from the integration crate root with
//! `#[path = "large_boundaries/damaged_repeat.rs"] mod damaged_repeat;`.

use super::*;
use forge_service::store::{STORE_SEGMENT_FILE, Store};
use std::{fs::OpenOptions, os::unix::fs::FileExt};
use wire::build::bazel::remote::execution::v2 as api;

const QUOTA: u64 = 32 << 20;
const OBJECT_LIMIT: u64 = 65_536;
const PART_LIMIT: u64 = 262_144;
const BYTE: u8 = 7;
const ACTION: &[u8] = b"independent action for the large repeat fixture";

async fn rejected_write(client: &mut Client, name: String, wrong_digest: bool) -> tonic::Status {
    let input = frames(name, LARGE, BYTE).map(move |mut frame| {
        if wrong_digest && frame.finish_write {
            *frame.data.last_mut().unwrap() ^= 1;
        }
        frame
    });
    timeout(RPC, client.write(request(tokio_stream::iter(input))))
        .await
        .expect("repeat write deadline")
        .expect_err("unverified repeat was acknowledged")
}

fn open(dir: &Path) -> Store {
    Store::open_large(dir, QUOTA, OBJECT_LIMIT, PART_LIMIT, true).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn damaged_repeat_refuses_wrong_input_and_damaged_stored_chunks() {
    let root = TestRoot::new().unwrap();
    let dir = root.store("damaged-repeat").unwrap();
    let segment = dir.join(STORE_SEGMENT_FILE);
    let resource = blob(LARGE, BYTE);
    let upload_name = |attempt: &str| format!("uploads/{attempt}/{resource}");
    let result = api::ActionResult {
        exit_code: 17,
        ..Default::default()
    };
    let action_hash = Sha256::digest(ACTION);
    let action_digest = api::Digest {
        hash: format!("{action_hash:x}"),
        size_bytes: ACTION.len() as i64,
    };
    let action_key = <[u8; 32]>::from(action_hash);

    let (service, _) = owner(&root, &dir, false, QUOTA);
    let addr = service.ready.address.into();
    let mut streams = connect(addr).await;
    upload(&mut streams, upload_name("seed"), LARGE, BYTE).await;
    let mut actions = timeout(
        START,
        api::action_cache_client::ActionCacheClient::connect(format!("http://{addr}")),
    )
    .await
    .unwrap()
    .unwrap();
    let stored = timeout(
        RPC,
        actions.update_action_result(request(api::UpdateActionResultRequest {
            action_digest: Some(action_digest),
            action_result: Some(result.clone()),
            ..Default::default()
        })),
    )
    .await
    .unwrap()
    .unwrap()
    .into_inner();
    assert_eq!(stored, result);
    drop((streams, actions));
    stop(service);

    let clean_segment = fs::read(&segment).unwrap();
    assert_eq!(clean_segment.len(), (256 << 10) + 1);
    assert!(clean_segment.iter().all(|&byte| byte == BYTE));
    let store = open(&dir);
    let before = store.inventory_summary().unwrap();
    assert_eq!(
        (before.objects, before.actions, before.tail_bytes),
        (1, 1, 0)
    );
    assert_eq!(before.committed_end, clean_segment.len() as u64);
    let before_action = store
        .get_action(action_key, ACTION.len() as u64)
        .unwrap()
        .unwrap();
    assert_eq!(before.action_bytes, before_action.len() as u64);
    assert!(before.action_bytes > 0);
    let pin = store.member_id().unwrap().unwrap();
    drop(store);

    let (service, _) = owner(&root, &dir, true, QUOTA);
    let mut streams = connect(service.ready.address.into()).await;
    // Warm both the payload read path and successful repeat handling.
    verify(&mut streams, &resource, LARGE, BYTE).await;
    upload(&mut streams, upload_name("intact-repeat"), LARGE, BYTE).await;
    let wrong = rejected_write(&mut streams, upload_name("wrong-input"), true).await;
    assert_eq!(wrong.code(), Code::InvalidArgument);
    assert_eq!(wrong.message(), "invalid blob");
    assert_eq!(fs::read(&segment).unwrap(), clean_segment);
    verify(&mut streams, &resource, LARGE, BYTE).await;

    // The only changed byte is the final one-byte extent. The owner is
    // idle, and the upload below carries the original bytes and digest.
    let mut damaged_segment = clean_segment;
    let last = damaged_segment.len() - 1;
    damaged_segment[last] ^= 1;
    let payload = OpenOptions::new().write(true).open(&segment).unwrap();
    payload
        .write_all_at(&damaged_segment[last..], last as u64)
        .unwrap();
    payload.sync_data().unwrap();
    drop(payload);
    assert_eq!(fs::read(&segment).unwrap(), damaged_segment);

    let corrupt = rejected_write(&mut streams, upload_name("after-damage"), false).await;
    assert_eq!(corrupt.code(), Code::DataLoss);
    assert_eq!(corrupt.message(), "corrupt blob");
    assert_eq!(fs::read(&segment).unwrap(), damaged_segment);
    // QueryWriteStatus only witnesses the original immutable manifest.
    query(&mut streams, &upload_name("seed"), Some(LARGE)).await;
    drop(streams);
    stop(service);

    let store = open(&dir);
    assert_eq!(store.member_id().unwrap(), Some(pin));
    assert_eq!(store.inventory_summary().unwrap(), before);
    assert_eq!(
        store.get_action(action_key, ACTION.len() as u64).unwrap(),
        Some(before_action),
    );
    assert_eq!(fs::read(&segment).unwrap(), damaged_segment);
}
