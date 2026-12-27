//! Route large action hits through fresh owner proofs and fetch Tree descriptors as bytes.
use super::{
    Channel, Code, DEFAULT_SIZE, Pin, READ_FRAME, ReadRequest, START, Service, Sha256, Streams,
    TestRoot, WriteRequest, api, assert_empty_spool, connect, fill, large_digest, owner_pin,
    read_exact, request, stop, timeout, upload_frames,
};
use crate::restart_ports::{release, reserve};
use api::action_cache_client::ActionCacheClient;
use prost::Message as _;
use sha2::Digest as _;
use std::{fs::OpenOptions, os::unix::fs::FileExt, path::Path, process::Command, time::Duration};
use tonic::{Response, Status};

type Actions = ActionCacheClient<Channel>;

fn start_owner(root: &TestRoot, dir: &Path, port: u16, verify: bool, strict: bool) -> Service {
    let mut command = root.owner(dir, port);
    command
        .env("TOKIO_WORKER_THREADS", "2")
        .env("FORGE_LARGE_BLOBS", "1")
        .env("FORGE_LOCAL_VERIFY", if verify { "1" } else { "0" })
        .env(
            "FORGE_REQUIRE_EXISTING_STORE",
            if strict { "1" } else { "0" },
        )
        .env("FORGE_MAX_BYTES", (64 << 20).to_string())
        .env("FORGE_MAX_PARTS", "8192");
    root.start(command, START)
        .expect("start dedicated large owner")
}

fn authority(
    root: &TestRoot,
    dir: &Path,
    spool: &Path,
    port: u16,
    ports: [u16; 3],
    strict: bool,
) -> Command {
    let mut command = root.router(dir, port, &[ports]);
    command
        .env("TOKIO_WORKER_THREADS", "2")
        .env("FORGE_CLUSTER_SPOOL_DIR", spool)
        .env("FORGE_LOCAL_VERIFY", "1")
        .env("FORGE_FRONTEND_RAM_BYTES", (32 << 20).to_string())
        .env("FORGE_INVENTORY_PORT", "0")
        .env("FORGE_MIRROR_ACKS", "3")
        .env("FORGE_DIRECTORY_OUTPUTS", "1")
        .env(
            "FORGE_REQUIRE_EXISTING_STORE",
            if strict { "1" } else { "0" },
        );
    command
}

async fn clients(router: &Service) -> (Actions, Streams) {
    let channel = connect(router.ready.address).await;
    (
        Actions::new(channel.clone()).max_decoding_message_size(4096),
        Streams::new(channel).max_decoding_message_size(READ_FRAME + 16),
    )
}

async fn wait_for_all_copies(router: &Service, digest: &api::Digest) {
    let channel = connect(router.ready.address).await;
    let mut cas =
        api::content_addressable_storage_client::ContentAddressableStorageClient::new(channel);
    timeout(START, async {
        loop {
            let reply = cas
                .find_missing_blobs(request(
                    api::FindMissingBlobsRequest {
                        blob_digests: vec![digest.clone()],
                        digest_function: 1,
                        ..Default::default()
                    },
                    None,
                ))
                .await;
            match reply {
                Ok(reply) => {
                    assert!(reply.into_inner().missing_blob_digests.is_empty());
                    return;
                }
                Err(error)
                    if matches!(error.code(), Code::Unavailable | Code::DeadlineExceeded) =>
                {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                Err(error) => panic!("strict presence failed after owner rejoin: {error}"),
            }
        }
    })
    .await
    .expect("all three pinned copies ready after owner rejoin");
}

fn digest(bytes: &[u8]) -> api::Digest {
    api::Digest {
        hash: format!("{:x}", Sha256::digest(bytes)),
        size_bytes: bytes.len() as i64,
    }
}

fn tree(leaf: &api::Digest) -> Vec<u8> {
    let child = api::Directory {
        files: vec![api::FileNode {
            name: "artifact.bin".into(),
            digest: Some(leaf.clone()),
            ..Default::default()
        }],
        ..Default::default()
    };
    api::Tree {
        root: Some(api::Directory {
            directories: vec![api::DirectoryNode {
                name: "nested".into(),
                digest: Some(digest(&child.encode_to_vec())),
            }],
            ..Default::default()
        }),
        children: vec![child],
    }
    .encode_to_vec()
}

async fn publish(
    client: &mut Actions,
    key: &api::Digest,
    result: &api::ActionResult,
) -> Result<api::ActionResult, Status> {
    client
        .update_action_result(request(
            api::UpdateActionResultRequest {
                action_digest: Some(key.clone()),
                action_result: Some(result.clone()),
                digest_function: 1,
                ..Default::default()
            },
            None,
        ))
        .await
        .map(Response::into_inner)
}

async fn get(client: &mut Actions, key: &api::Digest) -> Result<api::ActionResult, Status> {
    client
        .get_action_result(request(
            api::GetActionResultRequest {
                action_digest: Some(key.clone()),
                digest_function: 1,
                ..Default::default()
            },
            None,
        ))
        .await
        .map(Response::into_inner)
}

fn flip_byte(dir: &Path, end: usize, offset: usize, from: u8) {
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(dir.join("payload.v1.seg"))
        .unwrap();
    assert_eq!(file.metadata().unwrap().len(), end as u64);
    let mut original = [0];
    file.read_exact_at(&mut original, offset as u64).unwrap();
    assert_eq!(original, [from], "unexpected fixture byte at {offset}");
    file.write_all_at(&[from ^ 1], offset as u64).unwrap();
    file.sync_data().unwrap();
}

async fn direct(owner: &Service) -> (Streams, Pin) {
    let channel = connect(owner.ready.address).await;
    let pin = owner_pin(channel.clone(), None).await;
    let stream = Streams::new(channel).max_decoding_message_size(READ_FRAME + 16);
    (stream, pin)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn large_action_hits_recheck_pinned_files_and_tree_leaves() {
    timeout(Duration::from_secs(110), exercise())
        .await
        .expect("large owner-local action fixture deadline");
}

async fn exercise() {
    let root = TestRoot::new().unwrap();
    let dir = root.store("authority").unwrap();
    let spool = root.store("spool").unwrap().canonicalize().unwrap();
    let dirs = [0, 1, 2].map(|slot| root.store(&format!("owner-{slot}")).unwrap());
    let [a_port, c_port, router_port] = reserve::<3>().expect("reserve outage and restart ports");
    let a = start_owner(&root, &dirs[0], release(a_port), true, false);
    let b = start_owner(&root, &dirs[1], 0, true, false);
    let c = start_owner(&root, &dirs[2], release(c_port), false, false);
    let ports = [&a, &b, &c].map(|owner| owner.ready.address.port());
    let pin_c = owner_pin(connect(c.ready.address).await, None).await;

    let refused = root.store("refused-authority").unwrap();
    let rejected = root.start(authority(&root, &refused, &spool, 0, ports, false), START);
    let Err(error) = rejected else {
        panic!("fresh authority enrolled a reachable owner without ContentVerifier");
    };
    assert!(error.cleanup_error.is_none(), "{error}");
    let exit = error
        .exit
        .expect("unsupported profile must refuse readiness");
    assert_eq!(exit.status.code(), Some(1), "{exit:?}");
    assert!(exit.stdout.is_empty(), "{exit:?}");
    stop(c);
    let c = start_owner(&root, &dirs[2], ports[2], true, true);
    owner_pin(connect(c.ready.address).await, Some(&pin_c)).await;

    let router = root
        .start(
            authority(&root, &dir, &spool, release(router_port), ports, false),
            START,
        )
        .expect("start opt-in large authority with three supporting owners");
    let port = router.ready.address.port();
    let (mut actions, mut routed) = clients(&router).await;

    // Upload the leaf first. Its distinct CDC chunks and the small Tree
    // descriptor occupy a known contiguous span in these disposable stores.
    let leaf = large_digest(DEFAULT_SIZE);
    let blob = format!("blobs/{}/{}", leaf.hash, leaf.size_bytes);
    let upload = format!("uploads/local-hit/{blob}");
    let reply = routed
        .write(request(upload_frames(upload, DEFAULT_SIZE), None))
        .await
        .expect("strict large upload");
    assert_eq!(reply.into_inner().committed_size, leaf.size_bytes);
    let descriptor = tree(&leaf);
    let tree_digest = digest(&descriptor);
    let reply = routed
        .write(request(
            tokio_stream::iter([WriteRequest {
                resource_name: format!(
                    "uploads/local-tree/blobs/{}/{}",
                    tree_digest.hash, tree_digest.size_bytes
                ),
                write_offset: 0,
                finish_write: true,
                data: descriptor.clone(),
            }]),
            None,
        ))
        .await
        .expect("strict descriptor upload");
    assert_eq!(reply.into_inner().committed_size, tree_digest.size_bytes);
    let segment_end = DEFAULT_SIZE + descriptor.len();
    let descriptor_last = *descriptor.last().unwrap();

    let file_key = digest(b"large local file action");
    let tree_key = digest(b"large local nested output action");
    let small_key = digest(b"large profile small file action");
    let mut file = api::ActionResult {
        output_files: vec![api::OutputFile {
            path: "artifact.bin".into(),
            digest: Some(leaf.clone()),
            ..Default::default()
        }],
        ..Default::default()
    };
    // Use the exact same small CAS bytes as a Tree descriptor and as an
    // ordinary file. Only the descriptor requires a streaming fetch on Get.
    let small = api::ActionResult {
        output_files: vec![api::OutputFile {
            path: "descriptor.bin".into(),
            digest: Some(tree_digest.clone()),
            ..Default::default()
        }],
        ..Default::default()
    };
    let mut tree = api::ActionResult {
        output_directories: vec![api::OutputDirectory {
            path: "tree".into(),
            tree_digest: Some(tree_digest.clone()),
            ..Default::default()
        }],
        ..Default::default()
    };
    for (key, result) in [(&file_key, &file), (&tree_key, &tree), (&small_key, &small)] {
        assert_eq!(&publish(&mut actions, key, result).await.unwrap(), result);
        assert_eq!(&get(&mut actions, key).await.unwrap(), result);
    }

    // Strict reopen can serve recorded actions with one enrolled member
    // disconnected. It must still prove the dependencies on a live member.
    drop((actions, routed));
    stop(c);
    stop(router);
    let router = root
        .start(authority(&root, &dir, &spool, port, ports, true), START)
        .expect("reopen the large authority with one owner disconnected");
    let (mut actions, mut routed) = clients(&router).await;
    assert_eq!(get(&mut actions, &file_key).await.unwrap(), file);
    assert_eq!(get(&mut actions, &tree_key).await.unwrap(), tree);

    // A member can lose verifier support after enrollment. Strict presence
    // establishes reconnection through the router before testing mixed calls.
    let c = start_owner(&root, &dirs[2], ports[2], false, true);
    owner_pin(connect(c.ready.address).await, Some(&pin_c)).await;
    wait_for_all_copies(&router, &leaf).await;
    file.exit_code = 7;
    tree.exit_code = 8;
    for (key, result) in [(&file_key, &file), (&tree_key, &tree)] {
        // C cannot confirm dependencies via ContentVerifier. Publication
        // still uses actual bytes from all three, including the Tree leaves.
        assert_eq!(&publish(&mut actions, key, result).await.unwrap(), result);
        assert_eq!(&get(&mut actions, key).await.unwrap(), result);
    }
    let (mut direct_b, pin_b) = direct(&b).await;
    read_exact(&mut direct_b, Some(&pin_b), &blob, 3, 29, DEFAULT_SIZE).await;

    // Warm the exact CAS bytes shared by a small file and a Tree. Later
    // verification must reject corruption even while RAM can serve them.
    let inventory = router.ready.inventory.unwrap();
    const HITS: &str = "forge_cache_frontend_ram_hits_total";
    let before = super::counter(&super::http::scrape_while_busy(inventory).await, HITS);
    for _ in 0..2 {
        let mut response = routed
            .read(request(
                ReadRequest {
                    resource_name: format!("blobs/{}/{}", tree_digest.hash, tree_digest.size_bytes),
                    read_offset: 0,
                    read_limit: 0,
                },
                None,
            ))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(response.message().await.unwrap().unwrap().data, descriptor);
        assert!(response.message().await.unwrap().is_none());
    }
    let after = super::counter(&super::http::scrape_while_busy(inventory).await, HITS);
    assert!(after > before, "the small dependency must be resident");

    let leaf_last = DEFAULT_SIZE - 1;
    let mut byte = [0];
    fill(leaf_last, &mut byte);
    let leaf_byte = byte[0];
    flip_byte(&dirs[0], segment_end, leaf_last, leaf_byte);
    // Cover a full primary rotation with A corrupt, B verifiable, C opted
    // out. No request can treat a corrupt copy as evidence for publication.
    for _ in 0..3 {
        assert_eq!(get(&mut actions, &file_key).await.unwrap(), file);
    }
    let mut replacement = file.clone();
    replacement.exit_code = 17;
    let failed = publish(&mut actions, &file_key, &replacement)
        .await
        .unwrap_err();
    assert_eq!(failed.code(), Code::DataLoss, "{failed}");

    flip_byte(&dirs[1], segment_end, segment_end - 1, descriptor_last);
    stop(a);
    // B can verify the leaf, but only opted-out C can now supply the Tree
    // descriptor. Both are required for the nested result.
    assert_eq!(get(&mut actions, &file_key).await.unwrap(), file);
    assert_eq!(get(&mut actions, &tree_key).await.unwrap(), tree);
    let failed = get(&mut actions, &small_key).await.unwrap_err();
    assert_eq!(failed.code(), Code::DataLoss, "{failed}");
    flip_byte(&dirs[2], segment_end, segment_end - 1, descriptor_last);
    let failed = get(&mut actions, &tree_key).await.unwrap_err();
    assert_eq!(failed.code(), Code::DataLoss, "{failed}");
    assert_eq!(get(&mut actions, &file_key).await.unwrap(), file);
    flip_byte(&dirs[2], segment_end, segment_end - 1, descriptor_last ^ 1);
    assert_eq!(get(&mut actions, &tree_key).await.unwrap(), tree);

    // The last verifier has damaged bytes. C still has the complete leaf,
    // but an unsupported verifier cannot substitute a streaming proof.
    flip_byte(&dirs[1], segment_end, leaf_last, leaf_byte);
    for key in [&file_key, &tree_key] {
        let failed = get(&mut actions, key).await.expect_err("stale action hit");
        assert_eq!(failed.code(), Code::DataLoss, "{failed}");
    }
    let failed = direct_b
        .read(request(
            ReadRequest {
                resource_name: blob.clone(),
                read_offset: 3,
                read_limit: 29,
            },
            Some(&pin_b),
        ))
        .await
        .expect_err("a fresh range cannot conceal far-end corruption");
    assert_eq!(failed.code(), Code::DataLoss, "{failed}");
    let (mut direct_c, current_pin) = direct(&c).await;
    assert_eq!(current_pin, pin_c);
    read_exact(&mut direct_c, Some(&pin_c), &blob, 0, 0, DEFAULT_SIZE).await;
    read_exact(&mut routed, None, &blob, leaf_last - 17, 18, DEFAULT_SIZE).await;

    drop((actions, routed, direct_b, direct_c));
    stop(router);
    stop(b);
    stop(c);
    assert_empty_spool(&spool);
}
