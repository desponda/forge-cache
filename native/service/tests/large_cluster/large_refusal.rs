//! Real two-ack cluster with a seed just over 64 MiB. Use a disposable Linux
//! TMPDIR supporting O_TMPFILE with 768 MiB free. Payloads stream in frames.

use super::*;
use api::action_cache_client::ActionCacheClient;
use prost::Message;
use redb::{Database, ReadableTableMetadata, TableDefinition, TableError};
use std::{fs::OpenOptions, os::unix::fs::FileExt};
use tonic::Status;

const MIB: usize = 1 << 20;
const SIZE: usize = 64 * MIB + 37;
const QUOTA: usize = 96 * MIB;

type Actions = ActionCacheClient<Channel>;

fn start_authority(
    root: &TestRoot,
    dir: &Path,
    spool: &Path,
    ports: [u16; 3],
    existing: bool,
) -> Service {
    let mut command = root.router(dir, 0, &[ports]);
    command
        .env("FORGE_MIRROR_ACKS", "2")
        .env("FORGE_CLUSTER_SPOOL_DIR", spool)
        .env("FORGE_INVENTORY_PORT", "0")
        .env("FORGE_DIRECTORY_OUTPUTS", "1")
        .env(
            "FORGE_REQUIRE_EXISTING_STORE",
            if existing { "1" } else { "0" },
        );
    root.start(command, START)
        .expect("explicit large two-ack authority")
}

fn digest(bytes: &[u8]) -> api::Digest {
    api::Digest {
        hash: format!("{:x}", Sha256::digest(bytes)),
        size_bytes: bytes.len() as i64,
    }
}

fn claimed(tag: &str, size: usize) -> api::Digest {
    api::Digest {
        size_bytes: size as i64,
        ..digest(tag.as_bytes())
    }
}

fn result(files: &[api::Digest]) -> api::ActionResult {
    api::ActionResult {
        output_files: files
            .iter()
            .enumerate()
            .map(|(i, digest)| api::OutputFile {
                path: format!("file-{i}"),
                digest: Some(digest.clone()),
                ..Default::default()
            })
            .collect(),
        ..Default::default()
    }
}

fn directory(tree: api::Digest) -> api::ActionResult {
    api::ActionResult {
        output_directories: vec![api::OutputDirectory {
            path: "tree".into(),
            tree_digest: Some(tree),
            ..Default::default()
        }],
        ..Default::default()
    }
}

async fn absent(actions: &mut Actions, key: &api::Digest) {
    let error = actions
        .get_action_result(request(
            api::GetActionResultRequest {
                action_digest: Some(key.clone()),
                digest_function: 1,
                ..Default::default()
            },
            None,
        ))
        .await
        .expect_err("refused action returned a result");
    assert_eq!(error.code(), Code::NotFound, "{error}");
}

async fn refuse(
    actions: &mut Actions,
    key: &api::Digest,
    result: &api::ActionResult,
    code: Code,
    diagnostic: Option<&str>,
) {
    let error = actions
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
        .expect_err("invalid or incomplete action published");
    assert_eq!(error.code(), code, "{error}");
    if let Some(message) = diagnostic {
        assert_eq!(error.message(), message);
    }
    absent(actions, key).await;
}

async fn attempts(authority: &Service) -> [u64; 3] {
    let body = http::scrape_while_busy(authority.ready.inventory.unwrap()).await;
    std::array::from_fn(|peer| {
        counter(
            &body,
            &format!("forge_mirror_read_attempts_total{{group=\"0\",peer=\"{peer}\"}}"),
        )
    })
}

async fn upload(channel: Channel, pin: Option<&Pin>, name: &str) -> Result<i64, Status> {
    Ok(Streams::new(channel)
        .write(request(upload_frames(name.to_owned(), SIZE), pin))
        .await?
        .into_inner()
        .committed_size)
}

async fn check_nested_file_limit(authority: &Service, channel: Channel, actions: &mut Actions) {
    let tree = api::Tree {
        root: Some(api::Directory {
            files: vec![api::FileNode {
                name: "too-large".into(),
                digest: Some(claimed("nested file", MAX_SIZE + 1)),
                ..Default::default()
            }],
            ..Default::default()
        }),
        ..Default::default()
    }
    .encode_to_vec();
    let descriptor = digest(&tree);
    let name = format!(
        "uploads/refusal-tree/blobs/{}/{}",
        descriptor.hash, descriptor.size_bytes
    );
    let reply = Streams::new(channel)
        .write(request(
            tokio_stream::iter([WriteRequest {
                resource_name: name,
                data: tree,
                finish_write: true,
                ..Default::default()
            }]),
            None,
        ))
        .await
        .expect("exact descriptor is available on all pins")
        .into_inner();
    assert_eq!(reply.committed_size, descriptor.size_bytes);
    let before = attempts(authority).await;
    refuse(
        actions,
        &digest(b"oversized-tree-file"),
        &directory(descriptor),
        Code::ResourceExhausted,
        Some("directory result exceeds closure limits"),
    )
    .await;
    let after = attempts(authority).await;
    assert_eq!(
        after,
        before.map(|n| n + 1),
        "only the descriptor may reach the owners"
    );
}

fn damage_first_payload_byte(dir: &Path) {
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(dir.join("payload.v1.seg"))
        .unwrap();
    let mut expected = [0];
    fill(0, &mut expected);
    let mut actual = [0];
    file.read_exact_at(&mut actual, 0).unwrap();
    assert_eq!(
        actual, expected,
        "artifact must be the first segment payload"
    );
    file.write_all_at(&[actual[0] ^ 1], 0).unwrap();
    file.sync_data().unwrap();
}

async fn check_damage(channel: Channel, pin: &Pin, blob: &str) {
    let error = Streams::new(channel)
        .read(request(
            super::ReadRequest {
                resource_name: blob.to_owned(),
                read_offset: SIZE as i64 - 1,
                read_limit: 1,
            },
            Some(pin),
        ))
        .await
        .expect_err("damaged copy returned successful headers for a tail read");
    assert_eq!(error.code(), Code::DataLoss, "{error}");
}

fn no_stored_actions(authority: &Path) {
    type Key = [u8; 32];
    const ACTIONS: TableDefinition<(&Key, u64), (&Key, &[u8])> = TableDefinition::new("actions");
    let db = Database::open(authority.join("index.v1.redb")).unwrap();
    let tx = db.begin_read().unwrap();
    match tx.open_table(ACTIONS) {
        Ok(table) => assert_eq!(
            table.len().unwrap(),
            0,
            "a refused update wrote an action row"
        ),
        Err(TableError::TableDoesNotExist(_)) => (),
        Err(error) => panic!("read stopped fixture action index: {error}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires an isolated Linux volume for three large replicas and scratch"]
async fn large_actions_refuse_invalid_or_incomplete_dependencies() {
    timeout(Duration::from_secs(240), exercise())
        .await
        .expect("large action refusal trial deadline");
}

async fn exercise() {
    let root = TestRoot::new().unwrap();
    let space = rustix::fs::statvfs(root.path()).expect("measure disposable volume");
    assert!(
        space.f_bavail.saturating_mul(space.f_frsize) >= 768 << 20,
        "insufficient fixture scratch"
    );
    let dir = root.store("authority").unwrap();
    let spool = root.store("scratch").unwrap().canonicalize().unwrap();
    let dirs = ["first", "second", "third"].map(|name| root.store(name).unwrap());
    let [lost] = reserve().expect("reserve the quota-limited owner port");
    let first = owner(&root, &dirs[0], 0, QUOTA, false);
    let second = owner(&root, &dirs[1], 0, QUOTA, false);
    let third = owner(&root, &dirs[2], release(lost), 64 << 10, false);
    let ports = [&first, &second, &third].map(|peer| peer.ready.address.port());
    let third_channel = connect(third.ready.address).await;
    let pin = owner_pin(third_channel.clone(), None).await;
    let authority = start_authority(&root, &dir, &spool, ports, false);
    let membership =
        || ["placement.v1", "members.v1"].map(|name| fs::read(dir.join(name)).unwrap());
    let initial = membership();
    let channel = connect(authority.ready.address).await;
    check_router_limit(channel.clone()).await;
    let mut actions = Actions::new(channel.clone()).max_decoding_message_size(4096);

    let maximum = claimed("maximum file", MAX_SIZE);
    let mut logs = result(std::slice::from_ref(&maximum));
    logs.stdout_digest = Some(maximum.clone());
    for (label, bad, code, reason) in [
        (
            "file limit",
            result(&[claimed("over maximum", MAX_SIZE + 1)]),
            Code::FailedPrecondition,
            "missing or unsupported action output",
        ),
        (
            "closure limit",
            result(&[maximum, claimed("sidecar", 64 * MIB + 1)]),
            Code::FailedPrecondition,
            "missing or unsupported action output",
        ),
        (
            "log limit",
            logs,
            Code::FailedPrecondition,
            "missing or unsupported action output",
        ),
        (
            "Tree descriptor limit",
            directory(claimed("oversized descriptor", MIB + 1)),
            Code::ResourceExhausted,
            "directory result exceeds closure limits",
        ),
    ] {
        let before = attempts(&authority).await;
        refuse(
            &mut actions,
            &digest(label.as_bytes()),
            &bad,
            code,
            Some(reason),
        )
        .await;
        assert_eq!(
            attempts(&authority).await,
            before,
            "{label} reached an owner"
        );
    }

    let artifact = large_digest(SIZE);
    let blob = format!("blobs/{}/{}", artifact.hash, artifact.size_bytes);
    let name = format!("uploads/refusal-artifact/{blob}");
    let action = result(std::slice::from_ref(&artifact));
    let missing = digest(b"missing large artifact");
    let unacknowledged = digest(b"only two unacknowledged copies");
    let degraded = digest(b"acknowledged two copies");
    let damaged = digest(b"damaged third large copy");
    let before = attempts(&authority).await;
    refuse(
        &mut actions,
        &missing,
        &action,
        Code::FailedPrecondition,
        Some("missing or unsupported action output"),
    )
    .await;
    assert_eq!(
        attempts(&authority).await,
        [before[0] + 1, before[1], before[2]]
    );

    let error = upload(channel.clone(), None, &name)
        .await
        .expect_err("quota-refused write acknowledged");
    assert_eq!(error.code(), Code::ResourceExhausted, "{error}");
    assert_eq!(error.message(), "cache full");
    check_presence(third_channel, Some(&pin), &artifact, false).await;
    for survivor in [&first, &second] {
        let direct = connect(survivor.ready.address).await;
        let survivor_pin = owner_pin(direct.clone(), None).await;
        let mut stream = Streams::new(direct).max_decoding_message_size(READ_FRAME + 16);
        check_status(&mut stream, Some(&survivor_pin), &name, Some(SIZE as i64)).await;
        read_exact(&mut stream, Some(&survivor_pin), &blob, SIZE - 1, 1, SIZE).await;
    }
    stop(third);
    let mut streams = Streams::new(channel.clone());
    check_status(&mut streams, None, &name, None).await;
    let before = attempts(&authority).await;
    refuse(
        &mut actions,
        &unacknowledged,
        &action,
        Code::Unavailable,
        None,
    )
    .await;
    assert_eq!(attempts(&authority).await, before.map(|n| n + 1));

    // A successful two-owner upload is still insufficient to publish
    // the action. The status probe distinguishes it from the quota failure.
    assert_eq!(
        upload(channel.clone(), None, &name).await.unwrap(),
        SIZE as i64
    );
    check_status(&mut streams, None, &name, Some(SIZE as i64)).await;
    let before = attempts(&authority).await;
    refuse(&mut actions, &degraded, &action, Code::Unavailable, None).await;
    assert_eq!(attempts(&authority).await, before.map(|n| n + 1));
    drop((channel, streams, actions));
    stop(authority);

    // Reopen the original third volume with room, seed it directly, then
    // confirm that previously refused action keys are absent even with all
    // their bytes available. The artifact remains its first payload.
    let third = owner(&root, &dirs[2], ports[2], QUOTA, true);
    let direct = connect(third.ready.address).await;
    owner_pin(direct.clone(), Some(&pin)).await;
    assert_eq!(
        upload(direct, Some(&pin), &name).await.unwrap(),
        SIZE as i64
    );
    let authority = start_authority(&root, &dir, &spool, ports, true);
    assert_eq!(membership(), initial);
    let channel = connect(authority.ready.address).await;
    let mut actions = Actions::new(channel.clone()).max_decoding_message_size(4096);
    check_status(
        &mut Streams::new(channel.clone()),
        None,
        &name,
        Some(SIZE as i64),
    )
    .await;
    for key in [&missing, &unacknowledged, &degraded] {
        absent(&mut actions, key).await;
    }
    check_nested_file_limit(&authority, channel.clone(), &mut actions).await;

    stop(third);
    damage_first_payload_byte(&dirs[2]);
    let third = owner(&root, &dirs[2], ports[2], QUOTA, true);
    let direct = connect(third.ready.address).await;
    owner_pin(direct.clone(), Some(&pin)).await;
    check_damage(direct, &pin, &blob).await;
    let before = attempts(&authority).await;
    refuse(&mut actions, &damaged, &action, Code::DataLoss, None).await;
    assert_eq!(attempts(&authority).await, before.map(|n| n + 1));
    drop((channel, actions));
    stop(authority);
    no_stored_actions(&dir);
    assert_empty_spool(&spool);
    assert_eq!(membership(), initial);
    [first, second, third].into_iter().for_each(stop);
}
