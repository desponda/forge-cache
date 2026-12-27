//! Exercise live capacity across genuine large owners and the public REAPI.

use super::*;
use crate::restart_ports::{release, reserve};
use sha2::{Digest, Sha256};
use std::{io::Read as _, process::Command};

pub(super) const WEIGHT: u16 = 2;
const QUOTA: usize = 96 << 20;
const GROWTH: Duration = Duration::from_secs(90);
type Actions = api::action_cache_client::ActionCacheClient<Channel>;

struct Object {
    digest: api::Digest,
    blob: String,
    upload: String,
}

impl Object {
    fn size(&self) -> usize {
        usize::try_from(self.digest.size_bytes).unwrap()
    }

    async fn write(&self, client: &mut Streams) -> Result<i64, tonic::Status> {
        timeout(
            RPC,
            client.write(request(
                upload_frames(self.upload.clone(), self.size()),
                None,
            )),
        )
        .await
        .expect("routed upload deadline")
        .map(|reply| reply.into_inner().committed_size)
    }

    async fn check(&self, channel: Channel, pin: Option<&Pin>, present: bool) {
        if present {
            check_copy(channel, pin, &self.digest, &self.blob, &self.upload).await;
        } else {
            check_presence(channel.clone(), pin, &self.digest, false).await;
            check_status(&mut Streams::new(channel), pin, &self.upload, None).await;
        }
    }
}

fn objects() -> [Object; 3] {
    let before = oracle::Placement::initial(1).unwrap();
    let after = before.append(WEIGHT).unwrap();
    let mut prefix = Sha256::new();
    let mut frame = [0; WRITE_FRAME];
    for offset in (0..BOUNDARY).step_by(WRITE_FRAME) {
        fill(offset, &mut frame);
        prefix.update(frame.as_slice());
    }

    // Distinct large digests with a shared deterministic prefix. Select
    // roles by the independent placement oracle, never by the router's report.
    let candidates = (37..=128).map(|tail| {
        fill(BOUNDARY, &mut frame[..tail]);
        let key: [u8; 32] = prefix
            .clone()
            .chain_update(&frame[..tail])
            .finalize()
            .into();
        assert_eq!(before.route(&key), 0);
        let size = BOUNDARY + tail;
        let digest = api::Digest {
            hash: key.iter().map(|byte| format!("{byte:02x}")).collect(),
            size_bytes: size as i64,
        };
        let blob = format!("blobs/{}/{size}", digest.hash);
        let upload = format!("uploads/large-growth/{blob}");
        (
            after.route(&key),
            Object {
                digest,
                blob,
                upload,
            },
        )
    });
    let (stationary, moving): (Vec<_>, Vec<_>) = candidates.partition(|(group, _)| *group == 0);
    let stationary = stationary.into_iter().next().expect("stationary digest").1;
    let mut moving = moving.into_iter().map(|(group, blob)| {
        assert_eq!(group, 1);
        blob
    });
    [
        stationary,
        moving.next().expect("moving seed digest"),
        moving.next().expect("moving foreground digest"),
    ]
}

pub(super) fn overlap_digests() -> [api::Digest; 3] {
    let [stationary, first, second] = objects().map(|row| row.digest);
    // Both moving objects exceed the ordinary envelope. The foreground
    // insertion must sort strictly behind the already consumed cursor.
    let [early, late] = if first.hash < second.hash {
        [second, first]
    } else {
        [first, second]
    };
    assert!(late.hash < early.hash);
    [early, late, stationary]
}

fn start_owner(root: &TestRoot, dir: &Path, port: u16, reopen: bool) -> Service {
    let mut command = root.owner(dir, port);
    command
        .env("FORGE_LARGE_BLOBS", "1")
        .env("FORGE_LARGE_INVENTORY", "1")
        .env("FORGE_MAX_BYTES", QUOTA.to_string())
        .env(
            "FORGE_REQUIRE_EXISTING_STORE",
            if reopen { "1" } else { "0" },
        );
    root.start(command, START).expect("start growth owner")
}

fn start_router(
    root: &TestRoot,
    dir: &Path,
    spool: &Path,
    port: u16,
    groups: &[[u16; 3]],
    reopen: bool,
) -> Service {
    let mut command = root.router(dir, port, groups);
    command
        .env("FORGE_MIRROR_ACKS", "3")
        .env("FORGE_CLUSTER_SPOOL_DIR", spool)
        .env(
            "FORGE_REQUIRE_EXISTING_STORE",
            if reopen { "1" } else { "0" },
        );
    root.start(command, START)
        .expect("start large growth authority")
}

async fn append(root: &TestRoot, dir: &Path, ports: [u16; 3]) {
    let [a, b, c] = ports;
    let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    command
        .env_clear()
        .arg("grow-live")
        .arg(dir)
        .arg("1")
        .arg(WEIGHT.to_string())
        .arg(format!("{a},{b},{c}"));
    let (reader, writer) = std::io::pipe().unwrap();
    let child = root.start_report(command, writer).expect("start grow-live");
    let (exit, stdout) = tokio::task::spawn_blocking(move || {
        let exit = child.wait(GROWTH).expect("grow-live deadline");
        let mut stdout = String::new();
        reader.take(2048).read_to_string(&mut stdout).unwrap();
        (exit, stdout)
    })
    .await
    .expect("join grow-live supervisor");
    assert!(exit.status.success(), "grow-live failed: {exit:?} {stdout}");
    assert!(stdout.len() < 2048, "oversized grow-live report");
    assert_eq!(
        stdout.split_whitespace().next(),
        Some("generation=2"),
        "{stdout}"
    );
}

async fn put_action(
    actions: &mut Actions,
    key: &api::Digest,
    result: &api::ActionResult,
) -> Result<api::ActionResult, tonic::Status> {
    actions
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
        .map(tonic::Response::into_inner)
}

async fn check_action(actions: &mut Actions, key: &api::Digest, expected: &api::ActionResult) {
    let reply = actions
        .get_action_result(request(
            api::GetActionResultRequest {
                action_digest: Some(key.clone()),
                digest_function: 1,
                ..Default::default()
            },
            None,
        ))
        .await
        .expect("get action with both large outputs");
    assert_eq!(reply.get_ref(), expected);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "manual Linux scratch drill with six persistent large owners"]
async fn large_live_append_moves_exact_objects_and_reopens() {
    let [stationary, moving, foreground] = objects();
    let root = TestRoot::new().unwrap();
    let dir = root.store("authority").unwrap();
    let spool = root.store("scratch").unwrap().canonicalize().unwrap();
    let [router_listener, third_listener] = reserve::<2>().unwrap();
    let dirs = [[0, 1, 2], [3, 4, 5]]
        .map(|group| group.map(|slot| root.store(&format!("owner-{slot}")).unwrap()));
    let original = dirs[0]
        .each_ref()
        .map(|dir| start_owner(&root, dir, 0, false));
    let new_first = start_owner(&root, &dirs[1][0], 0, false);
    let new_second = start_owner(&root, &dirs[1][1], 0, false);
    let third_port = release(third_listener);
    let new_third = start_owner(&root, &dirs[1][2], third_port, false);
    let owners = [original, [new_first, new_second, new_third]];
    let ports = owners
        .each_ref()
        .map(|group| group.each_ref().map(|owner| owner.ready.address.port()));
    let router_port = release(router_listener);
    let authority = start_router(&root, &dir, &spool, router_port, &ports[..1], false);
    let address = authority.ready.address;
    let channel = connect(address).await;
    let mut actions = Actions::new(channel.clone());
    let mut stream = Streams::new(channel.clone()).max_decoding_message_size(READ_FRAME + 16);
    for object in [&stationary, &moving] {
        assert_eq!(
            object.write(&mut stream).await.unwrap(),
            object.digest.size_bytes
        );
        check_status(
            &mut stream,
            None,
            &object.upload,
            Some(object.digest.size_bytes),
        )
        .await;
    }

    let action = large_digest(19);
    let result = api::ActionResult {
        exit_code: 17,
        output_files: [("stationary.bin", &stationary), ("moving.bin", &moving)]
            .into_iter()
            .map(|(path, object)| api::OutputFile {
                path: path.to_owned(),
                digest: Some(object.digest.clone()),
                ..Default::default()
            })
            .collect(),
        ..Default::default()
    };
    assert_eq!(
        put_action(&mut actions, &action, &result).await.unwrap(),
        result
    );

    // Keep the original client and channel through publication.
    tokio::join!(
        append(&root, &dir, ports[1]),
        read_exact(
            &mut stream,
            None,
            &stationary.blob,
            BOUNDARY - 7,
            19,
            stationary.size()
        ),
    );
    for object in [&stationary, &moving] {
        check_status(
            &mut stream,
            None,
            &object.upload,
            Some(object.digest.size_bytes),
        )
        .await;
    }
    read_exact(&mut stream, None, &moving.blob, 0, 0, moving.size()).await;
    check_action(&mut actions, &action, &result).await;
    let mut invalid = result.clone();
    invalid.output_files[1].digest.as_mut().unwrap().size_bytes += 1;
    let status = put_action(&mut actions, &action, &invalid)
        .await
        .expect_err("cannot replace an action with a missing moved dependency");
    assert_eq!(status.code(), Code::FailedPrecondition, "{status}");
    check_action(&mut actions, &action, &result).await;

    let [original, [new_first, new_second, new_third]] = owners;
    for backend in &original {
        stationary
            .check(connect(backend.ready.address).await, None, true)
            .await;
    }
    for backend in [&new_first, &new_second, &new_third] {
        let direct = connect(backend.ready.address).await;
        moving.check(direct.clone(), None, true).await;
        stationary.check(direct, None, false).await;
    }

    let lost = new_third.ready.address;
    let lost_pin = owner_pin(connect(lost).await, None).await;
    check_status(&mut stream, None, &foreground.upload, None).await;
    stop(new_third);
    read_exact(&mut stream, None, &moving.blob, 0, 0, moving.size()).await;
    let status = foreground
        .write(&mut stream)
        .await
        .expect_err("two target copies cannot acknowledge");
    assert_eq!(status.code(), Code::Unavailable, "{status}");
    drop((stream, channel, actions));
    stop(authority);
    assert_empty_spool(&spool);
    let store = forge_service::store::Store::open_existing(&dir, 16 << 20, 1024, 4096).unwrap();
    assert_eq!(
        store
            .placement_receipt()
            .unwrap()
            .map(|(generation, _)| generation),
        Some(2)
    );
    drop(store);

    // Reopen the committed generation using both explicit triples with
    // the same target still offline. Reads can survive, strict writes cannot.
    let authority = start_router(&root, &dir, &spool, router_port, &ports, true);
    let channel = connect(authority.ready.address).await;
    let mut stream = Streams::new(channel.clone()).max_decoding_message_size(READ_FRAME + 16);
    read_exact(&mut stream, None, &moving.blob, 0, 0, moving.size()).await;
    let new_third = start_owner(&root, &dirs[1][2], third_port, true);
    let recovered = connect(new_third.ready.address).await;
    owner_pin(recovered.clone(), Some(&lost_pin)).await;
    moving.check(recovered, Some(&lost_pin), true).await;
    check_status(&mut stream, None, &foreground.upload, None).await;
    assert_eq!(
        foreground.write(&mut stream).await.unwrap(),
        foreground.digest.size_bytes
    );
    check_status(
        &mut stream,
        None,
        &foreground.upload,
        Some(foreground.digest.size_bytes),
    )
    .await;
    check_action(&mut Actions::new(channel), &action, &result).await;

    for backend in &original {
        foreground
            .check(connect(backend.ready.address).await, None, false)
            .await;
    }
    for backend in [&new_first, &new_second, &new_third] {
        foreground
            .check(connect(backend.ready.address).await, None, true)
            .await;
    }
    drop(stream);
    stop(authority);
    assert_empty_spool(&spool);
    original
        .into_iter()
        .chain([new_first, new_second, new_third])
        .for_each(stop);
}
