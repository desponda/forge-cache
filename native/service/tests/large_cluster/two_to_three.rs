//! Verify that an expanded three-group authority has exactly one valid CLI order.

use super::*;
use crate::restart_ports::{release, reserve};
use std::{io::Read as _, process::Command};

const WEIGHT: u16 = 2;
const GROWTH: Duration = Duration::from_secs(90);
type Actions = api::action_cache_client::ActionCacheClient<Channel>;

struct Object {
    digest: api::Digest,
    blob: String,
    upload: String,
}

fn objects() -> (Object, Object) {
    let initial = oracle::Placement::initial(2).unwrap();
    let expanded = initial.append(WEIGHT).unwrap();
    let mut prefix = Sha256::new();
    let mut frame = [0; WRITE_FRAME];
    for offset in (0..BOUNDARY).step_by(WRITE_FRAME) {
        fill(offset, &mut frame);
        prefix.update(frame.as_slice());
    }

    let mut moving = None;
    let mut stationary = None;
    for tail in 37..=160 {
        fill(BOUNDARY, &mut frame[..tail]);
        let hash = prefix.clone().chain_update(&frame[..tail]).finalize();
        let key: [u8; 32] = hash.into();
        match (initial.route(&key), expanded.route(&key)) {
            (0, 2) if moving.is_none() => moving = Some((key, BOUNDARY + tail)),
            (1, 1) if stationary.is_none() => stationary = Some((key, BOUNDARY + tail)),
            _ => {}
        }
        if moving.is_some() && stationary.is_some() {
            break;
        }
    }
    let object = |(key, size): ([u8; 32], usize)| {
        let hash = key.iter().map(|byte| format!("{byte:02x}")).collect();
        let digest = api::Digest {
            hash,
            size_bytes: size as i64,
        };
        let blob = format!("blobs/{}/{size}", digest.hash);
        let upload = format!("uploads/two-to-three/{blob}");
        Object {
            digest,
            blob,
            upload,
        }
    };
    (
        object(moving.expect("moving object from group zero")),
        object(stationary.expect("stationary object in group one")),
    )
}

async fn append(root: &TestRoot, dir: &Path, [a, b, c]: [u16; 3], size: i64) {
    let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    command
        .env_clear()
        .arg("grow-live")
        .arg(dir)
        .arg("1")
        .arg(WEIGHT.to_string())
        .arg(format!("{a},{b},{c}"));
    let (reader, writer) = std::io::pipe().unwrap();
    let child = root.start_report(command, writer).unwrap();
    let (exit, report) = tokio::task::spawn_blocking(move || {
        let exit = child.wait(GROWTH).expect("two-to-three grow-live deadline");
        let mut report = String::new();
        reader.take(2048).read_to_string(&mut report).unwrap();
        (exit, report)
    })
    .await
    .unwrap();
    assert!(exit.status.success(), "{exit:?} {report}");
    assert_eq!(
        report.trim(),
        format!("generation=2 scanned=2 moved=1 bytes={size} writes=3 actions=1")
    );
}

fn receipt(dir: &Path) -> (u64, [u8; 32]) {
    forge_service::store::Store::open_existing(dir, 16 << 20, 1024, 4096)
        .unwrap()
        .placement_receipt()
        .unwrap()
        .expect("published authority receipt")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "manual Linux scratch drill with nine persistent large owners"]
async fn large_live_two_to_three_requires_committed_cli_order() {
    let (moving, stationary) = objects();
    let root = TestRoot::new().unwrap();
    let dir = root.store("authority").unwrap();
    let spool = root.store("scratch").unwrap().canonicalize().unwrap();
    let [router_listener, retired_0, retired_1, retired_2] = reserve::<4>().unwrap();
    let mut retired_listeners = [Some(retired_0), Some(retired_1), Some(retired_2)];
    let owners = [[0, 1, 2], [3, 4, 5], [6, 7, 8]].map(|group| {
        group.map(|slot| {
            let owner_dir = root.store(&format!("owner-{slot}")).unwrap();
            let port = if slot < 3 {
                release(
                    retired_listeners[slot]
                        .take()
                        .expect("one reserved port for each retired owner"),
                )
            } else {
                0
            };
            let mut command = root.owner(&owner_dir, port);
            command
                .env("FORGE_LARGE_BLOBS", "1")
                .env("FORGE_LARGE_INVENTORY", "1")
                .env("FORGE_MAX_BYTES", (48 << 20).to_string());
            root.start(command, START).unwrap()
        })
    });
    let ports = owners
        .each_ref()
        .map(|group| group.each_ref().map(|owner| owner.ready.address.port()));

    let router = |port, groups: &[[u16; 3]], strict| {
        let mut command = root.router(&dir, port, groups);
        command
            .env("FORGE_MIRROR_ACKS", "3")
            .env("FORGE_CLUSTER_SPOOL_DIR", &spool)
            .env(
                "FORGE_REQUIRE_EXISTING_STORE",
                if strict { "1" } else { "0" },
            );
        command
    };
    let router_port = release(router_listener);
    let authority = root
        .start(router(router_port, &ports[..2], false), START)
        .unwrap();
    let address = authority.ready.address;
    let manifest = dir.join("placement.v1");
    let members = dir.join("members.v1");
    let base = fs::read(&manifest).unwrap();
    let initial_members = fs::read(&members).unwrap();

    let channel = connect(address).await;
    let mut cas = Streams::new(channel.clone()).max_decoding_message_size(READ_FRAME + 16);
    let mut actions = Actions::new(channel.clone());
    for object in [&moving, &stationary] {
        let committed = timeout(
            RPC,
            cas.write(request(
                upload_frames(object.upload.clone(), object.digest.size_bytes as usize),
                None,
            )),
        )
        .await
        .expect("large seed write deadline")
        .unwrap()
        .into_inner();
        assert_eq!(committed.committed_size, object.digest.size_bytes);
    }
    let key = large_digest(19);
    let result = api::ActionResult {
        exit_code: 23,
        output_files: [("moving.bin", &moving), ("stationary.bin", &stationary)]
            .map(|(path, object)| api::OutputFile {
                path: path.to_owned(),
                digest: Some(object.digest.clone()),
                ..Default::default()
            })
            .into(),
        ..Default::default()
    };
    let updated = actions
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
        .unwrap();
    assert_eq!(updated.into_inner(), result);
    drop((cas, actions, channel));

    append(&root, &dir, ports[2], moving.digest.size_bytes).await;
    stop(authority);
    assert_eq!(fs::read(&manifest).unwrap(), base);
    let committed_members = fs::read(&members).unwrap();
    assert_ne!(committed_members, initial_members);
    let committed = receipt(&dir);
    assert_eq!(committed.0, 2);

    // Preserve the number of groups and every member while changing the
    // order of the appended group and the second original group.
    let wrong = [ports[0], ports[2], ports[1]];
    let error = match root.start(router(0, &wrong, true), START) {
        Ok(service) => {
            stop(service);
            panic!("strict authority became ready with a reordered CLI layout");
        }
        Err(error) => error,
    };
    assert!(error.cleanup_error.is_none(), "{error}");
    let exit = error.exit.expect("wrong order must exit before readiness");
    assert_eq!(exit.status.code(), Some(1), "{exit:?}");
    assert!(exit.stdout.is_empty(), "{exit:?}");
    assert!(
        exit.stderr
            .contains("large cluster groups differ from committed membership"),
        "{exit:?}"
    );
    assert_eq!(fs::read(&manifest).unwrap(), base);
    assert_eq!(fs::read(&members).unwrap(), committed_members);
    assert_eq!(receipt(&dir), committed);

    let authority = root
        .start(router(router_port, &ports, true), START)
        .unwrap();
    let [retired_for_test, stationary_owners, added] = owners;
    // Original copies of the moving object are allowed to remain on disk.
    // Make them unreachable so successful reads prove use of the new group.
    retired_for_test.into_iter().for_each(stop);
    let channel = connect(authority.ready.address).await;
    check_router_limit(channel.clone()).await;
    for object in [&moving, &stationary] {
        check_copy(
            channel.clone(),
            None,
            &object.digest,
            &object.blob,
            &object.upload,
        )
        .await;
    }
    for owner in &added {
        let direct = connect(owner.ready.address).await;
        check_copy(direct, None, &moving.digest, &moving.blob, &moving.upload).await;
    }
    let reply = Actions::new(channel)
        .get_action_result(request(
            api::GetActionResultRequest {
                action_digest: Some(key),
                digest_function: 1,
                ..Default::default()
            },
            None,
        ))
        .await
        .unwrap();
    assert_eq!(reply.into_inner(), result);
    stop(authority);
    assert_empty_spool(&spool);
    assert_eq!(fs::read(&manifest).unwrap(), base);
    assert_eq!(fs::read(&members).unwrap(), committed_members);
    assert_eq!(receipt(&dir), committed);
    stationary_owners.into_iter().chain(added).for_each(stop);
}
