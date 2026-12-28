//! Direct gRPC evidence for the dedicated recyclable CAS owner.
#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

#[path = "../examples/forge-verify/process.rs"]
#[allow(dead_code)]
mod process;
#[allow(dead_code)]
mod support;
mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}
#[allow(dead_code, clippy::doc_lazy_continuation)]
mod wire {
    tonic::include_proto!("api");
}

use sha2::{Digest, Sha256};
use std::{path::Path, process::Command, time::Duration};
use support::{Service, TestRoot};
use tonic::{
    Code, Request, Response,
    transport::{Channel, Endpoint},
};
use wire::{
    build::bazel::remote::execution::v2::{
        self as api, action_cache_client::ActionCacheClient,
        capabilities_client::CapabilitiesClient,
        content_addressable_storage_client::ContentAddressableStorageClient,
    },
    forge::migration::v1::{
        CapacityRequest, Entry, content_verifier_client::ContentVerifierClient,
        migration_client::MigrationClient,
    },
    google::bytestream::{
        QueryWriteStatusRequest, ReadRequest, WriteRequest, byte_stream_client::ByteStreamClient,
    },
};

const WAIT: Duration = Duration::from_secs(15);
const WIRE: Duration = Duration::from_secs(35);
const HEADER: &str = "x-forge-static-replica-v1";
const PROFILE: &str = "x-forge-cycle-replica-v1";
const CHUNK: usize = 64 << 10;
const INDEX: &str = "index.cycle.v1.redb";
const SEGMENT: &str = "payload.v1.seg";

fn command() -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    cmd.env_clear().env("TOKIO_WORKER_THREADS", "2");
    cmd
}

fn settings(cmd: &mut Command, bytes: u64, objects: u64) -> &mut Command {
    cmd.env("FORGE_MAX_BYTES", bytes.to_string())
        .env("FORGE_MAX_OBJECTS", objects.to_string())
        .env("FORGE_MAX_PARTS", "1024")
}

fn prepare(dir: &Path, bytes: u64, objects: u64) -> String {
    let output = process::output(
        settings(&mut command(), bytes, objects)
            .args(["prepare-member", "--large-cycle"])
            .arg(dir),
        WAIT,
        8192,
    )
    .unwrap();
    assert!(output.status.success(), "{output:?}");
    let pin = std::str::from_utf8(&output.stdout)
        .unwrap()
        .strip_suffix('\n')
        .unwrap();
    assert_eq!(pin.len(), 64);
    assert!(
        pin.bytes()
            .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
    );
    pin.to_owned()
}

fn serving(dir: &Path, bytes: u64, objects: u64, pin: &str) -> Command {
    let mut cmd = command();
    settings(&mut cmd, bytes, objects)
        .arg(dir)
        .arg("0")
        .env("FORGE_LARGE_CYCLE_PIN", pin)
        .env("FORGE_LOCAL_VERIFY", "1");
    cmd
}

fn rejected(root: &TestRoot, cmd: Command) {
    let error = match root.start(cmd, WAIT) {
        Ok(mut service) => {
            service.terminate(WAIT).unwrap();
            panic!("refused startup unexpectedly became ready");
        }
        Err(error) => error,
    };
    let exit = error.exit.expect("refusal must exit before readiness");
    assert_eq!(exit.status.code(), Some(1), "{exit:?}");
    assert!(
        exit.stdout.is_empty() && !exit.stderr.is_empty(),
        "{exit:?}"
    );
}

async fn stop(mut service: Service) {
    // The channel driver still needs runtime turns to process close and
    // GOAWAY after the test drops its final client handle.
    tokio::task::spawn_blocking(move || {
        let result = service.terminate(WAIT).unwrap_or_else(|error| {
            let final_state = service.crash(WAIT);
            panic!("owner shutdown: {error}; final state: {final_state:?}");
        });
        assert!(result.status.success(), "{result:?}");
    })
    .await
    .unwrap();
}

fn request<T>(pin: Option<&str>, body: T) -> Request<T> {
    let mut req = Request::new(body);
    req.set_timeout(WIRE);
    if let Some(pin) = pin {
        req.metadata_mut().insert(HEADER, pin.parse().unwrap());
    }
    req
}

fn identity<T>(reply: Response<T>, pin: &str) -> T {
    let pins = reply.metadata().get_all(HEADER);
    let mut pins = pins.iter();
    assert_eq!(pins.next().unwrap().as_encoded_bytes(), pin.as_bytes());
    assert!(pins.next().is_none());
    reply.into_inner()
}

fn digest(data: &[u8]) -> api::Digest {
    api::Digest {
        hash: format!("{:x}", Sha256::digest(data)),
        size_bytes: data.len() as i64,
    }
}

async fn channel(service: &Service) -> Channel {
    Endpoint::from_shared(format!("http://{}", service.ready.address))
        .unwrap()
        .connect_timeout(WAIT)
        .connect()
        .await
        .unwrap()
}

async fn require_capabilities(channel: Channel, raw: &str) {
    let response = CapabilitiesClient::new(channel)
        .get_capabilities(request(None, api::GetCapabilitiesRequest::default()))
        .await
        .unwrap();
    assert_eq!(
        response.metadata().get(PROFILE).unwrap().as_encoded_bytes(),
        raw.as_bytes()
    );
    assert!(response.metadata().get(HEADER).is_none());
    assert!(
        response
            .metadata()
            .get("x-forge-large-replica-v1")
            .is_none()
    );
    let cas = response.into_inner().cache_capabilities.unwrap();
    assert_eq!(cas.max_cas_blob_size_bytes, 128 << 20);
    assert_eq!(cas.max_batch_total_size_bytes, 3 << 20);
    assert!(!cas.action_cache_update_capabilities.unwrap().update_enabled);
}

async fn statuses(channel: Channel, pin: &str, rows: &[(&api::Digest, &[u8])]) -> Vec<i32> {
    let query = api::BatchUpdateBlobsRequest {
        requests: rows
            .iter()
            .map(|(digest, data)| api::batch_update_blobs_request::Request {
                digest: Some((*digest).clone()),
                data: data.to_vec(),
                ..Default::default()
            })
            .collect(),
        digest_function: 1,
        ..Default::default()
    };
    let result = ContentAddressableStorageClient::new(channel)
        .batch_update_blobs(request(Some(pin), query))
        .await
        .unwrap();
    let observed = identity(result, pin).responses;
    assert_eq!(observed.len(), rows.len());
    observed
        .into_iter()
        .zip(rows)
        .map(|(row, (digest, _))| {
            assert_eq!(row.digest.as_ref(), Some(*digest));
            row.status.map_or(0, |status| status.code)
        })
        .collect()
}

async fn capacity(channel: Channel, pin: &str) -> wire::forge::migration::v1::CapacityResponse {
    let mut req = request(Some(pin), CapacityRequest::default());
    req.metadata_mut()
        .insert("x-forge-large-inventory-v1", "1".parse().unwrap());
    let response = MigrationClient::new(channel)
        .get_capacity(req)
        .await
        .unwrap();
    assert_eq!(
        response
            .metadata()
            .get("x-forge-large-inventory-v1")
            .unwrap(),
        "1"
    );
    identity(response, pin)
}

#[tokio::test]
async fn cycle_owner_strict_start_and_partial_batch_preserve_success() {
    let root = TestRoot::new().unwrap();
    let dir = root.store("cycle").unwrap();
    let foreign = root.store("foreign-cycle").unwrap();
    let legacy = root.store("legacy").unwrap();
    let bytes = 4096;
    let pin = prepare(&dir, bytes, 1);
    let typed = format!("cycle-v1.{pin}");
    let other = prepare(&foreign, bytes, 1);
    let standard =
        process::output(command().arg("prepare-member").arg(&legacy), WAIT, 8192).unwrap();
    assert!(standard.status.success(), "{standard:?}");
    let legacy_pin = std::str::from_utf8(&standard.stdout).unwrap().trim();
    rejected(&root, serving(&legacy, bytes, 1, legacy_pin));
    assert!(!legacy.join(INDEX).exists());
    rejected(&root, serving(&dir, bytes, 1, &other));
    rejected(&root, serving(&dir, bytes * 2, 1, &pin));
    rejected(&root, serving(&dir, bytes, 2, &pin));
    for (knob, value) in [("FORGE_LARGE_BLOBS", "1"), ("FORGE_RETENTION", "fifo")] {
        let mut cmd = serving(&dir, bytes, 1, &pin);
        cmd.env(knob, value);
        rejected(&root, cmd);
    }
    rejected(&root, root.owner(&dir, 0));
    let mut old_large = root.owner(&dir, 0);
    old_large.env("FORGE_LARGE_BLOBS", "1");
    rejected(&root, old_large);
    let unresolved = root.store("empty").unwrap();
    rejected(&root, serving(&unresolved, bytes, 1, &pin));
    assert_eq!(std::fs::read_dir(&unresolved).unwrap().count(), 0);
    assert!(dir.join(INDEX).is_file());
    assert_eq!(std::fs::metadata(dir.join(SEGMENT)).unwrap().len(), 0);

    let live = root.start(serving(&dir, bytes, 1, &pin), WAIT).unwrap();
    let client = channel(&live).await;
    require_capabilities(client.clone(), &pin).await;
    let a = [1; 4096];
    let b = [2; 4096];
    let (first, second) = (digest(&a), digest(&b));
    let mut cas = ContentAddressableStorageClient::new(client.clone());
    let absent = digest(b"never uploaded");
    let wrong_size = api::Digest {
        size_bytes: first.size_bytes - 1,
        ..first.clone()
    };
    let empty = digest(b"");
    let wrong_empty = api::Digest {
        size_bytes: 0,
        ..first.clone()
    };
    let find = api::FindMissingBlobsRequest {
        blob_digests: vec![
            empty,
            second.clone(),
            first.clone(),
            absent.clone(),
            wrong_size.clone(),
            second.clone(),
            wrong_empty.clone(),
            first.clone(),
        ],
        digest_function: 1,
        ..Default::default()
    };
    for (wrong, code) in [
        (None, Code::FailedPrecondition),
        (Some(pin.as_str()), Code::Unavailable),
    ] {
        assert_eq!(
            cas.find_missing_blobs(request(wrong, find.clone()))
                .await
                .unwrap_err()
                .code(),
            code
        );
    }
    let legacy_role = format!("large-v1.{pin}");
    assert_eq!(
        cas.find_missing_blobs(request(Some(&legacy_role), find.clone()))
            .await
            .unwrap_err()
            .code(),
        Code::Unavailable
    );
    let acks = statuses(
        client.clone(),
        &typed,
        &[(&first, &a), (&second, &b), (&first, &b), (&first, &a)],
    )
    .await;
    assert_eq!(
        acks,
        [
            0,
            Code::ResourceExhausted as i32,
            Code::InvalidArgument as i32,
            0
        ]
    );
    let missing = identity(
        cas.find_missing_blobs(request(Some(&typed), find.clone()))
            .await
            .unwrap(),
        &typed,
    );
    assert_eq!(
        missing.missing_blob_digests,
        [
            second.clone(),
            absent.clone(),
            wrong_size.clone(),
            second.clone(),
            wrong_empty.clone(),
        ]
    );
    let mut invalid = find.clone();
    invalid.blob_digests.push(api::Digest {
        size_bytes: -1,
        ..first.clone()
    });
    assert_eq!(
        cas.find_missing_blobs(request(Some(&typed), invalid))
            .await
            .unwrap_err()
            .code(),
        Code::InvalidArgument
    );
    let report = capacity(client.clone(), &typed).await;
    assert!(report.segment_writable);
    assert_eq!(
        (report.committed_end_bytes, report.indexed_chunk_bytes),
        (4096, Some(4096))
    );
    assert_eq!(report.objects.unwrap().used, 1);
    assert_eq!(report.action_result_bytes, 0);
    assert_eq!(
        ActionCacheClient::new(client.clone())
            .get_action_result(request(
                Some(&typed),
                api::GetActionResultRequest::default()
            ))
            .await
            .unwrap_err()
            .code(),
        Code::Unimplemented
    );

    // The next request may evict the earlier success after its response.
    assert_eq!(statuses(client, &typed, &[(&second, &b)]).await, [0]);
    let after_eviction = [
        first.clone(),
        absent,
        wrong_size,
        wrong_empty,
        first.clone(),
    ];
    assert_eq!(
        identity(
            cas.find_missing_blobs(request(Some(&typed), find.clone()))
                .await
                .unwrap(),
            &typed
        )
        .missing_blob_digests,
        after_eviction
    );
    drop(cas);
    stop(live).await;
    let reopened = root.start(serving(&dir, bytes, 1, &pin), WAIT).unwrap();
    let client = channel(&reopened).await;
    require_capabilities(client.clone(), &pin).await;
    let mut cas = ContentAddressableStorageClient::new(client.clone());
    assert_eq!(
        identity(
            cas.find_missing_blobs(request(Some(&typed), find))
                .await
                .unwrap(),
            &typed
        )
        .missing_blob_digests,
        after_eviction
    );
    let read = api::BatchReadBlobsRequest {
        digests: vec![second.clone(), first, second],
        digest_function: 1,
        ..Default::default()
    };
    let rows = identity(
        cas.batch_read_blobs(request(Some(&typed), read))
            .await
            .unwrap(),
        &typed,
    )
    .responses;
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0].data.as_ref(), b);
    assert_eq!(rows[1].status.as_ref().unwrap().code, Code::NotFound as i32);
    assert_eq!(rows[2].data.as_ref(), b);
    drop(cas);
    stop(reopened).await;
}

fn read_request(hash: &str, size: usize, offset: u64, limit: usize) -> ReadRequest {
    ReadRequest {
        resource_name: format!("blobs/{hash}/{size}"),
        read_offset: offset as i64,
        read_limit: limit as i64,
    }
}

#[tokio::test]
async fn cycle_owner_commits_only_clean_stream_and_attests_exact_128_mib() {
    tokio::time::timeout(Duration::from_secs(120), check_stream())
        .await
        .expect("cycle stream fixture deadline");
}

async fn check_stream() {
    const SIZE: usize = 128 << 20;
    let root = TestRoot::new().unwrap();
    let dir = root.store("large").unwrap();
    // Repeated CDC chunks bound the indexed payload, but every transferred
    // byte is sent, checked, and later read from the correct owner.
    let bytes = 2 << 20;
    let pin = prepare(&dir, bytes, 2);
    let typed = format!("cycle-v1.{pin}");
    let live = root.start(serving(&dir, bytes, 2, &pin), WAIT).unwrap();
    let channel_a = channel(&live).await;
    let mut stream = ByteStreamClient::new(channel_a.clone());
    let frame_data = vec![7u8; CHUNK];
    let mut hasher = Sha256::new();
    for _ in 0..SIZE / CHUNK {
        hasher.update(&frame_data);
    }
    let sha = hasher.finalize();
    let hash = format!("{sha:x}");
    let resource = format!("uploads/cycle/blobs/{hash}/{SIZE}");
    let truncated = WriteRequest {
        resource_name: resource.clone(),
        data: frame_data.clone(),
        ..Default::default()
    };
    let failure = stream
        .write(request(Some(&typed), tokio_stream::iter([truncated])))
        .await
        .unwrap_err();
    assert_eq!(failure.code(), Code::InvalidArgument);
    let query = QueryWriteStatusRequest {
        resource_name: resource.clone(),
    };
    let missing = stream
        .query_write_status(request(Some(&typed), query.clone()))
        .await
        .unwrap_err();
    assert_eq!(missing.code(), Code::NotFound);
    assert_eq!(
        missing.metadata().get(HEADER).unwrap().as_encoded_bytes(),
        typed.as_bytes()
    );
    let body = tokio_stream::iter((0..SIZE).step_by(CHUNK).map(move |offset| WriteRequest {
        resource_name: if offset == 0 {
            resource.clone()
        } else {
            String::new()
        },
        write_offset: offset as i64,
        data: frame_data.clone(),
        finish_write: offset + CHUNK == SIZE,
    }));
    let response = tokio::time::timeout(WIRE, stream.write(request(Some(&typed), body)))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(identity(response, &typed).committed_size, SIZE as i64);
    let response = stream
        .query_write_status(request(Some(&typed), query))
        .await
        .unwrap();
    let committed = identity(response, &typed);
    assert_eq!(committed.committed_size, SIZE as i64);
    assert!(committed.complete);
    let entry = Entry {
        digest: sha.to_vec(),
        size: SIZE as u64,
    };
    let mut verifier = ContentVerifierClient::new(channel_a.clone());
    let proof = verifier
        .verify(request(Some(&typed), entry.clone()))
        .await
        .unwrap();
    assert_eq!(identity(proof, &typed), entry);

    let response = stream
        .read(request(Some(&typed), read_request(&hash, SIZE, 0, 0)))
        .await
        .unwrap();
    let mut frames = identity(response, &typed);
    let mut remaining = SIZE;
    let mut read_hash = Sha256::new();
    while let Some(frame) = frames.message().await.unwrap() {
        assert!(!frame.data.is_empty() && frame.data.len() <= CHUNK);
        remaining = remaining.checked_sub(frame.data.len()).unwrap();
        read_hash.update(frame.data);
    }
    assert_eq!(remaining, 0);
    assert_eq!(read_hash.finalize(), sha);
    drop((frames, stream, verifier, channel_a));
    stop(live).await;
    let next = root.start(serving(&dir, bytes, 2, &pin), WAIT).unwrap();
    let client = channel(&next).await;
    require_capabilities(client.clone(), &pin).await;
    let mut stream = ByteStreamClient::new(client);
    let response = stream
        .read(request(
            Some(&typed),
            read_request(&hash, SIZE, (SIZE - 3) as u64, 11),
        ))
        .await
        .unwrap();
    let mut frames = identity(response, &typed);
    assert_eq!(
        frames.message().await.unwrap().unwrap().data.as_ref(),
        [7; 3]
    );
    assert!(frames.message().await.unwrap().is_none());
    drop((frames, stream));
    stop(next).await;
}

fn pod_start(dir: &Path, uid: &str, pin: &str) -> Command {
    let mut cmd = command();
    settings(&mut cmd, 4096, 2)
        .arg("pod-cycle-owner")
        .arg(dir)
        .args([uid, pin, "0"]);
    cmd
}

fn pod_init(dir: &Path, uid: &str) -> String {
    let result = process::output(
        settings(&mut command(), 4096, 2)
            .arg("pod-cycle-init")
            .arg(dir)
            .arg(uid),
        WAIT,
        8192,
    )
    .unwrap();
    assert!(result.status.success(), "{result:?}");
    String::from_utf8(result.stdout)
        .unwrap()
        .trim_end()
        .to_owned()
}

#[tokio::test]
async fn pod_cycle_owner_proves_incarnation_and_files_before_readiness() {
    use std::fs;

    const UID: &str = "10000000-0000-0000-0000-000000000001";
    const NEW_UID: &str = "10000000-0000-0000-0000-000000000002";
    let root = TestRoot::new().unwrap();
    let dir = root.store("pod").unwrap();
    let fresh = root.store("fresh").unwrap();
    let pin = pod_init(&dir, UID);
    let store = dir.join("store");
    let index = store.join(INDEX);
    let original = fs::read(&index).unwrap();
    rejected(&root, pod_start(&dir, NEW_UID, &pin));
    rejected(&root, pod_start(&fresh, UID, &pin));
    assert!(fs::read_dir(&fresh).unwrap().next().is_none());
    let new_pin = pod_init(&fresh, NEW_UID);
    assert_ne!(pin, new_pin);
    rejected(&root, pod_start(&dir, UID, &new_pin));
    assert_eq!(fs::read(&index).unwrap(), original);

    // Model a provisioner stopping after the store is durable, first
    // with no binding written and then with only the staged record.
    let record = dir.join("pod-cycle.v1");
    let staged = dir.join(".pod-cycle.v1");
    let saved_record = fresh.join("saved-record");
    let binding = fs::read(&record).unwrap();
    fs::rename(&record, &saved_record).unwrap();
    for record_staged in [false, true] {
        if record_staged {
            fs::rename(&saved_record, &staged).unwrap();
        }
        rejected(&root, pod_start(&dir, UID, &pin));
        assert!(!record.exists());
        assert_eq!(staged.exists(), record_staged);
        assert_eq!(
            fs::read_dir(&dir).unwrap().count(),
            1 + usize::from(record_staged)
        );
        assert_eq!(fs::read(&index).unwrap(), original);
        assert_eq!(fs::metadata(store.join(SEGMENT)).unwrap().len(), 0);
    }
    assert_eq!(fs::read(&staged).unwrap(), binding);
    fs::rename(&staged, &record).unwrap();
    let mut wrong_limits = pod_start(&dir, UID, &pin);
    wrong_limits.env("FORGE_MAX_OBJECTS", "3");
    rejected(&root, wrong_limits);

    let mut legacy_pin = pod_start(&dir, UID, &pin);
    legacy_pin.env("FORGE_LARGE_CYCLE_PIN", &pin);
    rejected(&root, legacy_pin);

    let root_guard = fs::File::open(&dir).unwrap();
    let live = root.start(pod_start(&dir, UID, &pin), WAIT).unwrap();
    assert!(matches!(
        root_guard.try_lock(),
        Err(fs::TryLockError::WouldBlock)
    ));
    rejected(&root, pod_start(&dir, UID, &pin));
    let data = b"same pod after restart";
    let digest = digest(data);
    let typed = format!("cycle-v1.{pin}");
    assert_eq!(
        statuses(channel(&live).await, &typed, &[(&digest, data)]).await,
        [0]
    );
    stop(live).await;

    for crash_after_read in [true, false] {
        let mut live = root.start(pod_start(&dir, UID, &pin), WAIT).unwrap();
        let client = channel(&live).await;
        require_capabilities(client.clone(), &pin).await;
        let reply = ContentAddressableStorageClient::new(client)
            .batch_read_blobs(request(
                Some(&typed),
                api::BatchReadBlobsRequest {
                    digests: vec![digest.clone()],
                    digest_function: 1,
                    ..Default::default()
                },
            ))
            .await
            .unwrap();
        let rows = identity(reply, &typed).responses;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].digest.as_ref(), Some(&digest));
        assert_eq!(rows[0].compressor, 0);
        assert!(rows[0].status.is_none());
        assert_eq!(rows[0].data.as_ref(), data);
        if crash_after_read {
            assert!(!live.crash(WAIT).unwrap().status.success());
        } else {
            stop(live).await;
        }
    }
    root_guard.try_lock().unwrap();
    drop(root_guard);

    let saved = fresh.join("saved-store");
    fs::rename(&store, &saved).unwrap();
    rejected(&root, pod_start(&dir, UID, &pin));
    fs::rename(fresh.join("store"), &store).unwrap();
    rejected(&root, pod_start(&dir, UID, &pin));
    fs::rename(&store, fresh.join("store")).unwrap();
    fs::rename(&saved, &store).unwrap();
    let saved_index = fresh.join("saved-index");
    fs::rename(&index, &saved_index).unwrap();
    rejected(&root, pod_start(&dir, UID, &pin));
    fs::copy(fresh.join("store").join(INDEX), &index).unwrap();
    let substitute = fs::read(&index).unwrap();
    rejected(&root, pod_start(&dir, UID, &pin));
    assert_eq!(fs::read(&index).unwrap(), substitute);

    // A valid foreign index written into the original inode reaches the
    // existing cycle pin check. It must never trim the original segment.
    fs::rename(&saved_index, &index).unwrap();
    fs::write(&index, substitute).unwrap();
    let segment = store.join(SEGMENT);
    let payload = fs::read(&segment).unwrap();
    assert!(!payload.is_empty());
    rejected(&root, pod_start(&dir, UID, &pin));
    assert_eq!(fs::read(&segment).unwrap(), payload);
}

const DIRECT_UID: &str = "10000000-0000-0000-0000-000000000001";

fn direct(verb: &str, control: &Path, media: &Path, objects: u64) -> Command {
    let mut cmd = command();
    settings(&mut cmd, 4096, objects);
    match verb {
        "authorize" => cmd.arg("pod-cycle-direct-authorize"),
        "init" => cmd.arg("pod-cycle-direct-init"),
        "owner" => cmd.arg("pod-cycle-direct-owner"),
        _ => unreachable!(),
    };
    cmd.arg(control).arg(media).arg(DIRECT_UID);
    if verb == "owner" {
        cmd.arg("0");
    }
    cmd
}

fn consume(control: &Path, media: &Path, uid: &str, port: &str) -> Command {
    let mut cmd = command();
    settings(&mut cmd, 4096, 2)
        .arg("pod-cycle-direct-owner")
        .arg(control)
        .arg(media)
        .args([uid, port, "--consume-authorized"]);
    cmd
}

fn direct_output(cmd: &mut Command, expected: Option<&str>) -> String {
    let out = process::output(cmd, WAIT, 8192).unwrap();
    match expected {
        Some(message) => {
            assert_eq!(out.status.code(), Some(1), "{out:?}");
            assert!(out.stdout.is_empty(), "{out:?}");
            assert!(
                String::from_utf8_lossy(&out.stderr).contains(message),
                "{out:?}"
            );
        }
        None => assert!(out.status.success() && out.stderr.is_empty(), "{out:?}"),
    }
    String::from_utf8(out.stdout).unwrap()
}

#[test]
fn direct_spent_cut_refuses_same_uid_same_quota_foreign_volume() {
    use std::fs;
    let root = TestRoot::new().unwrap();
    let control = root.store("authority").unwrap();
    let media = root.store("media").unwrap();
    let foreign = root.store("foreign").unwrap();

    direct_output(&mut direct("authorize", &control, &media, 2), None);
    let record = control.join("first-use.v1");
    let grant = fs::read_to_string(&record).unwrap();
    // Reconstruct the exact durable cut after spending and before Commit.
    // The foreign store is prepared through the real legacy init path.
    let spent = grant.strip_suffix("authorized\n").unwrap().to_owned() + "spent\n";
    fs::write(&record, &spent).unwrap();
    direct_output(
        &mut direct("init", &control, &media, 2),
        Some("spent first-use"),
    );
    direct_output(
        &mut consume(&control, &media, DIRECT_UID, "0"),
        Some("spent first-use"),
    );
    assert_eq!(fs::read_dir(&media).unwrap().count(), 0);
    direct_output(
        settings(&mut command(), 4096, 2)
            .arg("pod-cycle-init")
            .arg(&foreign)
            .arg(DIRECT_UID),
        None,
    );
    // Preserve both approved parent identities. Substitute only the complete
    // foreign store and its self-record, with the same UID and quotas.
    for name in ["store", "pod-cycle.v1"] {
        fs::rename(foreign.join(name), media.join(name)).unwrap();
    }
    let index = media.join("store").join(INDEX);
    let original = fs::read(&index).unwrap();
    direct_output(
        &mut direct("init", &control, &media, 2),
        Some("spent first-use"),
    );
    direct_output(
        &mut direct("owner", &control, &media, 2),
        Some("spent first-use"),
    );
    direct_output(
        &mut consume(&control, &media, DIRECT_UID, "0"),
        Some("spent first-use"),
    );
    assert_eq!(fs::read_to_string(record).unwrap(), spent);
    assert_eq!(fs::read(index).unwrap(), original);
}

#[tokio::test]
async fn direct_first_use_replays_pin_and_preserves_bytes_across_restart() {
    use std::fs;

    let root = TestRoot::new().unwrap();
    let control = root.store("authority").unwrap();
    let media = root.store("media").unwrap();
    let staged = control.join(".first-use.v1");
    let record = control.join("first-use.v1");
    fs::write(&staged, b"interrupted unpublished grant").unwrap();
    direct_output(
        &mut direct("init", &control, &media, 2),
        Some("incomplete or unexpected first-use control record"),
    );
    assert!(!record.exists());
    assert_eq!(fs::read_dir(&media).unwrap().count(), 0);
    fs::remove_file(staged).unwrap();
    direct_output(&mut direct("authorize", &control, &media, 2), None);
    let grant = fs::read(&record).unwrap();
    direct_output(
        &mut direct("owner", &control, &media, 2),
        Some("not been explicitly initialized"),
    );
    direct_output(
        &mut direct("init", &control, &media, 3),
        Some("identity or quotas changed"),
    );
    assert_eq!(fs::read_dir(&media).unwrap().count(), 0);
    assert_eq!(fs::read(&record).unwrap(), grant);
    let pin = direct_output(&mut direct("init", &control, &media, 2), None);
    let committed = fs::read(&record).unwrap();
    // Repeat init after an unobserved committed reply. No new store or pin.
    assert_eq!(
        direct_output(&mut direct("init", &control, &media, 2), None),
        pin
    );
    assert_eq!(fs::read(&record).unwrap(), committed);
    let raw = pin.strip_suffix('\n').unwrap();
    let typed = format!("cycle-v1.{raw}");
    let payload = b"original physical owner";
    let key = digest(payload);
    let mut service = root
        .start(direct("owner", &control, &media, 2), WAIT)
        .unwrap();
    require_capabilities(channel(&service).await, raw).await;
    assert_eq!(
        statuses(channel(&service).await, &typed, &[(&key, payload)]).await,
        [0]
    );
    assert!(!service.crash(WAIT).unwrap().status.success());

    let service = root
        .start(direct("owner", &control, &media, 2), WAIT)
        .unwrap();
    require_capabilities(channel(&service).await, raw).await;
    let reply = ContentAddressableStorageClient::new(channel(&service).await)
        .batch_read_blobs(request(
            Some(&typed),
            api::BatchReadBlobsRequest {
                digests: vec![key.clone()],
                digest_function: 1,
                ..Default::default()
            },
        ))
        .await
        .unwrap();
    let rows = identity(reply, &typed).responses;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].digest.as_ref(), Some(&key));
    assert_eq!(rows[0].compressor, 0);
    assert!(rows[0].status.is_none());
    assert_eq!(rows[0].data.as_ref(), payload);
    stop(service).await;

    let other = root.store("replacement").unwrap();
    for name in ["store", "pod-cycle.v1"] {
        fs::rename(media.join(name), other.join(name)).unwrap();
    }
    // Same parent inode with a missing store, and a different parent with
    // the original store. Neither may initialize, rebind or change control.
    rejected(&root, direct("owner", &control, &media, 2));
    assert!(
        !process::output(&mut direct("init", &control, &media, 2), WAIT, 8192)
            .unwrap()
            .status
            .success()
    );
    assert_eq!(fs::read_dir(&media).unwrap().count(), 0);
    direct_output(
        &mut direct("owner", &control, &other, 2),
        Some("identity or quotas changed"),
    );
    assert_eq!(fs::read(record).unwrap(), committed);
}

#[tokio::test]
async fn direct_owner_consumes_authorized_grant_and_reopens_same_media() {
    use std::fs;

    let root = TestRoot::new().unwrap();
    let control = root.store("authority").unwrap();
    let media = root.store("media").unwrap();
    let foreign = root.store("foreign").unwrap();
    let record = control.join("first-use.v1");
    let start = || consume(&control, &media, DIRECT_UID, "0");
    rejected(&root, start());
    assert_eq!(fs::read_dir(&control).unwrap().count(), 0);
    assert_eq!(fs::read_dir(&media).unwrap().count(), 0);

    direct_output(&mut direct("authorize", &control, &media, 2), None);
    let grant = fs::read_to_string(&record).unwrap();
    let mut bad_quota = start();
    bad_quota.env("FORGE_MAX_OBJECTS", "3");
    let mut env_pin = start();
    env_pin.env("FORGE_LARGE_CYCLE_PIN", "0".repeat(64));
    let mut extra = start();
    extra.arg("extra");
    let mut invalid_floor = start();
    invalid_floor.env("FORGE_MIN_FREE_BYTES", "invalid-floor");
    let mut invalid_verify = start();
    invalid_verify.env("FORGE_LOCAL_VERIFY", "2");
    for refusal in [
        direct("owner", &control, &media, 2),
        consume(&control, &media, DIRECT_UID, "invalid-port"),
        consume(&control, &media, "invalid-uid", "0"),
        consume(&control, &foreign, DIRECT_UID, "0"),
        bad_quota,
        env_pin,
        extra,
        invalid_floor,
        invalid_verify,
    ] {
        rejected(&root, refusal);
        assert_eq!(fs::read_to_string(&record).unwrap(), grant);
        assert_eq!(fs::read_dir(&control).unwrap().count(), 1);
        assert_eq!(fs::read_dir(&media).unwrap().count(), 0);
        assert_eq!(fs::read_dir(&foreign).unwrap().count(), 0);
    }

    let occupant = media.join("existing");
    fs::write(&occupant, b"existing payload").unwrap();
    rejected(&root, start());
    assert_eq!(fs::read_to_string(&record).unwrap(), grant);
    assert_eq!(fs::read_dir(&control).unwrap().count(), 1);
    assert_eq!(fs::read_dir(&media).unwrap().count(), 1);
    assert_eq!(fs::read(&occupant).unwrap(), b"existing payload");
    fs::remove_file(occupant).unwrap();

    // Consumption durably commits before attempting to bind. Hold an
    // actual socket to make this failure and its subsequent retry exact.
    let occupied = std::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0)).unwrap();
    let occupied_port = occupied.local_addr().unwrap().port().to_string();
    direct_output(
        &mut consume(&control, &media, DIRECT_UID, &occupied_port),
        Some("Address already in use"),
    );
    let committed = fs::read_to_string(&record).unwrap();
    drop(occupied);
    let mut service = root.start(start(), WAIT).unwrap();
    assert_eq!(fs::read_to_string(&record).unwrap(), committed);
    let pin = committed
        .strip_prefix(grant.strip_suffix("authorized\n").unwrap())
        .unwrap()
        .strip_prefix("committed ")
        .unwrap()
        .strip_suffix('\n')
        .unwrap();
    let typed = format!("cycle-v1.{pin}");
    let control_lock = fs::File::open(&control).unwrap();
    let media_lock = fs::File::open(&media).unwrap();
    for lock in [&control_lock, &media_lock] {
        assert!(matches!(lock.try_lock(), Err(fs::TryLockError::WouldBlock)));
    }
    let payload = b"preserved after consuming first use";
    let key = digest(payload);
    require_capabilities(channel(&service).await, pin).await;
    assert_eq!(
        statuses(channel(&service).await, &typed, &[(&key, payload)]).await,
        [0]
    );
    let address = service.ready.address;
    let exit = service.crash(WAIT).unwrap();
    assert!(!exit.status.success(), "{exit:?}");
    assert_eq!(exit.stdout, format!("{address}\n"));
    assert_eq!(fs::read_to_string(&record).unwrap(), committed);

    let service = root.start(start(), WAIT).unwrap();
    require_capabilities(channel(&service).await, pin).await;
    let reply = ContentAddressableStorageClient::new(channel(&service).await)
        .batch_read_blobs(request(
            Some(&typed),
            api::BatchReadBlobsRequest {
                digests: vec![key.clone()],
                digest_function: 1,
                ..Default::default()
            },
        ))
        .await
        .unwrap();
    let rows = identity(reply, &typed).responses;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].digest.as_ref(), Some(&key));
    assert_eq!(rows[0].compressor, 0);
    assert!(rows[0].status.is_none());
    assert_eq!(rows[0].data.as_ref(), payload);
    stop(service).await;
    assert_eq!(fs::read_to_string(&record).unwrap(), committed);

    let new_uid = "10000000-0000-0000-0000-000000000002";
    rejected(&root, consume(&control, &media, new_uid, "0"));
    rejected(&root, consume(&control, &foreign, DIRECT_UID, "0"));
    assert_eq!(fs::read_to_string(&record).unwrap(), committed);
    assert_eq!(fs::read_dir(&control).unwrap().count(), 1);
    assert_eq!(fs::read_dir(&foreign).unwrap().count(), 0);
}
