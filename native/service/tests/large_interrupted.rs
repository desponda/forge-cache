//! Force a real owner append failure with a child-local file size limit.
#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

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
use std::{
    fs::{self, File, OpenOptions},
    io::Read as _,
    os::unix::{fs::FileExt, process::ExitStatusExt},
    path::Path,
    process::Command,
    time::Duration,
};
use support::{Service, TestRoot};
use tokio::time::timeout;
use tonic::{
    Code, Request,
    transport::{Channel, Endpoint},
};
use wire::build::bazel::remote::execution::v2 as api;
use wire::google::bytestream::{
    QueryWriteStatusRequest, ReadRequest, WriteRequest, byte_stream_client::ByteStreamClient,
};

const CHUNK: usize = 256 << 10;
const FRAME: usize = 64 << 10;
const SIZE: usize = (16 << 20) + 1;
const LARGE_PRIOR_SIZE: usize = 65 * CHUNK;
const PRIOR_PHYSICAL: usize = 2 * CHUNK;
const LIMIT: usize = (16 << 20) + CHUNK;
const CAPACITY: usize = PRIOR_PHYSICAL + SIZE;
const START: Duration = Duration::from_secs(10);
const RPC: Duration = Duration::from_secs(30);
const STOP: Duration = Duration::from_secs(5);

type Client = ByteStreamClient<Channel>;

#[derive(Clone, Copy)]
enum Blob {
    Prior,
    LargePrior,
    Candidate,
}

impl Blob {
    fn len(self) -> usize {
        match self {
            Self::Prior => 3 * CHUNK,
            Self::LargePrior => LARGE_PRIOR_SIZE,
            Self::Candidate => SIZE,
        }
    }

    fn fill(self, mut at: usize, mut bytes: &mut [u8]) {
        // Constant scanned bytes force maximum cuts. The first byte of each
        // candidate chunk is outside the Gear scan and makes it unique.
        while !bytes.is_empty() {
            let index = at / CHUNK;
            let offset = at % CHUNK;
            let take = (CHUNK - offset).min(bytes.len());
            let (part, rest) = bytes.split_at_mut(take);
            part.fill(
                if matches!(self, Self::Prior | Self::LargePrior) && index == 1 {
                    8
                } else {
                    7
                },
            );
            if matches!(self, Self::Candidate) && offset == 0 {
                part[0] = 64 + index as u8;
            }
            bytes = rest;
            at += take;
        }
    }

    fn name(self) -> String {
        let mut hash = Sha256::new();
        let mut frame = [0; FRAME];
        for at in (0..self.len()).step_by(FRAME) {
            let bytes = &mut frame[..(self.len() - at).min(FRAME)];
            self.fill(at, bytes);
            hash.update(bytes);
        }
        format!("blobs/{:x}/{}", hash.finalize(), self.len())
    }
}

fn owner(root: &TestRoot, dir: &Path, strict: bool) -> Command {
    profile(root.owner(dir, 0), strict)
}

fn profile(mut command: Command, strict: bool) -> Command {
    command
        .env("FORGE_LARGE_BLOBS", "1")
        .env("FORGE_MAX_BYTES", CAPACITY.to_string())
        .env("FORGE_MAX_PARTS", (3 + SIZE.div_ceil(CHUNK)).to_string())
        .env("FORGE_MAX_OBJECTS", "2");
    if strict {
        command.env("FORGE_REQUIRE_EXISTING_STORE", "1");
    }
    command
}

fn limited_owner(dir: &Path, ignore_signal: bool) -> Command {
    // Calibrate the shell's block units using Linux's byte-valued procfs.
    // The limit applies to the fixture service only. Disable core dumps.
    let mut command = Command::new("/bin/sh");
    command
        .env_clear()
        .arg("-ec")
        .arg(
            r#"
            ulimit -S -c 0
            ulimit -S -f 2
            while read -r first second third soft rest; do
                if [ "$first $second $third" = "Max file size" ]; then
                    ulimit -S -f "$((2 * $1 / soft))"
                    if [ "$4" = ignore ]; then
                        trap '' XFSZ
                    else
                        trap - XFSZ
                    fi
                    exec "$2" "$3" 0 </dev/null
                fi
            done </proc/self/limits
            exit 1
        "#,
        )
        .arg("large-interrupted")
        .arg(LIMIT.to_string())
        .arg(env!("CARGO_BIN_EXE_forge-service"))
        .arg(dir)
        .arg(if ignore_signal { "ignore" } else { "default" });
    profile(command, true)
}

fn assert_file_size_signal(exit: &support::Exit) {
    let signal = exit.status.signal().expect("owner must exit from a signal");
    let name = Command::new("/bin/sh")
        .args(["-c", r#"kill -l "$1""#, "interruption-signal"])
        .arg((128 + signal).to_string())
        .output()
        .expect("decode Linux signal");
    assert!(name.status.success(), "{name:?}");
    assert!(
        matches!(
            String::from_utf8_lossy(&name.stdout).trim(),
            "XFSZ" | "SIGXFSZ"
        ),
        "{exit:?}, {name:?}"
    );
}

fn stop(mut service: Service) {
    let exit = service.terminate(STOP).expect("reap owner");
    assert!(exit.status.success(), "{exit:?}");
}

async fn channel(service: &Service) -> Channel {
    Endpoint::from_shared(format!("http://{}", service.ready.address))
        .unwrap()
        .connect_timeout(START)
        .connect()
        .await
        .expect("connect to owner")
}

async fn connect(service: &Service) -> Client {
    ByteStreamClient::new(channel(service).await)
        .max_encoding_message_size(FRAME + 256)
        .max_decoding_message_size(FRAME + 16)
}

fn request<T>(message: T) -> Request<T> {
    let mut request = Request::new(message);
    request.set_timeout(RPC);
    request
}

async fn upload(client: &mut Client, blob: Blob, name: &str) -> Result<i64, tonic::Status> {
    let stream = (0..blob.len()).step_by(FRAME).map({
        let name = format!("uploads/interrupted/{name}");
        move |at| {
            let mut data = vec![0; (blob.len() - at).min(FRAME)];
            blob.fill(at, &mut data);
            WriteRequest {
                resource_name: if at == 0 { name.clone() } else { String::new() },
                write_offset: at as i64,
                finish_write: at + data.len() == blob.len(),
                data,
            }
        }
    });
    let response = timeout(RPC, client.write(request(tokio_stream::iter(stream))))
        .await
        .expect("write deadline")?;
    Ok(response.into_inner().committed_size)
}

async fn verify(client: &mut Client, blob: Blob, name: &str) {
    timeout(RPC, async {
        let mut response = client
            .read(request(ReadRequest {
                resource_name: name.to_owned(),
                ..Default::default()
            }))
            .await
            .expect("read acknowledged blob")
            .into_inner();
        let mut offset = 0;
        let mut frame = [0; FRAME];
        while let Some(message) = response.message().await.expect("complete read stream") {
            let bytes = message.data;
            assert!(!bytes.is_empty() && bytes.len() <= FRAME);
            assert!(offset + bytes.len() <= blob.len());
            let expected = &mut frame[..bytes.len()];
            blob.fill(offset, expected);
            assert!(&bytes[..] == expected, "wrong bytes at offset {offset}");
            offset += bytes.len();
        }
        assert_eq!(offset, blob.len());
    })
    .await
    .expect("read deadline");
}

fn evidence(path: &Path) -> (u64, [u8; 32]) {
    let mut file = File::open(path).unwrap();
    let size = file.metadata().unwrap().len();
    let mut hash = Sha256::new();
    let mut frame = [0; FRAME];
    for at in (0..size).step_by(FRAME) {
        let bytes = &mut frame[..(size - at).min(FRAME as u64) as usize];
        file.read_exact(bytes).unwrap();
        hash.update(bytes);
    }
    (size, hash.finalize().into())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn interrupted_append_recovers_only_after_the_committed_prefix_authenticates() {
    let root = TestRoot::new().unwrap();
    let dir = root.store("interrupted").unwrap();
    let payload = dir.join("payload.v1.seg");
    let prior = Blob::Prior.name();
    let candidate = Blob::Candidate.name();
    let original = root.start(owner(&root, &dir, false), START).unwrap();
    let mut client = connect(&original).await;
    for _ in 0..2 {
        assert_eq!(
            upload(&mut client, Blob::Prior, &prior).await.unwrap(),
            Blob::Prior.len() as i64
        );
    }
    assert_eq!(fs::metadata(&payload).unwrap().len(), PRIOR_PHYSICAL as u64);
    drop(client);
    stop(original);

    let mut interrupted = root.start(limited_owner(&dir, false), START).unwrap();
    let mut client = connect(&interrupted).await;
    assert!(
        upload(&mut client, Blob::Candidate, &candidate)
            .await
            .is_err()
    );
    drop(client);
    let exit = interrupted.terminate(STOP).expect("reap interrupted owner");
    assert_file_size_signal(&exit);
    assert_eq!(fs::metadata(&payload).unwrap().len(), LIMIT as u64);

    let file = OpenOptions::new().write(true).open(&payload).unwrap();
    file.write_all_at(b"x", 0).unwrap();
    file.sync_all().unwrap();
    let damaged = evidence(&payload);
    let Err(error) = root.start(owner(&root, &dir, true), START) else {
        panic!("strict reopen accepted a damaged committed chunk");
    };
    assert!(error.cleanup_error.is_none(), "{error}");
    let exit = error.exit.expect("startup refusal must exit");
    assert_eq!(exit.status.code(), Some(1), "{exit:?}");
    assert!(exit.stdout.is_empty(), "{exit:?}");
    assert!(exit.stderr.contains("chunk digest mismatch"), "{exit:?}");
    assert_eq!(
        evidence(&payload),
        damaged,
        "refusal modified segment evidence"
    );
    file.write_all_at(&[7], 0).unwrap();
    file.sync_all().unwrap();
    drop(file);

    let recovered = root.start(owner(&root, &dir, true), START).unwrap();
    assert_eq!(fs::metadata(&payload).unwrap().len(), PRIOR_PHYSICAL as u64);
    let mut client = connect(&recovered).await;
    verify(&mut client, Blob::Prior, &prior).await;
    let unpublished = timeout(
        RPC,
        client.query_write_status(request(QueryWriteStatusRequest {
            resource_name: format!("uploads/interrupted/{candidate}"),
        })),
    )
    .await
    .expect("write status deadline")
    .expect_err("interrupted upload was published");
    assert_eq!(unpublished.code(), Code::NotFound);
    assert_eq!(
        upload(&mut client, Blob::Candidate, &candidate)
            .await
            .unwrap(),
        SIZE as i64
    );
    assert_eq!(fs::metadata(&payload).unwrap().len(), CAPACITY as u64);
    drop(client);
    stop(recovered);

    let reopened = root.start(owner(&root, &dir, true), START).unwrap();
    let mut client = connect(&reopened).await;
    verify(&mut client, Blob::Prior, &prior).await;
    verify(&mut client, Blob::Candidate, &candidate).await;
    drop(client);
    stop(reopened);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failed_append_fences_writes_but_retains_verified_large_reads() {
    let root = TestRoot::new().unwrap();
    let dir = root.store("fenced-live-owner").unwrap();
    let payload = dir.join("payload.v1.seg");
    let prior = Blob::LargePrior.name();
    let candidate = Blob::Candidate.name();
    let deduplicated = Blob::Prior.name();
    let with_action_headroom = |mut command: Command| {
        command
            .env("FORGE_MAX_BYTES", (CAPACITY + 4096).to_string())
            .env(
                "FORGE_MAX_PARTS",
                (LARGE_PRIOR_SIZE / CHUNK + SIZE.div_ceil(CHUNK) + 4).to_string(),
            )
            .env("FORGE_MAX_OBJECTS", "4");
        command
    };
    let original = root
        .start(with_action_headroom(owner(&root, &dir, false)), START)
        .unwrap();
    let mut client = connect(&original).await;
    assert_eq!(
        upload(&mut client, Blob::LargePrior, &prior).await.unwrap(),
        LARGE_PRIOR_SIZE as i64
    );
    assert_eq!(fs::metadata(&payload).unwrap().len(), PRIOR_PHYSICAL as u64);

    let action_input = b"large output before write fence";
    let action = api::Digest {
        hash: format!("{:x}", Sha256::digest(action_input)),
        size_bytes: action_input.len() as i64,
    };
    let result = api::ActionResult {
        stdout_digest: Some(api::Digest {
            hash: prior.split('/').nth(1).unwrap().to_owned(),
            size_bytes: LARGE_PRIOR_SIZE as i64,
        }),
        ..Default::default()
    };
    let mut actions = api::action_cache_client::ActionCacheClient::new(channel(&original).await);
    let updated = timeout(
        RPC,
        actions.update_action_result(request(api::UpdateActionResultRequest {
            action_digest: Some(action.clone()),
            action_result: Some(result.clone()),
            ..Default::default()
        })),
    )
    .await
    .expect("action update deadline")
    .expect("publish prior action");
    assert_eq!(updated.into_inner(), result);
    drop((client, actions));
    stop(original);

    let fenced = root
        .start(with_action_headroom(limited_owner(&dir, true)), START)
        .unwrap();
    let mut client = connect(&fenced).await;
    // The candidate's entire scratch fits below LIMIT. The segment reaches
    // that limit only after an actual partial append to the committed prefix.
    let error = upload(&mut client, Blob::Candidate, &candidate)
        .await
        .unwrap_err();
    assert_eq!(error.code(), Code::Internal, "{error}");
    assert_eq!(fs::metadata(&payload).unwrap().len(), LIMIT as u64);
    let query = |name: &str| {
        request(QueryWriteStatusRequest {
            resource_name: format!("uploads/interrupted/{name}"),
        })
    };
    let committed = timeout(RPC, client.query_write_status(query(&prior)))
        .await
        .expect("prior status deadline")
        .expect("prior upload still committed")
        .into_inner();
    assert!(committed.complete);
    assert_eq!(committed.committed_size, LARGE_PRIOR_SIZE as i64);
    assert_eq!(
        timeout(RPC, client.query_write_status(query(&candidate)))
            .await
            .expect("candidate status deadline")
            .unwrap_err()
            .code(),
        Code::NotFound,
    );
    assert_eq!(
        timeout(
            RPC,
            client.read(request(ReadRequest {
                resource_name: candidate,
                ..Default::default()
            }))
        )
        .await
        .expect("candidate read deadline")
        .unwrap_err()
        .code(),
        Code::NotFound,
    );

    // This distinct three-chunk manifest reuses only the prior object's
    // extents. The file-size limit alone cannot prevent its admission.
    let error = upload(&mut client, Blob::Prior, &deduplicated)
        .await
        .unwrap_err();
    assert_eq!(error.code(), Code::Internal, "{error}");
    assert_eq!(
        timeout(RPC, client.query_write_status(query(&deduplicated)))
            .await
            .expect("deduplicated upload status deadline")
            .unwrap_err()
            .code(),
        Code::NotFound,
    );
    assert_eq!(fs::metadata(&payload).unwrap().len(), LIMIT as u64);

    verify(&mut client, Blob::LargePrior, &prior).await;
    let mut actions = api::action_cache_client::ActionCacheClient::new(channel(&fenced).await);
    let recovered = timeout(
        RPC,
        actions.get_action_result(request(api::GetActionResultRequest {
            action_digest: Some(action),
            ..Default::default()
        })),
    )
    .await
    .expect("action read deadline")
    .expect("prior action remains readable");
    assert_eq!(recovered.into_inner(), result);
    drop((client, actions));
    stop(fenced);
}
