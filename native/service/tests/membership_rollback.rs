//! Replay a genuine old membership file against the current action authority.
#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

#[path = "../../tests/support/cas_dir.rs"]
mod cas_dir;
#[path = "../examples/growth-load/process.rs"]
mod process;

mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

#[allow(clippy::doc_lazy_continuation)]
pub mod wire {
    include!(concat!(env!("OUT_DIR"), "/api.rs"));
}

use forge_service::store::Store;
use process::Process;
use sha2::{Digest as _, Sha256};
use std::{
    fs,
    net::{Ipv4Addr, TcpListener},
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    process::Command,
    time::Duration,
};
use tokio::time::timeout;
use tonic::transport::Endpoint;
use wire::build::bazel::remote::execution::v2::{
    self as api, action_cache_client::ActionCacheClient,
    content_addressable_storage_client::ContentAddressableStorageClient,
};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
const LIMIT: Duration = Duration::from_secs(10);
const MAX_BYTES: u64 = 128 << 10;
const MAX_ROWS: u64 = 64;
const BEFORE: [u8; 4096] = [0; 4096];
const AFTER: [u8; 4096] = [1; 4096];
const STALE: &str = "stale or conflicting membership in action directory";

fn command() -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    cmd.env_clear()
        .env("FORGE_MAX_BYTES", MAX_BYTES.to_string())
        .env("FORGE_MAX_OBJECTS", MAX_ROWS.to_string())
        .env("FORGE_MAX_PARTS", MAX_ROWS.to_string());
    cmd
}

fn triple(ports: &[u16]) -> String {
    let [a, b, c] = ports else { unreachable!() };
    format!("{a},{b},{c}")
}

fn router(authority: &Path, ports: &[u16]) -> Command {
    let mut cmd = command();
    cmd.arg("cluster")
        .arg(authority)
        .arg("0")
        .args(ports.as_chunks::<3>().0.iter().map(|p| triple(p)));
    cmd
}

async fn serve(root: &Path, cmd: &mut Command, port: u16) -> Result<(Process, u16)> {
    let mut process = Process::start(cmd, root)?;
    let actual = timeout(LIMIT, process.ready(port)).await??;
    Ok((process, actual))
}

async fn stop(mut process: Process) -> Result<()> {
    process.terminate()?;
    timeout(LIMIT, process.wait()).await??;
    Ok(())
}

async fn owner(root: &Path, dir: &Path, port: u16) -> Result<(Process, u16)> {
    serve(root, command().arg(dir).arg(port.to_string()), port).await
}

async fn owners(root: &Path, dirs: &[PathBuf], ports: &[u16]) -> Result<(Vec<Process>, Vec<u16>)> {
    let mut processes = Vec::new();
    let mut bound = Vec::new();
    assert_eq!(dirs.len(), ports.len());
    for (dir, &port) in dirs.iter().zip(ports) {
        let (process, actual) = owner(root, dir, port).await?;
        processes.push(process);
        bound.push(actual);
    }
    Ok((processes, bound))
}

fn digest(bytes: &[u8]) -> api::Digest {
    api::Digest {
        hash: format!("{:x}", Sha256::digest(bytes)),
        size_bytes: bytes.len() as i64,
    }
}

fn endpoint(port: u16) -> Endpoint {
    Endpoint::from_shared(format!("http://127.0.0.1:{port}"))
        .unwrap()
        .connect_timeout(LIMIT)
        .timeout(LIMIT)
}

async fn put(port: u16, bytes: &[u8]) -> Result<()> {
    let digest = digest(bytes);
    let mut cas = ContentAddressableStorageClient::new(endpoint(port).connect_lazy());
    let reply = cas
        .batch_update_blobs(api::BatchUpdateBlobsRequest {
            digest_function: 1,
            requests: vec![api::batch_update_blobs_request::Request {
                digest: Some(digest.clone()),
                data: bytes.to_vec(),
                ..Default::default()
            }],
            ..Default::default()
        })
        .await?
        .into_inner();
    let [item] = reply.responses.as_slice() else {
        panic!("unexpected upload result: {reply:?}")
    };
    assert_eq!(item.digest.as_ref(), Some(&digest));
    assert_eq!(item.status.as_ref().map_or(0, |status| status.code), 0);
    Ok(())
}

async fn verify(port: u16, artifacts: [&[u8]; 2]) -> Result<()> {
    let mut cas = ContentAddressableStorageClient::new(endpoint(port).connect_lazy());
    let digests = artifacts.map(digest);
    let reply = cas
        .batch_read_blobs(api::BatchReadBlobsRequest {
            digest_function: 1,
            digests: digests.to_vec(),
            ..Default::default()
        })
        .await?
        .into_inner();
    assert_eq!(reply.responses.len(), artifacts.len());
    for ((reply, bytes), digest) in reply.responses.iter().zip(artifacts).zip(digests) {
        assert_eq!(reply.digest.as_ref(), Some(&digest));
        assert_eq!(reply.status.as_ref().map_or(0, |status| status.code), 0);
        assert_eq!(reply.compressor, 0);
        assert_eq!(reply.data.as_ref(), bytes);
    }
    Ok(())
}

#[tokio::test]
async fn current_action_authority_rejects_a_restored_membership() -> Result<()> {
    timeout(Duration::from_secs(75), exercise()).await?
}

async fn exercise() -> Result<()> {
    let root = cas_dir::Dir::new();
    let path = &root.0;
    fs::set_permissions(path, fs::Permissions::from_mode(0o700))?;
    let authority = path.join("actions");
    let replacement = path.join("replacement");
    let dirs: Vec<_> = (0..6).map(|i| path.join(format!("owner-{i}"))).collect();
    for dir in dirs.iter().chain([&authority, &replacement]) {
        fs::create_dir(dir)?;
    }
    let membership = authority.join("members.v1");
    let (initial, mut ports) = owners(path, &dirs[..3], &[0; 3]).await?;
    let (first_router, port) = serve(path, &mut router(&authority, &ports), 0).await?;
    put(port, &BEFORE).await?;
    let old = fs::read(&membership)?;
    let reserved: Vec<_> = (0..3)
        .map(|_| TcpListener::bind((Ipv4Addr::LOCALHOST, 0)))
        .collect::<std::io::Result<_>>()?;
    let proposed: Vec<_> = reserved
        .iter()
        .map(|socket| socket.local_addr().map(|addr| addr.port()))
        .collect::<std::io::Result<_>>()?;
    stop(first_router).await?;
    for owner in initial {
        stop(owner).await?;
    }

    let mut grow = command();
    grow.arg("grow")
        .arg(&authority)
        .arg("2")
        .arg(triple(&proposed))
        .args(&dirs);
    let report = timeout(LIMIT, Process::start(&mut grow, path)?.wait()).await??;
    assert_eq!(
        report.trim(),
        "generation=2 scanned_entries=3 moved_objects=1 logical_bytes=4096 copies=3 caught_up=1"
    );
    let current = fs::read(&membership)?;
    assert_ne!(current, old);

    let (mut all, _) = owners(path, &dirs[..3], &ports).await?;
    for ((reserve, dir), port) in reserved.into_iter().zip(&dirs[3..]).zip(proposed) {
        drop(reserve);
        all.push(owner(path, dir, port).await?.0);
        ports.push(port);
    }
    let (grown_router, port) = serve(path, &mut router(&authority, &ports), 0).await?;
    put(port, &AFTER).await?;
    let action_key = digest(b"post-growth action");
    let action = api::ActionResult {
        stdout_digest: Some(digest(&BEFORE)),
        stderr_digest: Some(digest(&AFTER)),
        ..Default::default()
    };
    let mut actions = ActionCacheClient::new(endpoint(port).connect_lazy());
    assert_eq!(
        actions
            .update_action_result(api::UpdateActionResultRequest {
                action_digest: Some(action_key.clone()),
                action_result: Some(action.clone()),
                digest_function: 1,
                ..Default::default()
            })
            .await?
            .into_inner(),
        action
    );
    drop(actions);
    stop(grown_router).await?;
    for owner in all {
        stop(owner).await?;
    }

    let key = Sha256::digest(AFTER).into();
    for (i, dir) in dirs.iter().enumerate() {
        let owner = Store::open(dir, MAX_BYTES, MAX_ROWS, MAX_ROWS)?;
        let copy = owner.get(key, AFTER.len() as u64)?;
        assert_eq!(copy.as_deref(), (i >= 3).then_some(AFTER.as_slice()));
    }

    // Keep the post-cutover action DB and all six owners intact. The old
    // file has its genuine generation-one checksum and identities.
    fs::write(&membership, &old)?;
    let mut rebuild = command();
    rebuild
        .arg("rebuild")
        .arg(&authority)
        .arg(ports[0].to_string())
        .args([&dirs[1], &dirs[2], &replacement]);
    let error = timeout(LIMIT, Process::start(&mut rebuild, path)?.wait())
        .await?
        .unwrap_err();
    assert!(
        error.to_string().contains(STALE),
        "unexpected rebuild result: {error}"
    );
    assert!(fs::read_dir(&replacement)?.next().is_none());
    assert_eq!(fs::read(&membership)?, old);

    let (all, _) = owners(path, &dirs, &ports).await?;
    let mut stale = Process::start(&mut router(&authority, &ports[..3]), path)?;
    let error = timeout(LIMIT, stale.ready(0)).await?.unwrap_err();
    assert!(
        error.to_string().contains(STALE),
        "unexpected stale router result: {error}"
    );
    drop(stale);
    assert_eq!(fs::read(&membership)?, old);

    fs::write(&membership, &current)?;
    let (restored, port) = serve(path, &mut router(&authority, &ports), 0).await?;
    verify(port, [&BEFORE, &AFTER]).await?;
    let mut actions = ActionCacheClient::new(endpoint(port).connect_lazy());
    let result = actions
        .get_action_result(api::GetActionResultRequest {
            action_digest: Some(action_key),
            digest_function: 1,
            ..Default::default()
        })
        .await?
        .into_inner();
    assert_eq!(result, action);
    drop(actions);
    stop(restored).await?;
    for owner in all {
        stop(owner).await?;
    }
    Ok(())
}
