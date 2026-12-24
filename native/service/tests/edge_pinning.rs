//! Restart an action authority on the same port while the edge stays live.
#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

#[path = "../../tests/support/cas_dir.rs"]
mod cas_dir;
#[path = "../examples/growth-load/process.rs"]
mod process;

mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

#[allow(clippy::doc_lazy_continuation)] // Upstream protobuf comments.
pub mod wire {
    tonic::include_proto!("api");
}

use process::Process;
use sha2::{Digest as _, Sha256};
use std::{
    fs::{self, File, TryLockError},
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    process::Command,
    time::Duration,
};
use tokio::time::{sleep, timeout};
use tonic::{
    Code, Status,
    transport::{Channel, Endpoint},
};
use wire::build::bazel::remote::execution::v2::{
    self as api, action_cache_client::ActionCacheClient,
    content_addressable_storage_client::ContentAddressableStorageClient,
};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
type Actions = ActionCacheClient<Channel>;
const START: Duration = Duration::from_secs(10);
const RPC: Duration = Duration::from_secs(7);
const RECONNECT: Duration = Duration::from_secs(12);
const WRONG_PIN: &str = "wrong storage member";
const COMMON: &[u8] = b"shared stdout dependency";
const OUTAGE: &[u8] = b"CAS written with no authority listener";
const WRONG_CLUSTER: &[u8] = b"CAS written while another cluster serves the authority port";
const WRONG_OWNER: &[u8] = b"CAS written while an owner serves the authority port";
const STRICT_RETRY: &[u8] = b"CAS retried after the third replica returns";
const KEY: &[u8] = b"action shared by original and replacement authorities";
const NEW_KEY: &[u8] = b"action that a refused update must not create";

fn command() -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    cmd.env_clear()
        .env("FORGE_MAX_BYTES", (1 << 20).to_string())
        .env("FORGE_MAX_OBJECTS", "64")
        .env("FORGE_MAX_PARTS", "64");
    cmd
}

fn owner(dir: &Path, port: u16) -> Command {
    let mut cmd = command();
    cmd.arg(dir).arg(port.to_string());
    cmd
}

fn cluster(dir: &Path, port: u16, [a, b, c]: [u16; 3]) -> Command {
    let mut cmd = command();
    cmd.arg("cluster")
        .arg(dir)
        .arg(port.to_string())
        .arg(format!("{a},{b},{c}"));
    cmd
}

fn edge(dir: &Path, authority_port: u16) -> Command {
    let mut cmd = command();
    cmd.arg("cluster-edge")
        .arg(dir)
        .arg("0")
        .arg(authority_port.to_string());
    cmd
}

async fn serve(root: &Path, mut cmd: Command, port: u16) -> Result<(Process, u16)> {
    let mut child = Process::start(&mut cmd, root)?;
    let port = timeout(START, child.ready(port)).await??;
    Ok((child, port))
}

async fn stop(mut child: Process) -> Result<()> {
    child.terminate()?;
    timeout(START, child.wait()).await??;
    Ok(())
}

async fn refused_start(root: &Path, mut cmd: Command) -> Result<()> {
    let mut child = Process::start(&mut cmd, root)?;
    let error = timeout(START, child.wait())
        .await?
        .expect_err("edge accepted an invalid startup");
    assert!(
        error.to_string().contains("stdout: \nstderr:"),
        "refused edge announced readiness: {error}",
    );
    Ok(())
}

async fn topology(root: &Path, dir: &Path, [a, b, c]: [u16; 3]) -> Result<()> {
    let mut child = Process::start(command().arg("inspect-cluster").arg(dir), root)?;
    let report = timeout(START, child.wait()).await??;
    assert_eq!(
        report.trim(),
        format!("generation=1\ngroup=0 ports={a},{b},{c} weight=1 buckets=65536"),
    );
    Ok(())
}

fn digest(bytes: &[u8]) -> api::Digest {
    api::Digest {
        hash: format!("{:x}", Sha256::digest(bytes)),
        size_bytes: bytes.len() as i64,
    }
}

fn channel(port: u16) -> Channel {
    Endpoint::from_shared(format!("http://127.0.0.1:{port}"))
        .unwrap()
        .connect_timeout(Duration::from_secs(2))
        .timeout(RPC)
        .connect_lazy()
}

async fn put_cas(port: u16, bytes: &[u8]) -> std::result::Result<(), Status> {
    let digest = digest(bytes);
    let mut client = ContentAddressableStorageClient::new(channel(port));
    let reply = client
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
        panic!("expected one CAS write result");
    };
    assert_eq!(item.digest.as_ref(), Some(&digest));
    check_status(item.status.as_ref().map(|status| status.code))
}

fn check_status(status: Option<i32>) -> std::result::Result<(), Status> {
    let code = Code::from_i32(status.unwrap_or(0));
    if code == Code::Ok {
        Ok(())
    } else {
        Err(Status::new(code, "CAS item refused"))
    }
}

async fn get_cas(port: u16, bytes: &[u8]) -> std::result::Result<(), Status> {
    let digest = digest(bytes);
    let mut client = ContentAddressableStorageClient::new(channel(port));
    let reply = client
        .batch_read_blobs(api::BatchReadBlobsRequest {
            digest_function: 1,
            digests: vec![digest.clone()],
            ..Default::default()
        })
        .await?
        .into_inner();
    let [item] = reply.responses.as_slice() else {
        panic!("expected one CAS read result");
    };
    assert_eq!(item.digest.as_ref(), Some(&digest));
    assert_eq!(item.compressor, 0);
    let status = check_status(item.status.as_ref().map(|status| status.code));
    if status.is_err() {
        assert!(item.data.is_empty(), "failed CAS read returned bytes");
    }
    status?;
    assert_eq!(item.data.as_ref(), bytes);
    Ok(())
}

async fn verify_cas(edge_port: u16, ports: [u16; 3], bytes: &[u8]) -> Result<()> {
    put_cas(edge_port, bytes).await?;
    verify_copies(edge_port, ports, bytes).await
}

async fn verify_copies(edge_port: u16, ports: [u16; 3], bytes: &[u8]) -> Result<()> {
    get_cas(edge_port, bytes).await?;
    for port in ports {
        get_cas(port, bytes).await?;
    }
    Ok(())
}

fn result(exit_code: i32, stdout: &[u8]) -> api::ActionResult {
    api::ActionResult {
        exit_code,
        stdout_digest: Some(digest(stdout)),
        ..Default::default()
    }
}

async fn get_action(
    client: &mut Actions,
    key: &[u8],
) -> std::result::Result<api::ActionResult, Status> {
    Ok(client
        .get_action_result(api::GetActionResultRequest {
            action_digest: Some(digest(key)),
            digest_function: 1,
            ..Default::default()
        })
        .await?
        .into_inner())
}

async fn put_action(
    client: &mut Actions,
    key: &[u8],
    value: &api::ActionResult,
) -> std::result::Result<api::ActionResult, Status> {
    Ok(client
        .update_action_result(api::UpdateActionResultRequest {
            action_digest: Some(digest(key)),
            action_result: Some(value.clone()),
            digest_function: 1,
            ..Default::default()
        })
        .await?
        .into_inner())
}

fn expect_code<T: std::fmt::Debug>(result: std::result::Result<T, Status>, code: Code) -> Status {
    let error = result.expect_err("unexpected successful response");
    assert_eq!(error.code(), code, "{error}");
    error
}

async fn refused_actions(
    persistent: &mut Actions,
    edge_port: u16,
    wrong_listener: bool,
) -> Result<()> {
    let forged = result(99, COMMON);
    if wrong_listener {
        // Wait for a refusal from the replacement's admission layer. A
        // transport error while reconnecting does not prove the pin worked.
        timeout(RECONNECT, async {
            loop {
                let status = expect_code(get_action(persistent, KEY).await, Code::Unavailable);
                if status.message() == WRONG_PIN {
                    break;
                }
                sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .map_err(|_| "the replacement listener never returned a pin refusal through the edge")?;
    } else {
        expect_code(get_action(persistent, KEY).await, Code::Unavailable);
    }
    let update = expect_code(
        put_action(persistent, KEY, &forged).await,
        Code::Unavailable,
    );
    // A new downstream connection must enforce the same upstream pin.
    let mut fresh = Actions::new(channel(edge_port));
    let read = expect_code(get_action(&mut fresh, KEY).await, Code::Unavailable);
    let insert = expect_code(
        put_action(&mut fresh, NEW_KEY, &forged).await,
        Code::Unavailable,
    );
    if wrong_listener {
        for status in [update, read, insert] {
            assert_eq!(status.message(), WRONG_PIN);
        }
    }
    Ok(())
}

async fn intact(client: &mut Actions, wanted: &api::ActionResult) -> Result<()> {
    assert_eq!(&get_action(client, KEY).await?, wanted);
    expect_code(get_action(client, NEW_KEY).await, Code::NotFound);
    Ok(())
}

async fn check_reconnect(client: &mut Actions, wanted: &api::ActionResult) -> Result<()> {
    timeout(RECONNECT, async {
        loop {
            match get_action(client, KEY).await {
                Ok(value) => {
                    assert_eq!(&value, wanted);
                    return Ok::<(), Status>(());
                }
                Err(error) if error.code() == Code::Unavailable => {
                    sleep(Duration::from_millis(50)).await;
                }
                Err(error) => return Err(error),
            }
        }
    })
    .await??;
    Ok(())
}

fn store(root: &Path, name: &str) -> PathBuf {
    let path = root.join(name);
    fs::create_dir(&path).expect("create fixture store");
    path
}

fn verify_shared_lock(placement: &Path) -> Result<()> {
    let file = File::open(placement)?;
    assert!(
        matches!(file.try_lock(), Err(TryLockError::WouldBlock)),
        "edge lost the placement fence"
    );
    file.try_lock_shared()?;
    Ok(())
}

async fn exercise() -> Result<()> {
    let temp = cas_dir::Dir::new();
    let root = &temp.0;
    fs::set_permissions(root, fs::Permissions::from_mode(0o700))?;
    let authority_dir = store(root, "authority");
    let other_dir = store(root, "other-cluster");
    let standalone_dir = store(root, "standalone");
    let owner_dirs = ["owner-0", "owner-1", "owner-2"].map(|name| store(root, name));
    let mut owners = Vec::with_capacity(3);
    let mut ports = [0; 3];
    for (index, dir) in owner_dirs.iter().enumerate() {
        let (child, port) = serve(root, owner(dir, 0), 0).await?;
        owners.push(child);
        ports[index] = port;
    }
    let (authority, authority_port) = serve(root, cluster(&authority_dir, 0, ports), 0).await?;
    let (other, other_port) = serve(root, cluster(&other_dir, 0, ports), 0).await?;

    let original = result(11, COMMON);
    let decoy = result(22, COMMON);
    let standalone = result(33, COMMON);

    put_cas(authority_port, COMMON).await?;
    let mut other_client = Actions::new(channel(other_port));
    assert_eq!(put_action(&mut other_client, KEY, &decoy).await?, decoy);
    intact(&mut other_client, &decoy).await?;
    drop(other_client);
    stop(other).await?;
    stop(authority).await?;
    topology(root, &authority_dir, ports).await?;
    topology(root, &other_dir, ports).await?;
    let (authority, _) = serve(
        root,
        cluster(&authority_dir, authority_port, ports),
        authority_port,
    )
    .await?;

    let placement = authority_dir.join("placement.v1");
    let unenrolled = store(root, "unenrolled");
    fs::copy(&placement, unenrolled.join("placement.v1"))?;
    refused_start(root, edge(&unenrolled, authority_port)).await?;
    assert!(!unenrolled.join("members.v1").try_exists()?);

    let mut degraded = edge(&authority_dir, authority_port);
    degraded.env("FORGE_MIRROR_ACKS", "2");
    refused_start(root, degraded).await?;
    let mut edge_command = edge(&authority_dir, authority_port);
    edge_command
        .env("FORGE_CLUSTER_PARALLEL", "1")
        .env("FORGE_CLUSTER_READ_FALLBACK", "1");
    let (edge_process, edge_port) = serve(root, edge_command, 0).await?;
    let mut persistent = Actions::new(channel(edge_port));
    assert_eq!(put_action(&mut persistent, KEY, &original).await?, original);
    intact(&mut Actions::new(channel(authority_port)), &original).await?;

    stop(authority).await?;
    verify_shared_lock(&placement)?;
    refused_start(root, edge(&authority_dir, authority_port)).await?;
    refused_actions(&mut persistent, edge_port, false).await?;
    verify_cas(edge_port, ports, OUTAGE).await?;

    // Strict CAS cannot acknowledge a fresh object with only two owners up.
    stop(owners.pop().unwrap()).await?;
    get_cas(edge_port, COMMON).await?;
    expect_code(put_cas(edge_port, STRICT_RETRY).await, Code::Unavailable);
    let (returned, _) = serve(root, owner(&owner_dirs[2], ports[2]), ports[2]).await?;
    owners.push(returned);
    timeout(RECONNECT, async {
        loop {
            match put_cas(edge_port, STRICT_RETRY).await {
                Ok(()) => return Ok::<(), Status>(()),
                Err(error) if error.code() == Code::Unavailable => {
                    sleep(Duration::from_millis(50)).await;
                }
                Err(error) => return Err(error),
            }
        }
    })
    .await??;
    verify_copies(edge_port, ports, STRICT_RETRY).await?;

    let (other, _) = serve(
        root,
        cluster(&other_dir, authority_port, ports),
        authority_port,
    )
    .await?;
    let mut replacement_client = Actions::new(channel(authority_port));
    intact(&mut replacement_client, &decoy).await?;
    refused_actions(&mut persistent, edge_port, true).await?;
    intact(&mut replacement_client, &decoy).await?;
    verify_cas(edge_port, ports, WRONG_CLUSTER).await?;
    drop(replacement_client);
    stop(other).await?;

    let (rogue, _) = serve(root, owner(&standalone_dir, authority_port), authority_port).await?;
    put_cas(authority_port, COMMON).await?;
    let mut replacement_client = Actions::new(channel(authority_port));
    assert_eq!(
        put_action(&mut replacement_client, KEY, &standalone).await?,
        standalone
    );
    intact(&mut replacement_client, &standalone).await?;
    refused_actions(&mut persistent, edge_port, true).await?;
    intact(&mut replacement_client, &standalone).await?;
    verify_cas(edge_port, ports, WRONG_OWNER).await?;
    expect_code(get_cas(authority_port, WRONG_OWNER).await, Code::NotFound);
    drop(replacement_client);
    stop(rogue).await?;
    verify_shared_lock(&placement)?;

    let (authority, _) = serve(
        root,
        cluster(&authority_dir, authority_port, ports),
        authority_port,
    )
    .await?;
    check_reconnect(&mut persistent, &original).await?;
    intact(&mut persistent, &original).await?;
    let mut original_client = Actions::new(channel(authority_port));
    intact(&mut original_client, &original).await?;
    let after = result(44, WRONG_OWNER);
    assert_eq!(put_action(&mut persistent, KEY, &after).await?, after);
    intact(&mut original_client, &after).await?;
    intact(&mut Actions::new(channel(edge_port)), &after).await?;
    for bytes in [COMMON, OUTAGE, STRICT_RETRY, WRONG_CLUSTER, WRONG_OWNER] {
        get_cas(edge_port, bytes).await?;
    }

    drop(persistent);
    drop(original_client);
    stop(edge_process).await?;
    stop(authority).await?;
    File::open(&placement)?.try_lock()?;
    for child in owners {
        stop(child).await?;
    }
    Ok(())
}

#[tokio::test]
async fn action_pin_survives_authority_port_reuse() -> Result<()> {
    timeout(Duration::from_secs(90), exercise()).await?
}
