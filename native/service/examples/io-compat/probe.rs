use crate::{
    Result,
    rpc::{Blob, Client, RPC_TIMEOUT, digest, expect_code},
    support::{Service, TestRoot},
    wire::{
        build::bazel::remote::execution::v2 as api,
        google::bytestream::{ReadRequest, byte_stream_client::ByteStreamClient},
    },
};
use sha2::{Digest, Sha256};
use std::{
    ffi::OsString,
    fs::{File, OpenOptions},
    io::{self, Read},
    os::unix::fs::{FileExt, MetadataExt},
    path::{Path, PathBuf},
    process::Command,
    time::Duration,
};
use tokio::time::timeout;
use tonic::{
    Code, Request,
    transport::{Channel, Endpoint},
};

const USAGE: &str = "io-compat BASELINE_FORGE_SERVICE CANDIDATE_FORGE_SERVICE";
const START: Duration = Duration::from_secs(10);
const SMALL: usize = 128 << 10;
const LARGE: usize = 5 * (256 << 10) + 29;
const MAX_PAYLOAD: u64 = 4 << 20;
const READ_FRAME: usize = 64 << 10;
type Streams = ByteStreamClient<Channel>;

// Computed independently with Python hashlib over the xorshift32 byte
// stream. The segment contains the three distinct objects in put order.
const FIXTURES: [(u32, usize, &str); 3] = [
    (
        3,
        LARGE,
        "48564b27831c60e23dd40bb183ca36f5c70cf568cd923086d90a1c67f9848f4c",
    ),
    (
        1,
        SMALL,
        "9d03c272c7957c0c8b39336eba2eb812959f4dc9f7328e1f20c9d7aa50d332f0",
    ),
    (
        2,
        SMALL,
        "56798277e1c3a5e212f35dc3190922245dc3ddefe580570f0744e9b38241322f",
    ),
];
const SEGMENT_HASH: &str = "a86ffd7430b443dd655a91baa0f56c453c31f22ccee43e4cd2df93927bb6aaea";
const SEGMENT_LEN: u64 = (LARGE + 2 * SMALL) as u64;

fn sample((mut state, len, expected): (u32, usize, &str)) -> Result<Blob> {
    let blob = Blob::new(
        (0..len)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 17;
                state ^= state << 5;
                state as u8
            })
            .collect(),
    );
    if blob.digest.hash != expected {
        return Err(format!(
            "fixture digest mismatch: expected {expected}, got {}",
            blob.digest.hash
        )
        .into());
    }
    Ok(blob)
}

fn executable(input: &Path) -> Result<(PathBuf, (u64, u64))> {
    let path = input.canonicalize()?;
    let metadata = path.metadata()?;
    if !metadata.is_file() || metadata.mode() & 0o111 == 0 {
        return Err(format!("expected an executable file at {}", path.display()).into());
    }
    Ok((path, (metadata.dev(), metadata.ino())))
}

fn open(root: &TestRoot, binary: &Path, dir: &Path, existing: bool) -> Result<Service> {
    let mut command = Command::new(binary);
    command
        .env_clear()
        .env("FORGE_MAX_BYTES", MAX_PAYLOAD.to_string())
        .arg(dir)
        .arg("0");
    if existing {
        command.env("FORGE_REQUIRE_EXISTING_STORE", "1");
    }
    Ok(root.start(command, START)?)
}

async fn stop(mut owner: Service) -> Result<()> {
    let exit = tokio::task::spawn_blocking(move || owner.terminate(START)).await??;
    if !exit.status.success() {
        return Err(format!("owner exited {}: {}", exit.status, exit.stderr).into());
    }
    Ok(())
}

async fn streams(owner: &Service) -> Result<Streams> {
    let endpoint = Endpoint::from_shared(format!("http://{}", owner.ready.address))?
        .connect_timeout(RPC_TIMEOUT)
        .timeout(RPC_TIMEOUT);
    let channel = timeout(RPC_TIMEOUT, endpoint.connect()).await??;
    Ok(Streams::new(channel).max_decoding_message_size(READ_FRAME + 16))
}

fn range(blob: &Blob, offset: usize, length: usize) -> Request<ReadRequest> {
    let mut request = Request::new(ReadRequest {
        resource_name: format!("blobs/{}/{}", blob.digest.hash, blob.digest.size_bytes),
        read_offset: offset as i64,
        read_limit: length as i64,
    });
    request.set_timeout(RPC_TIMEOUT);
    request
}

async fn check_range(
    client: &mut Streams,
    blob: &Blob,
    offset: usize,
    length: usize,
) -> Result<()> {
    let end = if length == 0 {
        blob.bytes.len()
    } else {
        (offset + length).min(blob.bytes.len())
    };
    timeout(RPC_TIMEOUT, async {
        let mut expected = &blob.bytes[offset..end];
        let mut body = client.read(range(blob, offset, length)).await?.into_inner();
        while let Some(frame) = body.message().await? {
            expected = expected
                .strip_prefix(frame.data.as_ref())
                .filter(|_| !frame.data.is_empty() && frame.data.len() <= READ_FRAME)
                .ok_or("range data differs from fixture")?;
        }
        if !expected.is_empty() {
            return Err("short range response".into());
        }
        Ok(())
    })
    .await?
}

fn check_payload(dir: &Path) -> Result<()> {
    let mut reader = File::open(dir.join("payload.v1.seg"))?.take(SEGMENT_LEN + 1);
    let mut hash = Sha256::new();
    let length = io::copy(&mut reader, &mut hash)?;
    let actual = format!("{:x}", hash.finalize());
    if length != SEGMENT_LEN || actual != SEGMENT_HASH {
        return Err(
            format!("unexpected persisted segment length {length} or digest {actual}").into(),
        );
    }
    Ok(())
}

fn corrupt_large_prefix(dir: &Path, large: &Blob) -> Result<()> {
    let payload = OpenOptions::new()
        .read(true)
        .write(true)
        .open(dir.join("payload.v1.seg"))?;
    let mut first = [0];
    payload.read_exact_at(&mut first, 0)?;
    if first[0] != large.bytes[0] {
        return Err("first write did not place the large object's prefix at offset zero".into());
    }
    payload.write_all_at(&[first[0] ^ 1], 0)?;
    payload.sync_data()?;
    Ok(())
}

async fn corrupt_range(owner: &Service, large: &Blob) -> Result<()> {
    let mut client = streams(owner).await?;
    // This is the reader process's first request, well past the damaged byte.
    let corrupt = timeout(RPC_TIMEOUT, async {
        let response = client
            .read(range(large, large.bytes.len() - 29, 29))
            .await?;
        response.into_inner().message().await.map(|_| ())
    })
    .await?;
    expect_code(corrupt, Code::DataLoss)
}

async fn check_direction(
    root: &TestRoot,
    dir: &Path,
    writer: &Path,
    reader: &Path,
    blobs: &[Blob; 3],
) -> Result<()> {
    let [large, left, right] = blobs;
    let expected = [large, left, right];
    let action_key = digest(b"io-compat deterministic action");
    let result = api::ActionResult {
        exit_code: 19,
        output_files: expected
            .iter()
            .enumerate()
            .map(|(i, blob)| api::OutputFile {
                path: format!("object-{i}"),
                digest: Some(blob.digest.clone()),
                ..Default::default()
            })
            .collect(),
        ..Default::default()
    };

    let owner = open(root, writer, dir, false)?;
    let client = Client::connect(&owner).await?;
    // Fill the start of the segment with the corruption target.
    client.put(&[large]).await?;
    client.put(&[left, right]).await?;
    if client.update(&action_key, &result).await? != result {
        return Err("writer returned a different action result".into());
    }
    drop(client);
    stop(owner).await?;
    check_payload(dir)?;

    let owner = open(root, reader, dir, true)?;
    let client = Client::connect(&owner).await?;
    client.verify(&expected, &[]).await?;
    if client.action(&action_key).await? != result {
        return Err("reader returned a different persisted action result".into());
    }
    let mut stream = streams(&owner).await?;
    check_range(&mut stream, large, 12 << 10, 280 << 10).await?;
    check_range(&mut stream, large, large.bytes.len() - 29, 64).await?;
    check_range(&mut stream, left, left.bytes.len(), 0).await?;
    client.put(&expected).await?;
    client.read(&expected, &[]).await?;
    if client.action(&action_key).await? != result {
        return Err("duplicate writes changed the persisted action result".into());
    }
    drop((stream, client));
    stop(owner).await?;
    check_payload(dir).map_err(|error| format!("after duplicate writes: {error}"))?;

    corrupt_large_prefix(dir, large)?;
    let owner = open(root, reader, dir, true)?;
    corrupt_range(&owner, large).await?;
    let client = Client::connect(&owner).await?;
    expect_code(client.action(&action_key).await, Code::DataLoss)?;
    client.read(&[left, right], &[]).await?;
    drop(client);
    stop(owner).await
}

pub(super) async fn run(args: Vec<OsString>) -> Result<()> {
    let [left, right] = args.as_slice() else {
        return Err(USAGE.into());
    };
    let (left, left_id) = executable(Path::new(left))?;
    let (right, right_id) = executable(Path::new(right))?;
    if left_id == right_id {
        return Err("provide two distinct executable files".into());
    }
    let [large, left_blob, right_blob] = FIXTURES;
    let blobs = [sample(large)?, sample(left_blob)?, sample(right_blob)?];
    let root = TestRoot::new()?;
    for (direction, writer, reader) in [
        ("baseline-to-candidate", &left, &right),
        ("candidate-to-baseline", &right, &left),
    ] {
        let dir = root.store(direction)?;
        check_direction(&root, &dir, writer, reader, &blobs)
            .await
            .map_err(|error| format!("{direction}: {error}"))?;
        println!("io-compat {direction} verified objects=3 actions=1 corruption=refused");
    }
    Ok(())
}
