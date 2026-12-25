use super::*;
use sha2::{Digest as _, Sha256};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;

#[path = "dashboard.rs"]
mod dashboard;
#[path = "../frontend_contract/frames.rs"]
mod http2_frames;
#[path = "mixed_upload_outcomes.rs"]
mod mixed_upload_outcomes;
#[path = "uploads.rs"]
mod uploads;

const RPC: Duration = Duration::from_secs(10);
const STOP: Duration = Duration::from_secs(3);
const BATCH_BYTES: usize = 3 << 20;
const BLOB_BYTES: usize = 16 << 20;
const FRAME: usize = 64 << 10;
const CAPABILITIES: &str = "/build.bazel.remote.execution.v2.Capabilities/GetCapabilities";

struct Blob {
    data: Vec<u8>,
    digest: Digest,
}

impl Blob {
    fn new(data: impl Into<Vec<u8>>) -> Self {
        let data = data.into();
        let digest = Digest::new(&format!("{:x}", Sha256::digest(&data)), data.len() as i64);
        Self { data, digest }
    }

    fn resource(&self) -> String {
        format!("blobs/{}/{}", self.digest.hash, self.digest.size)
    }

    fn upload(&self, id: &str) -> String {
        format!("uploads/{id}/{}", self.resource())
    }
}

struct Data {
    a: Blob,
    b: Blob,
    x: Blob,
    y: Blob,
    missing: Blob,
    extra: Blob,
    streamed: Blob,
    action: Blob,
}

impl Data {
    fn new() -> Self {
        let a = Blob::new([0, 1, 255]);
        let x = Blob::new(vec![13; BATCH_BYTES / 2]);
        let y = Blob::new(vec![29; BATCH_BYTES / 2]);
        let streamed = Blob::new([x.data.as_slice(), &y.data, &a.data].concat());
        Self {
            a,
            x,
            y,
            streamed,
            b: Blob::new(b"second"),
            missing: Blob::new(b"bad"),
            extra: Blob::new(b"!"),
            action: Blob::new(b"compile"),
        }
    }
}

#[derive(Clone, PartialEq, Message)]
struct Capabilities {
    #[prost(message, optional, tag = "1")]
    cache: Option<CacheCapabilities>,
}

#[derive(Clone, PartialEq, Message)]
struct CacheCapabilities {
    #[prost(int32, repeated, tag = "1")]
    functions: Vec<i32>,
    #[prost(message, optional, tag = "2")]
    action: Option<ActionUpdate>,
    #[prost(int64, tag = "4")]
    batch_limit: i64,
    #[prost(int64, tag = "8")]
    blob_limit: i64,
    #[prost(bool, tag = "9")]
    split: bool,
    #[prost(bool, tag = "10")]
    splice: bool,
    // Decode opaque submessages so their presence is visible, even if empty.
    #[prost(bytes = "vec", optional, tag = "11")]
    fast_cdc: Option<Vec<u8>>,
    #[prost(bytes = "vec", optional, tag = "12")]
    rep_max: Option<Vec<u8>>,
}

#[derive(Clone, PartialEq, Message)]
struct ActionUpdate {
    #[prost(bool, tag = "1")]
    enabled: bool,
}

#[derive(Clone, PartialEq, Message)]
struct DataFrame {
    #[prost(bytes = "vec", tag = "10")]
    data: Vec<u8>,
}

#[derive(Clone, PartialEq, Message)]
struct WriteState {
    #[prost(int64, tag = "1")]
    size: i64,
    #[prost(bool, tag = "2")]
    complete: bool,
}

async fn unary(
    client: &mut WireClient,
    path: &'static str,
    body: Vec<u8>,
) -> Result<Vec<u8>, Status> {
    client.unary_with_deadline(path, body, RPC).await
}

async fn capabilities(client: &mut WireClient) {
    let wire = unary(client, CAPABILITIES, Vec::new()).await.unwrap();
    let caps = Capabilities::decode(wire.as_slice())
        .unwrap()
        .cache
        .unwrap();
    assert_eq!(caps.functions, [1]);
    assert!(caps.action.unwrap().enabled);
    assert_eq!(caps.batch_limit, BATCH_BYTES as i64);
    assert_eq!(caps.blob_limit, BLOB_BYTES as i64);
    assert!(!caps.split && !caps.splice);
    assert!(caps.fast_cdc.is_none() && caps.rep_max.is_none());
}

async fn start(root: &TestRoot, dir: &Path, inventory: bool) -> (Service, WireClient) {
    let mut command = root.owner(dir, 0);
    if inventory {
        command
            .env("FORGE_INVENTORY_PORT", "0")
            .env("FORGE_TRACK_OWNERS", "1");
    }
    let service = root
        .start(command, STARTUP_TIMEOUT)
        .expect("start verified owner");
    assert_eq!(service.ready.inventory.is_some(), inventory);
    let mut client = WireClient::connect(service.ready.address.into(), None).await;
    client.grpc = client.grpc.max_decoding_message_size(BATCH_BYTES + FRAME);
    (service, client)
}

fn stop(mut service: Service) {
    let exit = service
        .terminate(STOP)
        .expect("stop owner within fixture deadline");
    assert!(
        exit.status.success() || exit.status.signal() == Some(15),
        "{exit:?}"
    );
}

fn read_batch(instance: &str, function: i64, items: &[&Digest]) -> Vec<u8> {
    let mut body = Vec::new();
    if !instance.is_empty() {
        bytes(&mut body, 1, instance.as_bytes());
    }
    for &digest in items {
        digest_field(&mut body, 2, digest);
    }
    encode_key(3, WireType::Varint, &mut body);
    encode_varint(0, &mut body); // acceptable_compressors = [IDENTITY]
    scalar(&mut body, 4, function);
    body
}

async fn batch_write(client: &mut WireClient, uploads: &[&Blob]) {
    let body = updates(
        "",
        1,
        &uploads
            .iter()
            .map(|blob| (&blob.digest, blob.data.as_slice(), 0))
            .collect::<Vec<_>>(),
    );
    let result = unary(client, BATCH_UPDATE, body).await.unwrap();
    let items = WriteBatch::decode(result.as_slice()).unwrap().items;
    assert_eq!(items.len(), uploads.len());
    for (reply, blob) in items.into_iter().zip(uploads) {
        assert_eq!(reply.digest.as_ref(), Some(&blob.digest));
        assert_eq!(wire_status(reply.status), 0);
    }
}

async fn batch_read(client: &mut WireClient, expected: &[(&Digest, Code, &[u8])]) {
    let keys: Vec<_> = expected.iter().map(|item| item.0).collect();
    let result = unary(client, BATCH_READ, read_batch("", 1, &keys))
        .await
        .unwrap();
    let items = ReadBatch::decode(result.as_slice()).unwrap().items;
    assert_eq!(items.len(), expected.len());
    for (item, &(digest, code, data)) in items.into_iter().zip(expected) {
        assert_eq!(item.digest.as_ref(), Some(digest));
        assert_eq!(wire_status(item.status), code as i32);
        assert_eq!(item.compressor, 0);
        assert_eq!(item.data, data);
    }
}

async fn initial_batches(client: &mut WireClient, data: &Data) {
    capabilities(client).await;
    let Data {
        a, b, x, y, extra, ..
    } = data;
    batch_write(client, &[a, b]).await;
    let oversized = updates(
        "",
        1,
        &[
            (&x.digest, &x.data, 0),
            (&y.digest, &y.data, 0),
            (&extra.digest, &extra.data, 0),
        ],
    );
    expect_error(
        unary(client, BATCH_UPDATE, oversized).await,
        Code::InvalidArgument,
    );
    // Reads charge requested size even for absent blobs. Verify all
    // three misses in two legal RPCs after the oversized update.
    batch_read(
        client,
        &[
            (&x.digest, Code::NotFound, &[]),
            (&y.digest, Code::NotFound, &[]),
        ],
    )
    .await;
    batch_read(client, &[(&extra.digest, Code::NotFound, &[])]).await;
    batch_write(client, &[x, y]).await;

    let empty = Digest::new(EMPTY, 0);
    for (query, code) in [
        (read_batch("other", 1, &[&a.digest]), Code::InvalidArgument),
        (read_batch("", 2, &[&a.digest]), Code::InvalidArgument),
        (
            read_batch("", 1, &[&x.digest, &y.digest, &extra.digest]),
            Code::InvalidArgument,
        ),
        (
            read_batch("", 1, &vec![&empty; 4097]),
            Code::ResourceExhausted,
        ),
    ] {
        expect_error(unary(client, BATCH_READ, query).await, code);
    }
    let empty_updates = vec![(&empty, b"".as_slice(), 0); 4097];
    expect_error(
        unary(client, BATCH_UPDATE, updates("", 1, &empty_updates)).await,
        Code::ResourceExhausted,
    );
}

async fn read_payload(
    client: &mut WireClient,
    name: &str,
    offset: i64,
    limit: i64,
    expected: &[u8],
) -> Result<(), Status> {
    timeout(RPC, async {
        let mut stream = client
            .read_response(timed_request(read_request(name, offset, limit), RPC))
            .await?;
        let mut checked = 0;
        loop {
            match stream.message().await {
                Ok(Some(wire)) => {
                    let frame = DataFrame::decode(wire.as_slice()).unwrap();
                    assert!(!frame.data.is_empty() && frame.data.len() <= FRAME);
                    let end = checked + frame.data.len();
                    assert_eq!(expected.get(checked..end), Some(frame.data.as_slice()));
                    checked = end;
                }
                Ok(None) => {
                    assert_eq!(checked, expected.len());
                    return Ok(());
                }
                Err(status) => {
                    assert_eq!(checked, 0, "unexpected payload before read error");
                    return Err(status);
                }
            }
        }
    })
    .await
    .expect("complete ByteStream response deadline")
}

async fn write(client: &mut WireClient, frames: Vec<Vec<u8>>) -> Result<Vec<u8>, Status> {
    timeout(
        RPC,
        client.write_request(timed_request(tokio_stream::iter(frames), RPC)),
    )
    .await
    .expect("complete ByteStream upload deadline")
}

async fn initial_stream(client: &mut WireClient, data: &Data) {
    let missing = &data.missing;
    let upload = missing.upload("interrupted");
    let correct = write_frame(&upload, 0, true, &missing.data);
    let first = write_frame(&upload, 0, false, &missing.data[..1]);
    expect_error(
        unary(
            client,
            QUERY_WRITE,
            resource_request(&data.streamed.upload("verified")),
        )
        .await,
        Code::NotFound,
    );
    expect_error(
        read_payload(client, &data.streamed.resource(), 0, 0, &[]).await,
        Code::NotFound,
    );
    expect_error(
        read_payload(client, "blobs/bad/1", 0, 0, &[]).await,
        Code::InvalidArgument,
    );
    expect_error(
        unary(
            client,
            QUERY_WRITE,
            resource_request(&data.streamed.resource()),
        )
        .await,
        Code::InvalidArgument,
    );

    for (frames, code) in [
        (
            vec![write_frame(&missing.resource(), 0, true, &missing.data)],
            Code::InvalidArgument,
        ),
        (
            vec![
                first.clone(),
                write_frame(&missing.upload("different"), 1, true, &missing.data[1..]),
            ],
            Code::InvalidArgument,
        ),
        (
            vec![write_frame(&upload, 0, true, &data.a.data)],
            Code::InvalidArgument,
        ),
        (
            vec![write_frame(&upload, 0, true, &missing.data[..1])],
            Code::InvalidArgument,
        ),
        (
            vec![write_frame(&upload, 0, true, &data.b.data)],
            Code::InvalidArgument,
        ),
        (
            vec![write_frame(
                &format!("{upload}/{}", "x".repeat(4096)),
                0,
                true,
                &missing.data,
            )],
            Code::ResourceExhausted,
        ),
    ] {
        expect_error(write(client, frames).await, code);
    }
    let oversized = format!(
        "uploads/oversize/blobs/{}/{}",
        missing.digest.hash,
        BLOB_BYTES + 1
    );
    let status = write(
        client,
        vec![write_frame(&oversized, 0, true, &missing.data)],
    )
    .await
    .unwrap_err();
    assert_eq!(status.code(), Code::InvalidArgument);
    assert_eq!(status.message(), "blob exceeds 16 MiB");
    // The original short EOF, trailing frame and nonzero resume assertions
    // also run through the independent interrupted-upload fixture.
    expect_error(
        write(
            client,
            vec![first, write_frame("", 2, true, &missing.data[1..])],
        )
        .await,
        Code::OutOfRange,
    );
    expect_error(
        write(client, vec![correct, write_frame("", 3, true, &[])]).await,
        Code::InvalidArgument,
    );

    let blob = &data.streamed;
    let name = blob.upload("verified");
    let chunks = blob.data.chunks(256 << 10);
    let count = chunks.len();
    let frames = chunks
        .enumerate()
        .map(|(index, bytes)| {
            write_frame(
                if index == 0 { &name } else { "" },
                (index * (256 << 10)) as i64,
                index + 1 == count,
                bytes,
            )
        })
        .collect();
    let candidate = write(client, frames).await.unwrap();
    assert_eq!(
        WriteState::decode(candidate.as_slice()).unwrap().size,
        blob.digest.size
    );
}

async fn check_stream(client: &mut WireClient, data: &Data) {
    expect_error(
        unary(
            client,
            QUERY_WRITE,
            resource_request(&data.missing.upload("interrupted")),
        )
        .await,
        Code::NotFound,
    );
    expect_error(
        read_payload(client, &data.missing.resource(), 0, 0, &[]).await,
        Code::NotFound,
    );
    let blob = &data.streamed;
    let committed = unary(
        client,
        QUERY_WRITE,
        resource_request(&blob.upload("verified")),
    )
    .await
    .unwrap();
    assert_eq!(
        WriteState::decode(committed.as_slice()).unwrap(),
        WriteState {
            size: blob.digest.size,
            complete: true
        }
    );
    let resource = blob.resource();
    let size = blob.data.len();
    for (offset, limit) in [
        (0, 0),
        (65_533, 262_151),
        (size - 9, 40),
        (12_345, 0),
        (size, 0),
    ] {
        let end = if limit == 0 {
            size
        } else {
            size.min(offset + limit)
        };
        read_payload(
            client,
            &resource,
            offset as i64,
            limit as i64,
            &blob.data[offset..end],
        )
        .await
        .unwrap();
    }

    let [mut a, mut b, mut c, mut d] = std::array::from_fn(|_| client.clone());
    let exact = |offset: usize| &blob.data[offset..size.min(offset + 131_072)];
    let offset = size - 7;
    let replies = tokio::join!(
        read_payload(&mut a, &resource, 0, 131_072, exact(0)),
        read_payload(&mut b, &resource, 1, 131_072, exact(1)),
        read_payload(&mut c, &resource, 65_533, 131_072, exact(65_533)),
        read_payload(&mut d, &resource, offset as i64, 131_072, exact(offset)),
    );
    for result in [replies.0, replies.1, replies.2, replies.3] {
        result.unwrap();
    }
    for (offset, limit, code) in [
        (-1, 0, Code::OutOfRange),
        (size as i64 + 1, 0, Code::OutOfRange),
        (0, -1, Code::InvalidArgument),
    ] {
        expect_error(
            read_payload(client, &resource, offset, limit, &[]).await,
            code,
        );
    }
}

#[derive(Clone, PartialEq, Message)]
struct OutputFile {
    #[prost(string, tag = "1")]
    path: String,
    #[prost(message, optional, tag = "2")]
    digest: Option<Digest>,
}

#[derive(Clone, PartialEq, Message)]
struct ActionValue {
    #[prost(message, repeated, tag = "2")]
    files: Vec<OutputFile>,
    #[prost(int32, tag = "4")]
    exit: i32,
    #[prost(message, optional, tag = "6")]
    stdout: Option<Digest>,
    #[prost(message, optional, tag = "8")]
    stderr: Option<Digest>,
}

fn action_files(output: &Blob, stdout: Option<&Blob>, stderr: Option<&Blob>) -> ActionValue {
    ActionValue {
        files: vec![OutputFile {
            path: "lib.o".into(),
            digest: Some(output.digest.clone()),
        }],
        exit: 0,
        stdout: stdout.map(|blob| blob.digest.clone()),
        stderr: stderr.map(|blob| blob.digest.clone()),
    }
}

async fn get_action(client: &mut WireClient, action: &Blob) -> Result<ActionValue, Status> {
    let mut body = Vec::new();
    digest_field(&mut body, 2, &action.digest);
    scalar(&mut body, 6, 1);
    let reply = unary(client, GET_ACTION, body).await?;
    Ok(ActionValue::decode(reply.as_slice()).unwrap())
}

async fn put_action(
    client: &mut WireClient,
    action: &Blob,
    value: &[u8],
) -> Result<Vec<u8>, Status> {
    let mut body = Vec::new();
    digest_field(&mut body, 2, &action.digest);
    bytes(&mut body, 3, value);
    scalar(&mut body, 5, 1);
    unary(client, UPDATE_ACTION, body).await
}

async fn check_action(client: &mut WireClient, data: &Data, dashboard: Option<SocketAddr>) {
    let Data {
        a,
        b,
        streamed,
        missing,
        action,
        ..
    } = data;
    let original = action_files(a, None, None);
    let final_value = action_files(streamed, Some(b), None);
    let absent = action_files(missing, None, None);
    if dashboard.is_none() {
        expect_error(get_action(client, action).await, Code::NotFound);
        put_action(client, action, &original.encode_to_vec())
            .await
            .unwrap();
        let mut dir = Vec::new();
        bytes(&mut dir, 1, b"out");
        digest_field(&mut dir, 3, &a.digest);
        let mut unsupported = Vec::new();
        bytes(&mut unsupported, 3, &dir);
        for (proposed, status) in [
            (absent.encode_to_vec(), Code::FailedPrecondition),
            (
                ActionValue {
                    files: vec![],
                    stdout: Some(missing.digest.clone()),
                    ..original.clone()
                }
                .encode_to_vec(),
                Code::FailedPrecondition,
            ),
            (
                ActionValue {
                    files: vec![],
                    stderr: Some(missing.digest.clone()),
                    ..original.clone()
                }
                .encode_to_vec(),
                Code::FailedPrecondition,
            ),
            (unsupported, Code::Unimplemented),
        ] {
            expect_error(put_action(client, action, &proposed).await, status);
            assert_eq!(get_action(client, action).await.unwrap(), original);
        }
        put_action(client, action, &original.encode_to_vec())
            .await
            .unwrap();
        assert_eq!(get_action(client, action).await.unwrap(), original);
        put_action(client, action, &final_value.encode_to_vec())
            .await
            .unwrap();
    }
    assert_eq!(get_action(client, action).await.unwrap(), final_value);

    if let Some(address) = dashboard {
        assert_eq!(dashboard::dependents(address, streamed).await, 1);
        assert_eq!(dashboard::dependents(address, b).await, 1);
        let shared = action_files(a, Some(a), Some(a));
        put_action(client, action, &shared.encode_to_vec())
            .await
            .unwrap();
        assert_eq!(dashboard::dependents(address, streamed).await, 0);
        assert_eq!(dashboard::dependents(address, b).await, 0);
        assert_eq!(dashboard::dependents(address, a).await, 1);
        expect_error(
            put_action(client, action, &absent.encode_to_vec()).await,
            Code::FailedPrecondition,
        );
        assert_eq!(dashboard::dependents(address, a).await, 1);
        put_action(client, action, &final_value.encode_to_vec())
            .await
            .unwrap();
        assert_eq!(dashboard::dependents(address, a).await, 0);
        assert_eq!(dashboard::dependents(address, streamed).await, 1);
    }
}

async fn check_present_batches(client: &mut WireClient, data: &Data) {
    let Data {
        a,
        b,
        missing,
        x,
        y,
        ..
    } = data;
    let wrong_size = Digest::new(&b.digest.hash, 5);
    let empty = Digest::new(EMPTY, 0);
    let nonexistent = Blob::new(b"compressed");
    let invalid = Digest::new("invalid", 1);
    let result = unary(
        client,
        FIND_MISSING,
        digests(
            &[&a.digest, &missing.digest, &empty, &b.digest, &wrong_size],
            3,
        ),
    )
    .await
    .unwrap();
    assert_eq!(
        Missing::decode(result.as_slice()).unwrap().digests,
        [&missing.digest, &wrong_size].map(Clone::clone)
    );
    batch_read(
        client,
        &[
            (&missing.digest, Code::NotFound, &[]),
            (&a.digest, Code::Ok, &a.data),
            (&nonexistent.digest, Code::NotFound, &[]),
            (&b.digest, Code::Ok, &b.data),
            (&empty, Code::Ok, &[]),
            (&wrong_size, Code::NotFound, &[]),
            (&invalid, Code::InvalidArgument, &[]),
        ],
    )
    .await;
    batch_read(
        client,
        &[
            (&y.digest, Code::Ok, &y.data),
            (&x.digest, Code::Ok, &x.data),
        ],
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn direct_owner_reopen_preserves_wire_state_and_exact_dashboard_accounting() {
    let root = TestRoot::new().unwrap();
    let dir = root.store("owner").unwrap();
    let data = Data::new();
    let (owner, mut client) = start(&root, &dir, false).await;
    initial_batches(&mut client, &data).await;
    initial_stream(&mut client, &data).await;
    check_present_batches(&mut client, &data).await;
    check_stream(&mut client, &data).await;
    check_action(&mut client, &data, None).await;
    drop(client);
    stop(owner);

    let (owner, mut client) = start(&root, &dir, true).await;
    let dashboard = owner.ready.inventory.unwrap().into();
    dashboard::metrics(dashboard, None).await;
    capabilities(&mut client).await;
    check_present_batches(&mut client, &data).await;
    check_stream(&mut client, &data).await;
    check_action(&mut client, &data, Some(dashboard)).await;
    expect_error(
        unary(
            &mut client,
            BATCH_READ,
            read_batch("other", 1, &[&data.a.digest]),
        )
        .await,
        Code::InvalidArgument,
    );
    expect_error(
        unary(
            &mut client,
            BATCH_READ,
            read_batch("", 1, &[&data.x.digest, &data.y.digest, &data.extra.digest]),
        )
        .await,
        Code::InvalidArgument,
    );
    dashboard::check(dashboard, &mut client, &data).await;
    drop(client);
    stop(owner);
}
