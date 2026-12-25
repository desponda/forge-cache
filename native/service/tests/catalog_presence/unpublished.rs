use super::{CALL, Channel, Code, Service, Sha256, Status, timeout, unary, wire};
use sha2::Digest as _;
use wire::build::bazel::remote::execution::v2::{
    ActionResult, BatchReadBlobsRequest, BatchReadBlobsResponse, Digest, FindMissingBlobsRequest,
    FindMissingBlobsResponse, OutputFile, UpdateActionResultRequest,
};
use wire::google::bytestream::{
    QueryWriteStatusRequest, QueryWriteStatusResponse, ReadRequest,
    byte_stream_client::ByteStreamClient,
};

const BATCH_READ: &str =
    "/build.bazel.remote.execution.v2.ContentAddressableStorage/BatchReadBlobs";
const QUERY: &str = "/google.bytestream.ByteStream/QueryWriteStatus";
const ACTION_UPDATE: &str = "/build.bazel.remote.execution.v2.ActionCache/UpdateActionResult";

fn digest(data: &[u8]) -> Digest {
    Digest {
        hash: format!("{:x}", Sha256::digest(data)),
        size_bytes: data.len() as i64,
    }
}

fn read_request(resource: &str) -> ReadRequest {
    ReadRequest {
        resource_name: resource.to_owned(),
        read_offset: 0,
        read_limit: 0,
    }
}

fn bytes(service: &Service, data_len: usize) -> ByteStreamClient<Channel> {
    let channel = Channel::from_shared(format!("http://{}", service.ready.address))
        .unwrap()
        .connect_lazy();
    ByteStreamClient::new(channel).max_decoding_message_size(data_len + 1024)
}

async fn query(service: &Service, upload: &str) -> Result<QueryWriteStatusResponse, Status> {
    unary::<_, QueryWriteStatusResponse>(
        service.ready.address,
        QUERY,
        QueryWriteStatusRequest {
            resource_name: upload.to_owned(),
        },
    )
    .await
    .map(tonic::Response::into_inner)
}

async fn owner_control(owner: &Service, upload: &str, resource: &str, payload: &[u8]) {
    let status = query(owner, upload)
        .await
        .expect("owner has committed the upload");
    assert!(status.complete);
    assert_eq!(status.committed_size, payload.len() as i64);
    timeout(CALL, async {
        let mut client = bytes(owner, payload.len());
        let mut frames = client
            .read(read_request(resource))
            .await
            .expect("owner must serve the physically committed copy")
            .into_inner();
        let mut remaining = payload;
        while let Some(frame) = frames.message().await.expect("clean owner stream") {
            assert!(!frame.data.is_empty() && remaining.starts_with(&frame.data));
            remaining = &remaining[frame.data.len()..];
        }
        assert!(remaining.is_empty(), "owner returned a short payload");
    })
    .await
    .expect("direct owner readback deadline");
}

/// Call with the writer's catalog mutation still held by the mock.
/// The reader must be a separate router against the same catalog and owners.
pub(super) async fn verify(
    reader: &Service,
    owners: &[Service; 3],
    upload: &str,
    resource: &str,
    payload: &[u8],
) {
    assert!(!payload.is_empty());
    let blob = digest(payload);
    assert_eq!(resource, format!("blobs/{}/{}", blob.hash, blob.size_bytes));
    assert!(upload.ends_with(&format!("/{resource}")));

    let [a, b, c] = owners;
    tokio::join!(
        owner_control(a, upload, resource, payload),
        owner_control(b, upload, resource, payload),
        owner_control(c, upload, resource, payload),
    );

    // Use at most four catalog reads at once, the reader's own capacity.
    let mut stream_client = bytes(reader, payload.len());
    let (batch, missing, stream, status) = tokio::join!(
        unary::<_, BatchReadBlobsResponse>(
            reader.ready.address,
            BATCH_READ,
            BatchReadBlobsRequest {
                digests: vec![blob.clone()],
                digest_function: 1,
                ..Default::default()
            },
        ),
        unary::<_, FindMissingBlobsResponse>(
            reader.ready.address,
            super::FIND,
            FindMissingBlobsRequest {
                blob_digests: vec![blob.clone()],
                digest_function: 1,
                ..Default::default()
            },
        ),
        timeout(CALL, stream_client.read(read_request(resource))),
        query(reader, upload),
    );
    let [row]: [_; 1] = batch
        .expect("missing object must be a per-item response")
        .into_inner()
        .responses
        .try_into()
        .expect("one batch read result");
    assert_eq!(row.digest.as_ref(), Some(&blob));
    assert_eq!(
        row.status.expect("batch absence status").code,
        Code::NotFound as i32
    );
    assert!(row.data.is_empty(), "batch absence exposed owner bytes");
    assert_eq!(row.compressor, 0);
    assert_eq!(
        missing
            .expect("all pinned owners are healthy")
            .into_inner()
            .missing_blob_digests,
        std::slice::from_ref(&blob)
    );
    assert_eq!(
        stream
            .expect("routed ByteStream deadline")
            .expect_err("unpublished ByteStream must fail before sending data")
            .code(),
        Code::NotFound
    );
    assert_eq!(
        status
            .expect_err("unpublished upload must not appear complete")
            .code(),
        Code::NotFound
    );

    let update = unary::<_, ActionResult>(
        reader.ready.address,
        ACTION_UPDATE,
        UpdateActionResultRequest {
            action_digest: Some(digest(b"unpublished output visibility action")),
            action_result: Some(ActionResult {
                output_files: vec![OutputFile {
                    path: "unpublished.o".to_owned(),
                    digest: Some(blob),
                    ..Default::default()
                }],
                ..Default::default()
            }),
            digest_function: 1,
            ..Default::default()
        },
    )
    .await
    .expect_err("an action must not publish a physically present but unreceipted output");
    assert_eq!(update.code(), Code::FailedPrecondition);
    assert_eq!(update.message(), "missing or unsupported action output");
}
