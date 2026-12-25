use super::{RPC, START, Service, wire};
use sha2::{Digest as _, Sha256};
use std::net::SocketAddrV4;
use tokio::time::timeout;
use tonic::{
    Code, Request, Status,
    metadata::{Ascii, MetadataValue},
    transport::{Channel, Endpoint},
};
use wire::{
    build::bazel::remote::execution::v2 as api,
    google::bytestream::{
        QueryWriteStatusRequest, ReadRequest, WriteRequest, byte_stream_client::ByteStreamClient,
    },
};

const FRAME: usize = 32 << 10;
const HEADER: &str = "x-forge-static-replica-v1";
pub(super) type Pin = MetadataValue<Ascii>;

pub(super) async fn connect(service: &Service) -> Channel {
    timeout(START, endpoint(service.ready.address).connect())
        .await
        .expect("fixture connection deadline")
        .expect("connect to loopback service")
}

fn endpoint(address: SocketAddrV4) -> Endpoint {
    Endpoint::from_shared(format!("http://{address}"))
        .unwrap()
        .connect_timeout(START)
        .timeout(RPC)
}

fn request<T>(value: T, pin: Option<&Pin>) -> Request<T> {
    let mut request = Request::new(value);
    request.set_timeout(RPC);
    if let Some(pin) = pin {
        request.metadata_mut().insert(HEADER, pin.clone());
    }
    request
}

pub(super) async fn pin(channel: Channel) -> Pin {
    let reply = timeout(
        START,
        api::capabilities_client::CapabilitiesClient::new(channel)
            .get_capabilities(request(api::GetCapabilitiesRequest::default(), None)),
    )
    .await
    .expect("owner identity deadline")
    .expect("owner capabilities");
    let values = reply.metadata().get_all("x-forge-large-replica-v1");
    let mut values = values.iter();
    let key = values.next().unwrap().to_str().unwrap();
    assert!(values.next().is_none());
    assert_eq!(key.len(), 64);
    assert!(
        key.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    );
    format!("large-v1.{key}").parse().unwrap()
}

struct Body {
    tag: u64,
    size: usize,
}

impl Body {
    fn fill(&self, offset: usize, bytes: &mut [u8]) {
        // Fixed index-based synthetic data. Distinct tags change the entire
        // stream and a single extent already exceeds the small owner quota.
        for (part, slice) in bytes.chunks_mut(8).enumerate() {
            let index = offset / 8 + part;
            let mut x = (index as u64 + self.tag.wrapping_mul(0x9e37_79b9))
                .wrapping_mul(0x9e37_79b9_7f4a_7c15);
            x = (x ^ x >> 30).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            x = (x ^ x >> 27).wrapping_mul(0x94d0_49bb_1331_11eb);
            let word = (x ^ x >> 31).to_le_bytes();
            slice.copy_from_slice(&word[..slice.len()]);
        }
    }

    fn frame(&self, offset: usize, name: &mut String) -> WriteRequest {
        let mut data = vec![0; FRAME.min(self.size - offset)];
        self.fill(offset, &mut data);
        WriteRequest {
            resource_name: std::mem::take(name),
            write_offset: offset as i64,
            finish_write: offset + data.len() == self.size,
            data,
        }
    }
}

pub(super) struct Artifact {
    tag: u64,
    size: usize,
    pub(super) key: [u8; 32],
    digest: api::Digest,
}

impl Artifact {
    pub(super) fn new(tag: u64, size: usize) -> Self {
        let body = Body { tag, size };
        let mut scratch = vec![0; FRAME];
        let mut hash = Sha256::new();
        for offset in (0..size).step_by(FRAME) {
            let bytes = &mut scratch[..FRAME.min(size - offset)];
            body.fill(offset, bytes);
            hash.update(bytes);
        }
        let bytes = hash.finalize();
        let digest = api::Digest {
            hash: format!("{bytes:x}"),
            size_bytes: size as i64,
        };
        Self {
            tag,
            size,
            key: bytes.into(),
            digest,
        }
    }

    pub(super) fn size(&self) -> u64 {
        self.size as u64
    }

    fn name(&self) -> String {
        format!("blobs/{}/{}", self.digest.hash, self.size)
    }

    fn upload(&self) -> String {
        format!("uploads/large-ack-fences/{}", self.name())
    }

    pub(super) async fn write(&self, channel: Channel, pin: Option<&Pin>) -> Result<i64, Status> {
        let mut name = self.upload();
        let body = Body {
            tag: self.tag,
            size: self.size,
        };
        let frames = tokio_stream::iter(
            (0..self.size)
                .step_by(FRAME)
                .map(move |offset| body.frame(offset, &mut name)),
        );
        timeout(
            RPC,
            ByteStreamClient::new(channel).write(request(frames, pin)),
        )
        .await
        .expect("large write exceeded client deadline")
        .map(|r| r.into_inner().committed_size)
    }

    pub(super) async fn query(
        &self,
        channel: Channel,
        pin: Option<&Pin>,
    ) -> Result<(bool, i64), Status> {
        let call = QueryWriteStatusRequest {
            resource_name: self.upload(),
        };
        timeout(
            RPC,
            ByteStreamClient::new(channel).query_write_status(request(call, pin)),
        )
        .await
        .expect("status exceeded client deadline")
        .map(|r| (r.get_ref().complete, r.get_ref().committed_size))
    }

    pub(super) async fn absent(&self, channel: Channel, pin: Option<&Pin>) {
        let message = api::FindMissingBlobsRequest {
            digest_function: 1,
            blob_digests: vec![self.digest.clone()],
            ..Default::default()
        };
        let mut cas =
            api::content_addressable_storage_client::ContentAddressableStorageClient::new(channel);
        let response = timeout(RPC, cas.find_missing_blobs(request(message, pin)))
            .await
            .unwrap()
            .unwrap()
            .into_inner();
        assert_eq!(
            response.missing_blob_digests,
            std::slice::from_ref(&self.digest)
        );
    }

    pub(super) async fn read_tail(&self, channel: Channel, pin: Option<&Pin>) {
        let size = self.size.min(13);
        let start = self.size - size;
        // Align to a word for generation, while requesting the actual range.
        let base = start & !7;
        let mut expected = vec![0; self.size - base];
        Body {
            tag: self.tag,
            size: self.size,
        }
        .fill(base, &mut expected);
        timeout(RPC, async {
            let mut stream = ByteStreamClient::new(channel)
                .read(request(
                    ReadRequest {
                        resource_name: self.name(),
                        read_offset: start as i64,
                        read_limit: size as i64,
                    },
                    pin,
                ))
                .await
                .unwrap()
                .into_inner();
            let mut remaining = &expected[start - base..];
            while let Some(frame) = stream.message().await.unwrap() {
                let bytes: &[u8] = frame.data.as_ref();
                assert!(!bytes.is_empty() && remaining.starts_with(bytes));
                remaining = &remaining[bytes.len()..];
            }
            assert!(remaining.is_empty(), "short verified read");
        })
        .await
        .expect("tail read deadline");
    }

    pub(super) async fn refused_status(&self, channel: Channel) {
        let error = self
            .query(channel, None)
            .await
            .expect_err("false upload completion");
        assert!(
            matches!(error.code(), Code::Unavailable | Code::NotFound),
            "{error}"
        );
    }
}
