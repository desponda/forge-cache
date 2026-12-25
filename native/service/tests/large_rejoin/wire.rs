use super::{RPC, START, Service, wire};
use sha2::{Digest as _, Sha256};
use tonic::{
    Code, Request, Status,
    metadata::{Ascii, MetadataValue},
    transport::{Channel, Endpoint},
};
use wire::{
    build::bazel::remote::execution::v2::{
        self as api, capabilities_client::CapabilitiesClient,
        content_addressable_storage_client::ContentAddressableStorageClient as Cas,
    },
    google::bytestream::{
        QueryWriteStatusRequest, WriteRequest, byte_stream_client::ByteStreamClient,
    },
};

type Pin = MetadataValue<Ascii>;
const WRONG_MEMBER: &str = "wrong storage member";

pub(super) struct Blob {
    pub(super) key: [u8; 32],
    pub(super) size: usize,
    bytes: &'static [u8],
}

impl Blob {
    pub(super) fn new(bytes: &'static [u8]) -> Self {
        assert!((2..=128).contains(&bytes.len()));
        Self {
            key: Sha256::digest(bytes).into(),
            size: bytes.len(),
            bytes,
        }
    }

    fn digest(&self) -> api::Digest {
        api::Digest {
            hash: format!("{:x}", sha2::digest::Output::<Sha256>::from(self.key)),
            size_bytes: self.size as i64,
        }
    }

    fn upload(&self) -> String {
        format!(
            "uploads/large-rejoin/blobs/{}/{}",
            self.digest().hash,
            self.size
        )
    }
}

#[derive(Clone)]
pub(super) struct Peer {
    channel: Channel,
    pin: Option<Pin>,
}

impl Peer {
    pub(super) async fn connect(service: &Service) -> Self {
        let address = service.ready.address;
        assert!(address.ip().is_loopback());
        let channel = Endpoint::from_shared(format!("http://{address}"))
            .unwrap()
            .connect_timeout(START)
            .timeout(RPC)
            .connect()
            .await
            .expect("connect to loopback fixture");
        Self { channel, pin: None }
    }

    pub(super) async fn owner(service: &Service) -> Self {
        let mut peer = Self::connect(service).await;
        let reply = CapabilitiesClient::new(peer.channel.clone())
            .max_decoding_message_size(4096)
            .get_capabilities(peer.request(api::GetCapabilitiesRequest::default()))
            .await
            .expect("dedicated owner capabilities");
        assert_eq!(
            reply
                .get_ref()
                .cache_capabilities
                .as_ref()
                .unwrap()
                .max_cas_blob_size_bytes,
            128 << 20
        );
        assert!(!reply.metadata().contains_key("x-forge-static-replica-v1"));
        let values = reply.metadata().get_all("x-forge-large-replica-v1");
        let mut values = values.iter();
        let raw = values.next().unwrap().to_str().unwrap();
        assert_eq!(raw.len(), 64);
        assert!(
            raw.bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        );
        assert!(values.next().is_none());
        peer.pin = Some(format!("large-v1.{raw}").parse().unwrap());
        peer
    }

    pub(super) fn pin(&self) -> &Pin {
        self.pin.as_ref().expect("typed owner pin")
    }

    fn request<T>(&self, body: T) -> Request<T> {
        let mut request = Request::new(body);
        request.set_timeout(RPC);
        if let Some(pin) = &self.pin {
            request
                .metadata_mut()
                .insert("x-forge-static-replica-v1", pin.clone());
        }
        request
    }

    fn cas(&self) -> Cas<Channel> {
        Cas::new(self.channel.clone()).max_decoding_message_size(4096)
    }

    pub(super) async fn batch(
        &self,
        blobs: &[&Blob],
    ) -> Result<api::BatchUpdateBlobsResponse, Status> {
        let requests = blobs
            .iter()
            .map(|blob| api::batch_update_blobs_request::Request {
                digest: Some(blob.digest()),
                data: blob.bytes.to_vec(),
                compressor: 0,
            })
            .collect();
        self.cas()
            .batch_update_blobs(self.request(api::BatchUpdateBlobsRequest {
                digest_function: 1,
                requests,
                ..Default::default()
            }))
            .await
            .map(tonic::Response::into_inner)
    }

    pub(super) async fn put_batch(&self, blobs: &[&Blob]) {
        let reply = self.batch(blobs).await.expect("batch acknowledged");
        assert_eq!(reply.responses.len(), blobs.len());
        for (row, blob) in reply.responses.iter().zip(blobs) {
            assert_eq!(row.digest.as_ref(), Some(&blob.digest()));
            assert!(row.status.as_ref().is_none_or(|s| s.code == 0), "{row:?}");
        }
    }

    pub(super) async fn write(&self, blob: &Blob) -> Result<i64, Status> {
        // Two contiguous, nonempty frames with a single terminal finish.
        let frames = [
            WriteRequest {
                resource_name: blob.upload(),
                write_offset: 0,
                finish_write: false,
                data: blob.bytes[..1].to_vec(),
            },
            WriteRequest {
                resource_name: String::new(),
                write_offset: 1,
                finish_write: true,
                data: blob.bytes[1..].to_vec(),
            },
        ];
        ByteStreamClient::new(self.channel.clone())
            .write(self.request(tokio_stream::iter(frames)))
            .await
            .map(|r| r.into_inner().committed_size)
    }

    pub(super) async fn query(&self, blob: &Blob) -> Result<(bool, i64), Status> {
        ByteStreamClient::new(self.channel.clone())
            .query_write_status(self.request(QueryWriteStatusRequest {
                resource_name: blob.upload(),
            }))
            .await
            .map(|r| (r.get_ref().complete, r.get_ref().committed_size))
    }

    pub(super) async fn committed(&self, blobs: &[&Blob]) {
        for blob in blobs {
            assert_eq!(self.query(blob).await.unwrap(), (true, blob.size as i64));
        }
    }

    pub(super) async fn read(&self, blobs: &[&Blob], present: bool) {
        let reply = self
            .cas()
            .batch_read_blobs(self.request(api::BatchReadBlobsRequest {
                digest_function: 1,
                digests: blobs.iter().map(|blob| blob.digest()).collect(),
                ..Default::default()
            }))
            .await
            .expect("batch read reply")
            .into_inner();
        assert_eq!(reply.responses.len(), blobs.len());
        for (row, blob) in reply.responses.iter().zip(blobs) {
            assert_eq!(row.digest.as_ref(), Some(&blob.digest()));
            assert_eq!(row.compressor, 0);
            let code = row.status.as_ref().map_or(0, |status| status.code);
            if present {
                assert_eq!(code, Code::Ok as i32, "{row:?}");
                assert_eq!(row.data.as_ref(), blob.bytes);
            } else {
                assert_eq!(code, Code::NotFound as i32, "{row:?}");
                assert!(row.data.is_empty());
            }
        }
    }
}

pub(super) fn wrong_member(status: &Status) -> bool {
    status.code() == Code::Unavailable && status.message() == WRONG_MEMBER
}
