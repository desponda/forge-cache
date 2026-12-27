//! Bounded ByteStream traffic and exact payloads for the large edge fixtures.
use super::*;

use sha2::{Digest, Sha256};
use tonic::{Request, Status, transport::Channel};
use wire::google::bytestream::{
    QueryWriteStatusRequest, ReadRequest, WriteRequest, byte_stream_client::ByteStreamClient,
};

pub(super) const FRAME: usize = 64 << 10;
pub(super) const STANDARD_LIMIT: usize = 16 << 20;
pub(super) const LARGE_LIMIT: usize = 128 << 20;
pub(super) const TRANSFER: Duration = Duration::from_secs(35);
const PIN_HEADER: &str = "x-forge-static-replica-v1";

pub(super) fn blob_name(key: &api::Digest) -> String {
    format!("blobs/{}/{}", key.hash, key.size_bytes)
}

fn upload_name(key: &api::Digest) -> String {
    format!("uploads/disposable-large/{}", blob_name(key))
}

pub(super) fn slab(index: usize) -> u8 {
    (index % 251) as u8
}

pub(super) fn payload_digest(size: usize) -> api::Digest {
    let mut hash = Sha256::new();
    let mut frame = vec![0; FRAME];
    for (index, offset) in (0..size).step_by(FRAME).enumerate() {
        frame.fill(slab(index));
        hash.update(&frame[..(size - offset).min(FRAME)]);
    }
    api::Digest {
        hash: format!("{:x}", hash.finalize()),
        size_bytes: size as i64,
    }
}

pub(super) struct Streams {
    pub(super) wire: ByteStreamClient<Channel>,
    pin: Option<String>,
}

impl Streams {
    pub(super) fn new(service: &Service, owner_pin: Option<&str>) -> Self {
        let channel =
            tonic::transport::Endpoint::from_shared(format!("http://{}", service.ready.address))
                .unwrap()
                .connect_timeout(START)
                .connect_lazy();
        Self {
            wire: ByteStreamClient::new(channel),
            pin: owner_pin.map(|pin| format!("large-v1.{pin}")),
        }
    }

    pub(super) fn request<T>(&self, body: T) -> Request<T> {
        let mut request = Request::new(body);
        request.set_timeout(TRANSFER);
        if let Some(pin) = &self.pin {
            request
                .metadata_mut()
                .insert(PIN_HEADER, pin.parse().unwrap());
        }
        request
    }

    pub(super) async fn upload(&mut self, key: &api::Digest) -> Result<i64, Status> {
        let size = usize::try_from(key.size_bytes).unwrap();
        let name = upload_name(key);
        let frames = (0..size).step_by(FRAME).map(move |offset| {
            let len = (size - offset).min(FRAME);
            WriteRequest {
                resource_name: if offset == 0 {
                    name.clone()
                } else {
                    String::new()
                },
                write_offset: offset as i64,
                data: vec![slab(offset / FRAME); len],
                finish_write: offset + len == size,
            }
        });
        let request = self.request(tokio_stream::iter(frames));
        Ok(timeout(TRANSFER, self.wire.write(request))
            .await
            .expect("large upload deadline")?
            .into_inner()
            .committed_size)
    }

    pub(super) async fn status(&mut self, key: &api::Digest, expected: Code) {
        let request = self.request(QueryWriteStatusRequest {
            resource_name: upload_name(key),
        });
        let response = timeout(TRANSFER, self.wire.query_write_status(request))
            .await
            .expect("status deadline");
        if expected == Code::Ok {
            let status = response.expect("verified write status").into_inner();
            assert!(status.complete);
            assert_eq!(status.committed_size, key.size_bytes);
        } else {
            assert_eq!(response.unwrap_err().code(), expected);
        }
    }

    pub(super) async fn range(&mut self, key: &api::Digest, expected: Code) {
        // Cross a slab boundary near EOF, including the boundary at
        // exactly 16 MiB in the default fixture.
        let end = usize::try_from(key.size_bytes).unwrap();
        let start = end - FRAME - 19;
        let request = self.request(ReadRequest {
            resource_name: blob_name(key),
            read_offset: start as i64,
            read_limit: (end - start) as i64,
        });
        timeout(TRANSFER, async {
            let read = self.wire.read(request).await;
            if expected != Code::Ok {
                assert_eq!(
                    read.unwrap_err().code(),
                    expected,
                    "expected opening refusal"
                );
                return;
            }
            let mut body = read.expect("open verified range").into_inner();
            let mut at = start;
            while let Some(frame) = body.message().await.expect("clean range completion") {
                assert!(!frame.data.is_empty() && frame.data.len() <= end - at);
                for &byte in &frame.data {
                    assert_eq!(byte, slab(at / FRAME), "wrong range byte at {at}");
                    at += 1;
                }
            }
            assert_eq!(at, end);
        })
        .await
        .expect("range deadline");
    }
}
