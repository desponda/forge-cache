use super::{START, wire};
use sha2::{Digest as _, Sha256};
use std::{net::SocketAddrV4, time::Duration};
use tokio::time::timeout;
use tonic::{
    Code, Request, Status,
    metadata::{Ascii, MetadataValue},
    transport::{Channel, Endpoint},
};
use wire::{
    build::bazel::remote::execution::v2::{
        GetCapabilitiesRequest, capabilities_client::CapabilitiesClient,
    },
    google::bytestream::{
        QueryWriteStatusRequest, ReadRequest, WriteRequest, byte_stream_client::ByteStreamClient,
    },
};

const RPC: Duration = Duration::from_secs(35);
const FRAME: usize = 64 << 10;
type Pin = MetadataValue<Ascii>;
type Client = ByteStreamClient<Channel>;

pub(super) struct Blob {
    pub(super) key: [u8; 32],
    pub(super) size: usize,
    seed: u64,
}

impl Blob {
    pub(super) fn new(seed: u64, size: usize) -> Self {
        let mut hash = Sha256::new();
        let mut frame = vec![0; FRAME];
        for offset in (0..size).step_by(FRAME) {
            let frame = &mut frame[..FRAME.min(size - offset)];
            fill(seed, offset, frame);
            hash.update(frame);
        }
        Self {
            key: hash.finalize().into(),
            size,
            seed,
        }
    }

    fn name(&self) -> String {
        let hex = sha2::digest::Output::<Sha256>::from(self.key);
        format!("blobs/{hex:x}/{}", self.size)
    }

    fn upload(&self) -> String {
        format!("uploads/large-two-ack/{}", self.name())
    }
}

// Generate each part from its position and a per-object seed, independently
// of the request framing and the owner's CDC layout.
fn fill(seed: u64, mut offset: usize, mut bytes: &mut [u8]) {
    while !bytes.is_empty() {
        let index = (offset / 8) as u64;
        let mut word = index.wrapping_add(seed.wrapping_mul(1_u64 << 32));
        word = (word ^ (word >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        word = (word ^ (word >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        let word = (word ^ (word >> 31)).to_le_bytes();
        let start = offset % 8;
        let count = bytes.len().min(8 - start);
        bytes[..count].copy_from_slice(&word[start..start + count]);
        bytes = &mut bytes[count..];
        offset += count;
    }
}

fn request<T>(message: T, pin: Option<&Pin>) -> Request<T> {
    let mut request = Request::new(message);
    request.set_timeout(RPC);
    if let Some(pin) = pin {
        let typed = format!("large-v1.{}", pin.to_str().unwrap());
        request
            .metadata_mut()
            .insert("x-forge-static-replica-v1", typed.parse().unwrap());
    }
    request
}

pub(super) async fn connect(address: SocketAddrV4) -> Channel {
    assert!(address.ip().is_loopback());
    Endpoint::from_shared(format!("http://{address}"))
        .unwrap()
        .connect_timeout(START)
        .timeout(RPC)
        .connect()
        .await
        .expect("connect to fixture service")
}

pub(super) fn client(channel: Channel) -> Client {
    Client::new(channel).max_decoding_message_size(FRAME + 16)
}

pub(super) async fn owner_pin(channel: Channel, expected: Option<&Pin>) -> Pin {
    let response = CapabilitiesClient::new(channel)
        .max_decoding_message_size(4096)
        .get_capabilities(request(GetCapabilitiesRequest::default(), expected))
        .await
        .expect("probe exact large owner");
    let metadata = response.metadata();
    assert!(metadata.get("x-forge-static-replica-v1").is_none());
    let values = metadata.get_all("x-forge-large-replica-v1");
    let mut pins = values.iter();
    let pin = pins.next().expect("dedicated owner pin");
    assert!(pins.next().is_none());
    let raw = pin.to_str().unwrap();
    assert_eq!(raw.len(), 64);
    assert!(
        raw.bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    );
    if let Some(expected) = expected {
        assert_eq!(pin, expected, "large member identity changed");
    }
    pin.clone()
}

pub(super) async fn write(client: &mut Client, blob: &Blob) {
    assert_eq!(
        write_result(client, blob)
            .await
            .expect("exact large upload acknowledgement"),
        blob.size as i64
    );
}

pub(super) async fn write_result(client: &mut Client, blob: &Blob) -> Result<i64, Status> {
    let mut name = blob.upload();
    let (size, seed) = (blob.size, blob.seed);
    let frames = tokio_stream::iter((0..size).step_by(FRAME).map(move |offset| {
        let mut data = vec![0; FRAME.min(size - offset)];
        fill(seed, offset, &mut data);
        WriteRequest {
            resource_name: std::mem::take(&mut name),
            write_offset: offset as i64,
            finish_write: offset + data.len() == size,
            data,
        }
    }));
    let reply = timeout(RPC, client.write(request(frames, None)))
        .await
        .map_err(|_| Status::deadline_exceeded("routed write deadline"))??;
    Ok(reply.into_inner().committed_size)
}

pub(super) async fn status(client: &mut Client, pin: Option<&Pin>, blob: &Blob, present: bool) {
    let reply = timeout(
        RPC,
        client.query_write_status(request(
            QueryWriteStatusRequest {
                resource_name: blob.upload(),
            },
            pin,
        )),
    )
    .await
    .expect("upload status deadline");
    if present {
        let reply = reply.expect("acknowledged upload status").into_inner();
        assert_eq!(
            (reply.complete, reply.committed_size),
            (true, blob.size as i64)
        );
    } else {
        assert_eq!(
            reply
                .expect_err("unconfirmed upload was reported complete")
                .code(),
            Code::NotFound
        );
    }
}

pub(super) async fn read(client: &mut Client, pin: Option<&Pin>, blob: &Blob) {
    timeout(RPC, async {
        let mut stream = client
            .read(request(
                ReadRequest {
                    resource_name: blob.name(),
                    ..Default::default()
                },
                pin,
            ))
            .await
            .expect("open exact blob")
            .into_inner();
        let mut expected = vec![0; FRAME];
        let mut offset = 0;
        while let Some(frame) = stream
            .message()
            .await
            .expect("successful terminal read status")
        {
            let len = frame.data.len();
            assert!(len != 0 && len <= FRAME && len <= blob.size - offset);
            fill(blob.seed, offset, &mut expected[..len]);
            assert!(
                frame.data.as_ref() == &expected[..len],
                "bad bytes at {offset}"
            );
            offset += len;
        }
        assert_eq!(offset, blob.size, "short blob");
    })
    .await
    .expect("whole read deadline");
}
