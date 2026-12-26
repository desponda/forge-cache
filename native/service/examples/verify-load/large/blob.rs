//! Recreate each 64 KiB frame on demand. The fixture and readback never hold
//! an object-sized buffer.
use crate::{Result, api, wire::google::bytestream as stream};
use sha2::{Digest as _, Sha256};
use std::time::Duration;
use tonic::{Request, transport::Channel};

const FRAME: usize = 64 << 10;
const SEED: u64 = 0xdc73_09cb_168d_31a1;
const DEADLINE: Duration = Duration::from_secs(30);
pub(crate) type Client = stream::byte_stream_client::ByteStreamClient<Channel>;

pub(crate) struct Blob {
    pub digest: api::Digest,
    pub key: [u8; 32],
    size: usize,
}

fn frame(offset: usize, size: usize) -> Vec<u8> {
    let length = FRAME.min(size - offset);
    let mut bytes = Vec::with_capacity(length);
    for index in 0..length.div_ceil(8) {
        let counter = (offset / 8 + index) as u64;
        let mut word = SEED.wrapping_add(counter.wrapping_mul(0x9e37_79b9_7f4a_7c15));
        word = (word ^ (word >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        word = (word ^ (word >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        let data = (word ^ (word >> 31)).to_le_bytes();
        bytes.extend_from_slice(&data[..8.min(length - bytes.len())]);
    }
    bytes
}

impl Blob {
    pub(crate) fn new(size: usize) -> Self {
        let mut hash = Sha256::new();
        for offset in (0..size).step_by(FRAME) {
            hash.update(frame(offset, size));
        }
        let hash = hash.finalize();
        Self {
            digest: api::Digest {
                hash: format!("{hash:x}"),
                size_bytes: size as i64,
            },
            key: hash.into(),
            size,
        }
    }

    fn resource(&self) -> String {
        format!("blobs/{}/{}", self.digest.hash, self.size)
    }

    pub(crate) async fn upload(&self, client: &mut Client) -> Result<()> {
        let size = self.size;
        let name = format!(
            "uploads/00000000-0000-4000-8000-000000000001/{}",
            self.resource()
        );
        let frames = (0..size).step_by(FRAME).map(move |offset| {
            let data = frame(offset, size);
            stream::WriteRequest {
                resource_name: if offset == 0 {
                    name.clone()
                } else {
                    String::new()
                },
                write_offset: offset as i64,
                finish_write: offset + data.len() == size,
                data,
            }
        });
        let mut request = Request::new(tokio_stream::iter(frames));
        request.set_timeout(DEADLINE);
        let response = tokio::time::timeout(DEADLINE, client.write(request))
            .await??
            .into_inner();
        if response.committed_size != size as i64 {
            return Err("wrong committed size from router".into());
        }
        Ok(())
    }

    pub(crate) async fn download(&self, client: &mut Client) -> Result<()> {
        self.read(client, false).await
    }

    pub(crate) async fn download_strict(&self, client: &mut Client) -> Result<()> {
        self.read(client, true).await
    }

    async fn read(&self, client: &mut Client, strict: bool) -> Result<()> {
        let mut request = Request::new(stream::ReadRequest {
            resource_name: self.resource(),
            ..Default::default()
        });
        request.set_timeout(DEADLINE);
        tokio::time::timeout(DEADLINE, async {
            let mut body = client.read(request).await?.into_inner();
            let mut hash = Sha256::new();
            let mut length = 0usize;
            while let Some(reply) = body.message().await? {
                length = length
                    .checked_add(reply.data.len())
                    .ok_or("read size overflow")?;
                if reply.data.is_empty() || length > self.size {
                    return Err("invalid download frame".into());
                }
                hash.update(reply.data);
            }
            let trailers = body.trailers().await?;
            if strict {
                crate::traffic::require_ok(trailers.as_ref())?;
            }
            if length != self.size || <[u8; 32]>::from(hash.finalize()) != self.key {
                return Err("download bytes differ from the fixture".into());
            }
            Ok(())
        })
        .await?
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn distinct_full_frames_and_a_partial_last_frame() {
        let size = FRAME * 2 + 37;
        let first = frame(0, size);
        let second = frame(FRAME, size);
        let last = frame(FRAME * 2, size);
        assert_eq!((first.len(), second.len(), last.len()), (FRAME, FRAME, 37));
        assert_ne!(first, second);
        assert_eq!(&frame(FRAME * 2, size + 1)[..37], &last[..]);
        let joined: Vec<_> = [first, second, last].concat();
        let expected: [u8; 32] = Sha256::digest(joined).into();
        assert_eq!(Blob::new(size).key, expected);
    }
}
