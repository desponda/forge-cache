use crate::{
    Result,
    wire::google::bytestream::{
        QueryWriteStatusRequest, ReadRequest, WriteRequest, byte_stream_client::ByteStreamClient,
    },
};
use sha2::{Digest, Sha256};
use std::{ops::Range, time::Duration};
use tonic::{Code, Request, transport::Channel};

pub type Client = ByteStreamClient<Channel>;
pub const MAX_READ_FRAME: usize = 64 << 10;
pub const FRAGMENTS: [usize; 3] = [23 * 1024 + 5, 61 * 1024 - 11, 8197];
pub const SEED: u64 = 0x4da5_f907_31cb_d924;
pub const RANGE_BYTES: usize = (256 << 10) + 37;
pub const RPC_LIMIT: Duration = Duration::from_secs(35);

pub struct Blob {
    pub size: usize,
    pub hash: String,
    variant: u64,
}

// Counter-based SplitMix64 permits independent generation from any byte offset.
// The key varies with the declared size, so the cases have distinct prefixes.
fn fill(size: usize, variant: u64, mut offset: usize, mut output: &mut [u8]) {
    while !output.is_empty() {
        let mut word = (SEED ^ (size as u64).rotate_left(32) ^ variant)
            .wrapping_add((offset as u64 / 8 + 1).wrapping_mul(0x9e37_79b9_7f4a_7c15));
        word = (word ^ (word >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        word = (word ^ (word >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        let bytes = (word ^ (word >> 31)).to_le_bytes();
        let start = offset % bytes.len();
        let take = (bytes.len() - start).min(output.len());
        output[..take].copy_from_slice(&bytes[start..start + take]);
        output = &mut output[take..];
        offset += take;
    }
}

impl Blob {
    pub fn new(size: usize) -> Self {
        Self::variant(size, 0)
    }

    pub fn variant(size: usize, variant: u64) -> Self {
        let mut hash = Sha256::new();
        let mut buffer = [0; MAX_READ_FRAME];
        for offset in (0..size).step_by(buffer.len()) {
            let used = buffer.len().min(size - offset);
            fill(size, variant, offset, &mut buffer[..used]);
            hash.update(&buffer[..used]);
        }
        Self {
            size,
            hash: format!("{:x}", hash.finalize()),
            variant,
        }
    }

    pub(super) fn bytes(&self) -> Vec<u8> {
        let mut bytes = vec![0; self.size];
        fill(self.size, self.variant, 0, &mut bytes);
        bytes
    }

    pub fn range(&self) -> Range<usize> {
        let start = self.size / 2 - 31;
        start..start + RANGE_BYTES
    }

    fn read_name(&self) -> String {
        format!("blobs/{}/{}", self.hash, self.size)
    }

    fn write_name(&self, session: &str) -> String {
        format!("uploads/{session}/{}", self.read_name())
    }

    pub(super) fn frames(&self, session: &str) -> impl Iterator<Item = WriteRequest> + use<> {
        let size = self.size;
        let variant = self.variant;
        let mut name = self.write_name(session);
        let mut offset = 0;
        let mut fragments = FRAGMENTS.into_iter().cycle();
        std::iter::from_fn(move || {
            if offset == size {
                return None;
            }
            let len = fragments.next().unwrap().min(size - offset);
            let mut data = vec![0; len];
            fill(size, variant, offset, &mut data);
            let frame = WriteRequest {
                resource_name: std::mem::take(&mut name),
                write_offset: offset as i64,
                finish_write: offset + len == size,
                data,
            };
            offset += len;
            Some(frame)
        })
    }

    pub async fn query(&self, client: &mut Client, session: &str, complete: bool) -> Result<()> {
        let result = client
            .query_write_status(request(QueryWriteStatusRequest {
                resource_name: self.write_name(session),
            }))
            .await;
        match (complete, result) {
            (false, Err(error)) if error.code() == Code::NotFound => Ok(()),
            (true, Ok(reply)) => {
                let reply = reply.into_inner();
                if !reply.complete || reply.committed_size != self.size as i64 {
                    return Err(format!("incorrect committed status {reply:?}").into());
                }
                Ok(())
            }
            (_, Err(error)) => Err(error.into()),
            (false, Ok(_)) => Err("fresh store unexpectedly contained the fixture".into()),
        }
    }

    pub async fn upload(&self, client: &mut Client, session: &str) -> Result<usize> {
        self.upload_frames(client, self.frames(session)).await
    }

    pub(super) async fn upload_frames(
        &self,
        client: &mut Client,
        frames: impl Iterator<Item = WriteRequest> + Send + 'static,
    ) -> Result<usize> {
        let reply = client
            .write(request(tokio_stream::iter(frames)))
            .await?
            .into_inner();
        if reply.committed_size != self.size as i64 {
            return Err(format!("wrong committed size {}", reply.committed_size).into());
        }
        Ok(self.size)
    }

    pub async fn read(&self, client: &mut Client, range: Range<usize>) -> Result<usize> {
        let full = range == (0..self.size);
        let mut stream = client
            .read(request(ReadRequest {
                resource_name: self.read_name(),
                read_offset: range.start as i64,
                read_limit: if full { 0 } else { range.len() as i64 },
            }))
            .await?
            .into_inner();
        let mut digest = full.then(Sha256::new);
        let mut at = range.start;
        let mut expected = [0; MAX_READ_FRAME];
        while let Some(frame) = stream.message().await? {
            let len = frame.data.len();
            if len == 0 || len > expected.len() || len > range.end - at {
                return Err(format!("invalid read frame of {len} bytes at {at}").into());
            }
            fill(self.size, self.variant, at, &mut expected[..len]);
            if frame.data.as_ref() != &expected[..len] {
                return Err(format!("payload mismatch in frame at {at}").into());
            }
            if let Some(digest) = &mut digest {
                digest.update(&frame.data);
            }
            at += len;
        }
        if at != range.end
            || digest.is_some_and(|hash| format!("{:x}", hash.finalize()) != self.hash)
        {
            return Err(format!("incorrect read length or digest for {range:?}").into());
        }
        Ok(range.len())
    }
}

pub fn request<T>(message: T) -> Request<T> {
    let mut request = Request::new(message);
    request.set_timeout(RPC_LIMIT);
    request
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fixture_frames_match_the_independent_object_digest() {
        let fixture = Blob::new(128 * 1024 + 37);
        assert_eq!(
            fixture.hash,
            "df0b8e5268164c4b01a76a690d6358ca1efabf64b1db6b0a5eebf8f50f1cf487"
        );
        let mut digest = Sha256::new();
        let mut at = 0;
        let mut finishes = 0;
        for frame in fixture.frames("check") {
            assert_eq!(frame.write_offset, at as i64);
            assert_eq!(frame.resource_name.is_empty(), at != 0);
            at += frame.data.len();
            assert_eq!(frame.finish_write, at == fixture.size);
            finishes += usize::from(frame.finish_write);
            digest.update(frame.data);
        }
        assert_eq!((at, finishes), (fixture.size, 1));
        assert_eq!(format!("{:x}", digest.finalize()), fixture.hash);
    }

    #[test]
    fn unaligned_slice_matches_versioned_fixture() {
        let mut bytes = [0; 13];
        fill(1024, 0, 5, &mut bytes);
        assert_eq!(
            bytes,
            [110, 170, 74, 92, 246, 95, 125, 157, 93, 172, 34, 217, 33]
        );
    }

    #[test]
    fn disjoint_fixture_matches_independent_digest() {
        let fixture = Blob::variant(4096, 31);
        assert_eq!(
            fixture.hash,
            "430a5d3cb5e1826a8094046797ead6215c1f8d7facc73506cee03a30dc44c744"
        );
        assert_ne!(fixture.hash, Blob::new(4096).hash);
        let payload: Vec<_> = fixture
            .frames("check")
            .flat_map(|frame| frame.data)
            .collect();
        assert_eq!(format!("{:x}", Sha256::digest(payload)), fixture.hash);
    }
}
