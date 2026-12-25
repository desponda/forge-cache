//! Incremental CDC v1 for one object. The caller supplies contiguous bytes and
//! stages each emitted chunk before returning from the callback. Chunk identity
//! alone cannot authorize publication. The caller must still validate the whole
//! object and commit its manifest after the stream succeeds.

use sha2::{Digest, Sha256};
use std::{io, sync::LazyLock};

const MIN: usize = 16 * 1024;
const MAX: usize = 256 * 1024;

// On-disk CDC v1 parameters match forge_storage::split. Its Gear table is private.
static GEAR: LazyLock<[u32; 256]> = LazyLock::new(|| {
    std::array::from_fn(|i| {
        let hash = Sha256::digest([i as u8]);
        u32::from_le_bytes([hash[0], hash[1], hash[2], hash[3]])
    })
});

struct Pending {
    bytes: Vec<u8>,
    hash: u32,
}

pub(super) struct ChunkWindow {
    pending: Option<Pending>,
}

impl ChunkWindow {
    pub(super) fn new() -> Self {
        Self {
            pending: Some(Pending {
                bytes: Vec::with_capacity(MAX),
                hash: 0,
            }),
        }
    }

    /// Supply bytes in object order. Empty frames are allowed. A CDC boundary
    /// emits immediately, even if further bytes in the same frame remain.
    /// Payload scratch retains one chunk in addition to the caller's frame.
    /// A callback error terminates the window and discards any unconsumed input.
    pub(super) fn push(
        &mut self,
        mut frame: &[u8],
        mut emit: impl FnMut(&[u8], [u8; 32]) -> io::Result<()>,
    ) -> io::Result<()> {
        let mut pending = self.pending.take().ok_or_else(window_failed)?;
        let gear = &*GEAR;
        while !frame.is_empty() {
            let len = pending.bytes.len();
            let take = frame.len().min(MAX - len);
            let skip = MIN.saturating_sub(len).min(take);
            let cut = frame[skip..take].iter().position(|&byte| {
                pending.hash = (pending.hash << 1).wrapping_add(gear[byte as usize]);
                pending.hash & 0xffff == 0
            });
            // Only bytes up through the first match belong to this chunk.
            let used = cut.map_or(take, |i| skip + i + 1);
            pending.bytes.extend_from_slice(&frame[..used]);
            frame = &frame[used..];
            if cut.is_some() || pending.bytes.len() == MAX {
                let bytes = &pending.bytes;
                emit(bytes, Sha256::digest(bytes).into())?;
                pending.bytes.clear();
                pending.hash = 0;
            }
        }
        self.pending = Some(pending);
        Ok(())
    }

    /// Flush the final short chunk after clean EOF. Drop the window on input
    /// error or cancellation so an incomplete tail never reaches the callback.
    pub(super) fn finish(
        self,
        mut emit: impl FnMut(&[u8], [u8; 32]) -> io::Result<()>,
    ) -> io::Result<()> {
        let pending = self.pending.ok_or_else(window_failed)?;
        if !pending.bytes.is_empty() {
            emit(&pending.bytes, Sha256::digest(&pending.bytes).into())?;
        }
        Ok(())
    }
}

fn window_failed() -> io::Error {
    io::Error::other("CDC chunk callback already failed")
}

#[cfg(test)]
mod tests {
    use super::*;
    use forge_storage::split;

    fn check(data: &[u8], frame_sizes: &[usize]) {
        let mut expected = split(data);
        let mut compare = |actual: &[u8], digest| {
            let chunk = expected.next().expect("unexpected streaming chunk");
            assert_eq!(actual, chunk);
            assert_eq!(digest, <[u8; 32]>::from(Sha256::digest(chunk)));
            Ok(())
        };
        let mut window = ChunkWindow::new();
        let mut remaining = data;
        for &size in frame_sizes.iter().cycle() {
            window.push(&[], &mut compare).unwrap();
            if remaining.is_empty() {
                break;
            }
            let (frame, rest) = remaining.split_at(size.min(remaining.len()));
            window.push(frame, &mut compare).unwrap();
            remaining = rest;
        }
        window.finish(compare).unwrap();
        assert!(expected.next().is_none(), "missing streaming chunk");
    }

    #[test]
    fn agrees_at_minimum_maximum_and_short_eof() {
        let bytes = vec![7; MAX * 2 + 1];
        for len in [
            0,
            1,
            MIN - 1,
            MIN,
            MIN + 1,
            MAX - 1,
            MAX,
            MAX + 1,
            MAX * 2 + 1,
        ] {
            for frames in [&[65536][..], &[MIN - 1, 1, 1, 2, 65535], &[MAX * 2 + 1]] {
                check(&bytes[..len], frames);
            }
        }
        assert!(split(&bytes).map(<[u8]>::len).eq([MAX, MAX, 1]));
    }

    #[test]
    fn natural_cut_emits_on_matching_byte_and_resets_within_frame() {
        // These two bytes produce a Gear match immediately after the skipped prefix.
        let mut chunk = vec![0; MIN + 2];
        chunk[MIN..].copy_from_slice(&[104, 108]);
        let data = chunk.repeat(3);
        assert!(split(&data).map(<[u8]>::len).eq([MIN + 2; 3]));
        check(&data, &[1]);
        let mut emitted = 0;
        let mut window = ChunkWindow::new();
        window
            .push(&data[..MIN + 1], |_, _| panic!("premature cut"))
            .unwrap();
        window
            .push(&data[MIN + 1..], |bytes, _| {
                assert_eq!(bytes, chunk);
                emitted += 1;
                Ok(())
            })
            .unwrap();
        assert_eq!(emitted, 3);
        window.finish(|_, _| panic!("empty tail")).unwrap();
    }

    #[test]
    fn matches_slice_for_seeded_payloads_and_prefix_edits() {
        for seed in [3_u64, 19, 503, 857] {
            let mut state = seed;
            let mut bytes = vec![0x41; MAX * 2 + 887];
            for byte in &mut bytes[1..] {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                *byte = state as u8;
            }
            for data in [&bytes[..], &bytes[1..]] {
                check(data, &[65536]);
                check(data, &[127, 65535, 3, 32771, 509]);
            }
        }
    }

    #[test]
    fn emits_without_buffering_the_object() {
        let frame = [7; 65536];
        let full_digest: [u8; 32] = Sha256::digest(vec![7; MAX]).into();
        let mut window = ChunkWindow::new();
        let mut emitted = 0;
        for index in 0..64 {
            window
                .push(&frame, |bytes, digest| {
                    assert_eq!(bytes.len(), MAX);
                    assert_eq!(digest, full_digest);
                    emitted += 1;
                    Ok(())
                })
                .unwrap();
            let pending = &window.pending.as_ref().unwrap().bytes;
            assert_eq!(pending.len(), (index + 1) * frame.len() % MAX);
            assert_eq!(pending.capacity(), MAX);
            assert_eq!(emitted, (index + 1) * frame.len() / MAX);
        }
        window.finish(|_, _| panic!("empty tail")).unwrap();
    }

    #[test]
    fn callback_failure_does_not_retry_or_emit_a_tail() {
        let mut window = ChunkWindow::new();
        let input = vec![7; MAX + 11];
        let error = window
            .push(&input, |chunk, _| {
                assert_eq!(chunk.len(), MAX);
                Err(io::Error::from(io::ErrorKind::WriteZero))
            })
            .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::WriteZero);
        assert!(
            window
                .push(&[9], |_, _| panic!("failed window emitted"))
                .is_err()
        );
        assert!(
            window
                .finish(|_, _| panic!("failed window finalized"))
                .is_err()
        );
    }
}
