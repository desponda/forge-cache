//! Authenticate streamed bytes and record their canonical chunk layout.

use super::{ChunkWindow, Key, Part};
use sha2::{Digest, Sha256};
use std::io::{self, Error, ErrorKind};

pub(super) struct Layout {
    key: Key,
    // Take the remaining length before each push so every error poisons
    // the builder, including an overrun rejected before hashing anything.
    remaining: Option<u64>,
    object: Sha256,
    window: ChunkWindow,
    parts: Vec<Part>,
}

impl Layout {
    pub(super) fn new(key: Key, size: u64) -> Self {
        Self {
            key,
            remaining: Some(size),
            object: Sha256::new(),
            window: ChunkWindow::new(),
            parts: Vec::new(),
        }
    }

    pub(super) fn push(&mut self, frame: &[u8]) -> io::Result<()> {
        let remaining = self.remaining.take().ok_or_else(layout_failed)?;
        let remaining = remaining
            .checked_sub(frame.len() as u64)
            .ok_or_else(|| Error::new(ErrorKind::InvalidInput, "excess large object data"))?;
        self.object.update(frame);
        self.window.push(frame, record(&mut self.parts))?;
        self.remaining = Some(remaining);
        Ok(())
    }

    /// Call only after the input has ended successfully.
    pub(super) fn finish(mut self) -> io::Result<Vec<Part>> {
        if self.remaining.ok_or_else(layout_failed)? != 0 {
            return Err(ErrorKind::UnexpectedEof.into());
        }
        if Key::from(self.object.finalize()) != self.key {
            return Err(Error::new(
                ErrorKind::InvalidInput,
                "large object digest mismatch",
            ));
        }
        self.window.finish(record(&mut self.parts))?;
        Ok(self.parts)
    }
}

fn layout_failed() -> Error {
    Error::other("large object layout already failed")
}

fn record(parts: &mut Vec<Part>) -> impl FnMut(&[u8], Key) -> io::Result<()> + '_ {
    move |bytes, hash| {
        let offset = parts.last().map_or(0, |part| part.offset + part.len as u64);
        parts.push(Part {
            hash,
            offset,
            len: bytes.len(),
        });
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use forge_storage::split;

    const MIN: usize = 16 << 10;
    const MAX: usize = 256 << 10;

    #[test]
    fn irregular_frames_match_reference_hashes_offsets_and_lengths() {
        let mut natural = vec![0; MIN + 2];
        natural[MIN..].copy_from_slice(&[104, 108]);
        let mut data = natural.repeat(3);
        data.extend(std::iter::repeat_n(7, MAX * 2 + 37));
        let expected: Vec<_> = split(&data).collect();
        assert!(expected.iter().map(|chunk| chunk.len()).eq([
            MIN + 2,
            MIN + 2,
            MIN + 2,
            MAX,
            MAX,
            37
        ]));
        for sizes in [
            &[MIN + 1, 1, MAX + MIN + 7, 3, 653][..],
            &[65536],
            &[data.len()],
        ] {
            let mut layout = Layout::new(Sha256::digest(&data).into(), data.len() as u64);
            let mut input = data.as_slice();
            for &size in sizes.iter().cycle() {
                if input.is_empty() {
                    break;
                }
                let (frame, rest) = input.split_at(size.min(input.len()));
                layout.push(&[]).unwrap();
                layout.push(frame).unwrap();
                input = rest;
            }
            let actual = layout.finish().unwrap();
            assert_eq!(actual.len(), expected.len());
            let mut offset = 0;
            for (part, expected) in actual.iter().zip(&expected) {
                assert_eq!(part.offset, offset);
                assert_eq!(part.len, expected.len());
                assert_eq!(part.hash, Key::from(Sha256::digest(expected)));
                offset += part.len as u64;
            }
            assert_eq!(offset, data.len() as u64);
        }
    }

    #[test]
    fn short_input_and_exact_length_digest_mismatch_are_distinguished() {
        let mut short = Layout::new(Sha256::digest(b"correct").into(), 7);
        short.push(b"bad").unwrap();
        let error = short.finish().err().expect("short input was accepted");
        assert_eq!(error.kind(), ErrorKind::UnexpectedEof);

        let mut wrong = Layout::new(Sha256::digest(b"correct").into(), 7);
        wrong.push(b"corrupt").unwrap();
        let error = wrong.finish().err().expect("wrong object was accepted");
        assert_eq!(error.kind(), ErrorKind::InvalidInput);
        assert_eq!(error.to_string(), "large object digest mismatch");
    }

    #[test]
    fn overrun_cannot_be_retried_or_finalized() {
        let mut layout = Layout::new(Sha256::digest(b"abcdef").into(), 6);
        layout.push(b"abc").unwrap();
        let error = layout.push(b"defg").unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidInput);
        assert_eq!(error.to_string(), "excess large object data");

        assert!(layout.push(b"def").is_err());
        assert!(layout.push(&[]).is_err());
        assert!(layout.finish().is_err());
    }

    #[test]
    fn failed_window_cannot_be_finalized() {
        let mut layout = Layout::new(Sha256::digest(b"x").into(), 1);
        layout
            .window
            .push(&vec![7; MAX], |_, _| Err(ErrorKind::WriteZero.into()))
            .unwrap_err();
        assert_eq!(
            layout.push(b"x").unwrap_err().to_string(),
            "CDC chunk callback already failed"
        );
        assert!(layout.finish().is_err());
    }
}
