//! Bounded independent readers over an authenticated sealed spool.

use crate::frontend::spool_lease::SpoolFile;
use std::{
    io::{self, ErrorKind, Read, Seek, SeekFrom},
    sync::Arc,
};

pub(crate) fn frame(spool: Arc<SpoolFile>, offset: u64, len: usize) -> io::Result<Vec<u8>> {
    if len > super::FRAME
        || offset
            .checked_add(len as u64)
            .is_none_or(|end| end > spool.len())
    {
        return Err(io::Error::new(
            ErrorKind::InvalidInput,
            "invalid spool frame range",
        ));
    }
    let mut reader = ReplayReader::new(spool);
    reader.seek(SeekFrom::Start(offset))?;
    let mut data = vec![0; len];
    reader.read_exact(&mut data)?;
    Ok(data)
}

struct ReplayReader {
    spool: Arc<SpoolFile>,
    position: u64,
}

impl ReplayReader {
    /// The sealed spool supplies its authenticated length; callers cannot
    /// select a shorter or longer replay view.
    pub(crate) fn new(spool: Arc<SpoolFile>) -> Self {
        Self { spool, position: 0 }
    }
}

impl Clone for ReplayReader {
    fn clone(&self) -> Self {
        Self {
            spool: Arc::clone(&self.spool),
            position: self.position,
        }
    }
}

impl Read for ReplayReader {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        if buffer.is_empty() || self.position == self.spool.len() {
            return Ok(0);
        }
        let available = self.spool.len() - self.position;
        let wanted = buffer
            .len()
            .min(usize::try_from(available).unwrap_or(usize::MAX));
        let read = self.spool.read_at(&mut buffer[..wanted], self.position)?;
        self.position =
            self.position
                .checked_add(u64::try_from(read).map_err(|_| {
                    io::Error::new(ErrorKind::InvalidData, "replay cursor overflow")
                })?)
                .filter(|&next| next <= self.spool.len())
                .ok_or_else(|| io::Error::new(ErrorKind::InvalidData, "replay cursor overflow"))?;
        Ok(read)
    }
}

impl Seek for ReplayReader {
    fn seek(&mut self, from: SeekFrom) -> io::Result<u64> {
        let len = self.spool.len();
        let position = match from {
            SeekFrom::Start(position) => position,
            SeekFrom::Current(offset) => add_signed(self.position, offset)?,
            SeekFrom::End(offset) => add_signed(len, offset)?,
        };
        if position > len {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "seek exceeds sealed spool length",
            ));
        }
        self.position = position;
        Ok(position)
    }
}

fn add_signed(base: u64, offset: i64) -> io::Result<u64> {
    let result = i128::from(base) + i128::from(offset);
    u64::try_from(result).map_err(|_| io::Error::new(ErrorKind::InvalidInput, "seek overflow"))
}

#[cfg(test)]
mod tests {
    use super::ReplayReader;
    use crate::{
        cas_dir::Dir,
        frontend::spool_lease::{SpoolFile, SpoolLease},
    };
    use sha2::{Digest, Sha256};
    use std::{
        io::{self, ErrorKind, Read, Seek, SeekFrom},
        sync::Arc,
    };

    fn kind<T>(result: io::Result<T>) -> ErrorKind {
        result.err().expect("expected lease conflict").kind()
    }

    fn seal(lease: &SpoolLease, bytes: &[u8]) -> Arc<SpoolFile> {
        lease
            .create(bytes.len() as u64)
            .unwrap()
            .append(0, bytes)
            .unwrap()
            .seal(Sha256::digest(bytes).into())
            .unwrap()
    }

    #[test]
    fn final_reader_keeps_directory_lease_and_uses_its_own_offset() {
        let dir = Dir::new();
        let lease = SpoolLease::open(&dir.0, 2, 32).unwrap();
        let spool = seal(&lease, b"abcdefgh");
        let mut first = ReplayReader::new(Arc::clone(&spool));
        let mut other = first.clone();
        other.seek(SeekFrom::Start(6)).unwrap();

        drop(lease);
        drop(spool);
        let mut bytes = [0; 4];
        assert_eq!(first.read(&mut bytes).unwrap(), 4);
        assert_eq!(&bytes, b"abcd");
        assert_eq!(other.read(&mut bytes).unwrap(), 2);
        assert_eq!(&bytes[..2], b"gh");
        drop(other);
        first.seek(SeekFrom::Start(4)).unwrap();
        assert_eq!(first.read(&mut bytes).unwrap(), 4);
        assert_eq!(&bytes, b"efgh");
        assert_eq!(first.read(&mut bytes).unwrap(), 0);
        assert_eq!(kind(SpoolLease::open(&dir.0, 2, 32)), ErrorKind::WouldBlock);

        drop(first);
        assert!(SpoolLease::open(&dir.0, 2, 32).is_ok());
    }

    #[tokio::test]
    async fn dropped_stream_owner_keeps_spool_leased_until_reader_task_finishes() {
        use tokio::sync::oneshot;

        let dir = Dir::new();
        let payload = b"verified staged bytes survive stream cancellation";
        let lease = SpoolLease::open(&dir.0, 1, payload.len() as u64).unwrap();
        let spool = seal(&lease, payload);
        let stream_owner = Arc::clone(&spool);
        let reader = ReplayReader::new(Arc::clone(&spool));
        drop(spool);

        let (started_tx, started_rx) = oneshot::channel();
        let (continue_tx, continue_rx) = oneshot::channel();
        let task = tokio::spawn(async move {
            let mut reader = reader;
            let mut prefix = [0; 8];
            reader.read_exact(&mut prefix).unwrap();
            started_tx.send(()).unwrap();
            continue_rx.await.unwrap();
            let mut actual = prefix.to_vec();
            reader.read_to_end(&mut actual).unwrap();
            actual
        });

        started_rx.await.unwrap();
        // Dropping the cancelled stream's owner must not release the spool
        // while the independent reader task still owns its replay handle.
        drop(stream_owner);
        drop(lease);
        assert_eq!(
            kind(SpoolLease::open(&dir.0, 1, payload.len() as u64)),
            ErrorKind::WouldBlock
        );

        continue_tx.send(()).unwrap();
        assert_eq!(task.await.unwrap(), payload);
        assert!(SpoolLease::open(&dir.0, 1, payload.len() as u64).is_ok());
    }

    #[test]
    fn replay_stops_at_the_sealed_length_and_reports_premature_eof() {
        let dir = Dir::new();
        let lease = SpoolLease::open(&dir.0, 2, 32).unwrap();
        let spool = seal(&lease, b"first");
        let next = seal(&lease, b"next payload");
        let mut replay = ReplayReader::new(spool);
        let mut bytes = [0; 32];
        assert_eq!(replay.read(&mut bytes).unwrap(), 5);
        assert_eq!(&bytes[..5], b"first");
        assert_eq!(replay.read(&mut bytes).unwrap(), 0);
        assert_eq!(next.len(), 12);
        drop(next);

        let broken = seal(&lease, b"abcdefgh");
        broken.truncate_for_test(3).unwrap();
        let mut replay = ReplayReader::new(broken);
        replay.seek(SeekFrom::Start(0)).unwrap();
        // No prefix of a truncated verification block can be returned.
        assert_eq!(
            replay.read(&mut bytes).unwrap_err().kind(),
            ErrorKind::UnexpectedEof
        );
        assert_eq!(replay.stream_position().unwrap(), 0);
    }

    #[test]
    fn seeking_cannot_escape_the_authenticated_extent() {
        let dir = Dir::new();
        let lease = SpoolLease::open(&dir.0, 1, 8).unwrap();
        let mut replay = ReplayReader::new(seal(&lease, b"12345678"));
        assert_eq!(replay.seek(SeekFrom::Start(0)).unwrap(), 0);
        assert_eq!(replay.seek(SeekFrom::Current(1)).unwrap(), 1);
        assert_eq!(replay.seek(SeekFrom::End(0)).unwrap(), 8);
        for seek in [
            SeekFrom::Start(9),
            SeekFrom::Current(1),
            SeekFrom::Current(i64::MAX),
            SeekFrom::End(-9),
            SeekFrom::End(i64::MAX),
        ] {
            let before = replay.stream_position().unwrap();
            assert_eq!(
                replay.seek(seek).unwrap_err().kind(),
                ErrorKind::InvalidInput
            );
            assert_eq!(replay.stream_position().unwrap(), before);
        }
    }

    #[test]
    fn large_replays_advance_in_bounded_read_at_windows() {
        const WINDOW: usize = 64 << 10;
        let dir = Dir::new();
        let payload: Vec<u8> = (0..WINDOW * 2 + 7)
            .map(|index| (index % 251) as u8)
            .collect();
        let lease = SpoolLease::open(&dir.0, 1, payload.len() as u64).unwrap();
        let mut replay = ReplayReader::new(seal(&lease, &payload));
        let mut output = vec![0; payload.len()];
        let mut offset = 0;
        for expected in [WINDOW, WINDOW, 7] {
            let end = offset + expected;
            assert_eq!(replay.read(&mut output[offset..]).unwrap(), expected);
            offset = end;
        }
        let mismatch = output
            .iter()
            .zip(&payload)
            .position(|(actual, expected)| actual != expected);
        assert!(mismatch.is_none(), "replay differs at byte {mismatch:?}");
        assert_eq!(replay.read(&mut output).unwrap(), 0);
    }
}
