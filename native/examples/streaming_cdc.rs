//! Compare frame-independent CDC v1 chunk identity with the slice splitter.
use forge_storage::split;
use sha2::{Digest, Sha256};
use std::hint::black_box;
use std::io::{self, BufRead, BufReader, Read};
use std::sync::LazyLock;
use std::time::Instant;

const MIN: usize = 16 * 1024;
const MAX: usize = 256 * 1024;
const SEED: u32 = 42;

#[cfg(test)]
#[path = "placement_reuse/corpus.rs"]
mod corpus;

// Derive the published CDC v1 table locally so this example needs no library API.
static GEAR: LazyLock<[u32; 256]> = LazyLock::new(|| {
    std::array::from_fn(|i| {
        let digest = Sha256::digest([i as u8]);
        u32::from_le_bytes(digest[..4].try_into().unwrap())
    })
});

#[derive(Debug, PartialEq, Eq)]
struct Chunk {
    len: usize,
    digest: [u8; 32],
}

struct StreamingCdc<R> {
    source: R,
    done: bool,
}

impl<R: BufRead> StreamingCdc<R> {
    fn new(source: R) -> Self {
        Self {
            source,
            done: false,
        }
    }
}

impl<R: BufRead> Iterator for StreamingCdc<R> {
    type Item = io::Result<Chunk>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.done {
            return None;
        }
        let gear = &*GEAR;
        let mut sha = Sha256::new();
        let mut len = 0;
        let mut hash = 0_u32;
        loop {
            let available = match self.source.fill_buf() {
                Ok(bytes) => bytes,
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(error) => {
                    self.done = true;
                    return Some(Err(error));
                }
            };
            if available.is_empty() {
                self.done = true;
                break;
            }
            let take = available.len().min(MAX - len);
            let skip = MIN.saturating_sub(len).min(take);
            let cut = available[skip..take].iter().position(|&byte| {
                hash = (hash << 1).wrapping_add(gear[byte as usize]);
                hash & 0xffff == 0
            });
            let used = cut.map_or(take, |i| skip + i + 1);
            sha.update(&available[..used]);
            self.source.consume(used);
            len += used;
            if cut.is_some() || len == MAX {
                break;
            }
        }
        (len != 0).then(|| {
            Ok(Chunk {
                len,
                digest: sha.finalize().into(),
            })
        })
    }
}

fn identify(bytes: &[u8]) -> Chunk {
    Chunk {
        len: bytes.len(),
        digest: Sha256::digest(bytes).into(),
    }
}

struct Generated {
    state: u32,
    remaining: usize,
}

impl Generated {
    fn new(remaining: usize) -> Self {
        Self {
            state: SEED,
            remaining,
        }
    }
}

impl Read for Generated {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let take = buf.len().min(self.remaining);
        for byte in &mut buf[..take] {
            self.state = self
                .state
                .wrapping_mul(1_664_525)
                .wrapping_add(1_013_904_223);
            *byte = (self.state >> 24) as u8;
        }
        self.remaining -= take;
        Ok(take)
    }
}

fn scan(chunks: impl Iterator<Item = Chunk>) -> usize {
    chunks.map(|chunk| black_box(chunk).len).sum()
}

fn main() {
    const BYTES: usize = 8 * 1024 * 1024;
    const REPS: usize = 16;
    const PAIRS: usize = 5;
    let mut data = vec![0; BYTES];
    Generated::new(BYTES).read_exact(&mut data).unwrap();
    let expected: Vec<_> = split(&data).map(identify).collect();
    assert_eq!(expected.len(), 99);
    assert_eq!(
        expected.iter().map(|c| (c.len as u64).pow(2)).sum::<u64>(),
        1_111_276_905_320
    );

    for frame in [4096, 65536] {
        let streaming =
            || StreamingCdc::new(BufReader::with_capacity(frame, black_box(data.as_slice())));
        assert_eq!(scan(split(black_box(data.as_slice())).map(identify)), BYTES);
        assert_eq!(
            streaming().collect::<io::Result<Vec<_>>>().unwrap(),
            expected
        );
        let measure = |stream: bool| {
            let start = Instant::now();
            let mut bytes = 0;
            for _ in 0..REPS {
                bytes += if stream {
                    scan(streaming().map(Result::unwrap))
                } else {
                    scan(split(black_box(data.as_slice())).map(identify))
                };
            }
            assert_eq!(bytes, BYTES * REPS);
            start.elapsed().as_nanos()
        };
        let mut slice = [0; PAIRS];
        let mut stream = [0; PAIRS];
        for pair in 0..PAIRS {
            (slice[pair], stream[pair]) = if pair % 2 == 0 {
                (measure(false), measure(true))
            } else {
                let streaming_ns = measure(true);
                (measure(false), streaming_ns)
            };
        }
        println!(
            "{{\"workload\":\"streaming-cdc-v1\",\"seed\":{SEED},\"bytes\":{BYTES},\"chunks\":{},\"frame_bytes\":{frame},\"warmup\":1,\"reps\":{REPS},\"split_ns\":{slice:?},\"stream_ns\":{stream:?}}}",
            expected.len()
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    struct Frames<R> {
        source: R,
        sizes: &'static [usize],
        next: usize,
    }

    impl<R: Read> Read for Frames<R> {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            let take = buf.len().min(self.sizes[self.next]);
            self.next = (self.next + 1) % self.sizes.len();
            self.source.read(&mut buf[..take])
        }
    }

    fn framed(source: impl Read, sizes: &'static [usize]) -> impl BufRead {
        BufReader::with_capacity(
            MAX,
            Frames {
                source,
                sizes,
                next: 0,
            },
        )
    }

    fn check(data: &[u8], lengths: &[usize]) {
        let expected: Vec<_> = split(data).map(identify).collect();
        assert_eq!(expected.iter().map(|c| c.len).collect::<Vec<_>>(), lengths);
        for frames in [&[1][..], &[MIN - 1, 1, 2, 3, MAX, 37], &[65536], &[MAX]] {
            let actual = StreamingCdc::new(framed(data, frames))
                .collect::<io::Result<Vec<_>>>()
                .unwrap();
            assert_eq!(
                actual,
                expected,
                "frames {frames:?}, input length {}",
                data.len()
            );
        }
    }

    #[test]
    fn minimum_maximum_and_repeated_vectors() {
        check(&[], &[]);
        let repeated = vec![7; MAX * 2 + 1];
        for len in [1, MIN - 1, MIN, MIN + 1, MAX - 1, MAX] {
            check(&repeated[..len], &[len]);
        }
        check(&repeated[..MAX + 1], &[MAX, 1]);
        check(&repeated[..MAX * 2], &[MAX, MAX]);
        check(&repeated, &[MAX, MAX, 1]);
        let mut early_cut = vec![0; MIN + 6];
        early_cut[MIN..MIN + 2].copy_from_slice(&[104, 108]);
        check(&early_cut, &[MIN + 2, 4]);
    }

    #[test]
    fn seeded_vectors_and_prefix_edit() {
        let mut data = vec![b'!'; 524_289];
        Generated::new(data.len() - 1)
            .read_exact(&mut data[1..])
            .unwrap();
        check(
            &data[1..],
            &[141_528, 54_025, 50_968, 57_993, 128_664, 36_626, 54_484],
        );
        check(
            &data,
            &[141_529, 54_025, 50_968, 57_993, 128_664, 36_626, 54_484],
        );
    }

    #[test]
    fn generated_large_input_uses_bounded_lookahead() {
        const BYTES: usize = 17 * 1024 * 1024 + 13;
        let mut actual =
            StreamingCdc::new(framed(Generated::new(BYTES), &[1, 8191, 4096, 3, 32771]));
        let mut source = Generated::new(BYTES);
        let mut window = vec![0; MAX];
        let mut buffered = 0;
        let mut offset = 0;
        while offset < BYTES {
            // MAX bytes suffice to obtain exactly the next production chunk.
            let available = MAX.min(BYTES - offset);
            source.read_exact(&mut window[buffered..available]).unwrap();
            let expected = split(&window[..available]).next().unwrap();
            assert_eq!(
                actual.next().unwrap().unwrap(),
                identify(expected),
                "offset {offset}"
            );
            let used = expected.len();
            window.copy_within(used..available, 0);
            buffered = available - used;
            offset += used;
        }
        assert!(actual.next().is_none());
    }

    // Copy only the bytes consumed by CDC, so reconstruction cannot recover
    // content by slicing the oracle input at the reported chunk offsets.
    struct StagedFrames<'a> {
        source: BufReader<Cursor<&'a [u8]>>,
        chunk: Vec<u8>,
        peak_live: usize,
        eof: bool,
    }

    impl Read for StagedFrames<'_> {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            let len = self.fill_buf()?.read(buf)?;
            self.consume(len);
            Ok(len)
        }
    }

    impl BufRead for StagedFrames<'_> {
        fn fill_buf(&mut self) -> io::Result<&[u8]> {
            let frame = self.source.fill_buf()?;
            self.peak_live = self.peak_live.max(self.chunk.len() + frame.len());
            self.eof |= frame.is_empty();
            Ok(frame)
        }

        fn consume(&mut self, len: usize) {
            assert!(self.chunk.len() + len <= MAX);
            self.chunk.extend_from_slice(&self.source.buffer()[..len]);
            self.source.consume(len);
        }
    }

    #[test]
    fn corpus_reconstructs_with_bounded_payload() {
        for frame in [4096, 65536, MAX] {
            let (mut objects, mut bytes, mut chunks) = (0, 0, 0);
            let (mut first_min, mut first_max, mut first_total, mut first_ahead) =
                (usize::MAX, 0, 0, 0);
            let (mut peak_staged, mut peak_live) = (0, 0);
            corpus::visit(|workload, family, revision, data| {
                let mut actual = StreamingCdc::new(StagedFrames {
                    source: BufReader::with_capacity(frame, Cursor::new(data)),
                    chunk: Vec::with_capacity(MAX),
                    peak_live: 0,
                    eof: false,
                });
                let context = (workload, family, revision, frame);
                let mut reconstructed = Sha256::new();
                for (index, expected) in split(data).enumerate() {
                    let chunk = actual.next().expect("missing chunk").unwrap();
                    let staged = &actual.source.chunk;
                    assert_eq!(staged, expected, "{context:?} chunk {index}");
                    assert_eq!(chunk, identify(staged), "{context:?} chunk {index}");
                    reconstructed.update(staged);
                    peak_staged = peak_staged.max(staged.len());
                    if index == 0 {
                        let pulled = actual.source.source.get_ref().position() as usize;
                        let expected_pull =
                            (expected.len().div_ceil(frame) * frame).min(data.len());
                        assert_eq!(pulled, expected_pull, "{context:?}");
                        if data.len() <= MIN {
                            assert!(actual.source.eof, "{context:?} first chunk needs EOF");
                        }
                        first_min = first_min.min(pulled);
                        first_max = first_max.max(pulled);
                        first_total += pulled;
                        first_ahead = first_ahead.max(pulled - chunk.len);
                    }
                    actual.source.chunk.clear();
                    chunks += 1;
                }
                assert!(
                    actual.next().is_none(),
                    "{context:?} unexpected extra chunk"
                );
                assert_eq!(
                    reconstructed.finalize(),
                    Sha256::digest(data),
                    "{context:?}"
                );
                assert!(actual.source.peak_live <= MAX + frame, "{context:?}");
                peak_live = peak_live.max(actual.source.peak_live);
                objects += 1;
                bytes += data.len();
            });
            assert_eq!((objects, bytes, chunks), (512, 360_769_592, 4868));
            assert_eq!(peak_staged, MAX);
            let first_mean = first_total / objects;
            println!(
                "{{\"workload\":\"cdc-corpus-boundary-v1\",\"objects\":{objects},\"bytes\":{bytes},\"chunks\":{chunks},\"frame_bytes\":{frame},\"first_input_bytes_min\":{first_min},\"first_input_bytes_max\":{first_max},\"first_input_bytes_mean\":{first_mean},\"first_read_ahead_bytes_max\":{first_ahead},\"peak_staged_payload_bytes\":{peak_staged},\"peak_live_payload_bytes\":{peak_live}}}"
            );
        }
    }

    #[test]
    fn source_failure_cannot_finalize_an_incomplete_tail() {
        let prefix = vec![7; MAX + 13];
        let mut cdc = StreamingCdc::new(BufReader::new(prefix.as_slice().chain(Failing)));
        assert_eq!(cdc.next().unwrap().unwrap(), identify(&prefix[..MAX]));
        assert_eq!(
            cdc.next().unwrap().unwrap_err().kind(),
            io::ErrorKind::UnexpectedEof
        );
        assert!(cdc.next().is_none());
    }

    struct Failing;

    impl Read for Failing {
        fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
            Err(io::ErrorKind::UnexpectedEof.into())
        }
    }
}
