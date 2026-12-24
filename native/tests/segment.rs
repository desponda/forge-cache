#![cfg(target_os = "linux")]

use forge_storage::segment::{Location, Segment};
use sha2::{Digest, Sha256};
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

const MAX: usize = 256 * 1024;

struct Fixture(PathBuf);

impl Fixture {
    fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        loop {
            let dir = std::env::temp_dir().join(format!(
                "forge-segment-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            match fs::create_dir(&dir) {
                Ok(()) => return Self(dir.join("payload")),
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(e) => panic!("segment fixture: {e}"),
            }
        }
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(self.0.parent().unwrap());
    }
}

fn verify_location(loc: &Location, offset: u64, bytes: &[u8]) {
    let digest: [u8; 32] = Sha256::digest(bytes).into();
    assert_eq!(loc.offset, offset);
    assert_eq!(loc.len as usize, bytes.len());
    assert_eq!(loc.digest, digest);
}

#[test]
fn reopen_counts_unpublished_tail_and_never_overwrites_it() {
    let file = Fixture::new();
    assert!(Segment::open(&file.0, 9).is_err());
    assert!(!file.0.exists());
    let mut segment = Segment::create(&file.0, 9).unwrap();
    assert!(segment.is_empty());
    let first = segment.append(b"abc").unwrap();
    verify_location(&first, 0, b"abc");
    assert!(!segment.is_empty());
    // The manifest publisher dies without retaining the second location.
    segment.append(b"tail").unwrap();
    drop(segment);
    assert!(Segment::create(&file.0, 9).is_err());
    assert!(Segment::open(&file.0, 6).is_err());
    assert_eq!(fs::read(&file.0).unwrap(), b"abctail");
    let mut reopened = Segment::open(&file.0, 9).unwrap();
    assert_eq!(reopened.len(), 7);
    assert!(reopened.append(b"xyz").is_err());
    assert_eq!(reopened.len(), 7);
    assert_eq!(reopened.read(&first).unwrap(), b"abc");
    let last = reopened.append(b"xy").unwrap();
    verify_location(&last, 7, b"xy");
    assert!(reopened.append(b"z").is_err());
    assert_eq!(reopened.len(), 9);
    assert_eq!(reopened.read(&last).unwrap(), b"xy");
    assert_eq!(fs::read(&file.0).unwrap(), b"abctailxy");
}

#[test]
fn chunk_bounds_are_independent_of_segment_capacity() {
    let file = Fixture::new();
    let mut segment = Segment::create(&file.0, (MAX + 1) as u64).unwrap();
    let data = vec![7; MAX + 1];
    assert!(segment.append(&[]).is_err());
    assert!(segment.append(&data).is_err());
    assert!(segment.is_empty());
    assert_eq!(fs::metadata(&file.0).unwrap().len(), 0);
    let one = segment.append(&data[..1]).unwrap();
    let rest = segment.append(&data[1..]).unwrap();
    verify_location(&one, 0, &data[..1]);
    verify_location(&rest, 1, &data[1..]);
    assert_eq!(segment.read(&rest).unwrap(), data[1..]);
    // Both invalid lengths have matching hashes and fit in the file.
    for bytes in [&data[..0], &data[..]] {
        let loc = Location {
            offset: 0,
            len: bytes.len() as u32,
            digest: Sha256::digest(bytes).into(),
        };
        assert!(segment.read(&loc).is_err());
    }
}

#[test]
fn invalid_locations_corruption_and_truncation_fail_closed() {
    let file = Fixture::new();
    let mut segment = Segment::create(&file.0, 16).unwrap();
    let first = segment.append(b"abc").unwrap();
    let second = segment.append(b"xyz").unwrap();
    for offset in [3, 4, 6, u64::MAX - 1] {
        let mut invalid = first.clone();
        invalid.offset = offset;
        assert!(segment.read(&invalid).is_err());
    }
    let mut forged = second.clone();
    forged.digest[0] ^= 1;
    assert!(segment.read(&forged).is_err());
    let mut fault = OpenOptions::new().write(true).open(&file.0).unwrap();
    fault.write_all(b"`").unwrap(); // 'a' with the low bit flipped
    assert!(segment.read(&first).is_err());
    assert_eq!(segment.read(&second).unwrap(), b"xyz");
    fault.set_len(5).unwrap();
    assert!(segment.read(&second).is_err());
    drop(fault);
    drop(segment);
    let reopened = Segment::open(&file.0, 16).unwrap();
    assert!(reopened.read(&first).is_err());
    assert!(reopened.read(&second).is_err());
    assert_eq!(fs::read(&file.0).unwrap(), b"`bcxy");
}

// Per-thread counters isolate the synchronous reader from parallel tests.
// These count write syscalls, not physical device writes.
fn write_calls() -> Option<u64> {
    fs::read_to_string("/proc/thread-self/io")
        .ok()?
        .lines()
        .find_map(|line| line.strip_prefix("syscw:")?.trim().parse().ok())
}

#[test]
fn repeated_reads_preserve_payload_and_modification_time() {
    let file = Fixture::new();
    let mut segment = Segment::create(&file.0, 64).unwrap();
    let loc = segment.append(b"hot library").unwrap();
    let modified = fs::metadata(&file.0).unwrap().modified().unwrap();
    let before = write_calls();
    for _ in 0..64 {
        assert_eq!(segment.read(&loc).unwrap(), b"hot library");
    }
    assert_eq!(write_calls(), before);
    assert_eq!(segment.len(), 11);
    assert_eq!(fs::metadata(&file.0).unwrap().modified().unwrap(), modified);
    assert_eq!(fs::read(&file.0).unwrap(), b"hot library");
}

#[test]
fn competing_writer_cannot_reuse_an_offset() {
    let file = Fixture::new();
    let owner = Segment::create(&file.0, 32).unwrap();
    assert!(Segment::open(&file.0, 32).is_err());
    drop(owner);
    assert!(Segment::open(&file.0, 32).is_ok());
}

#[test]
fn partial_write_requires_recovery() {
    // Set a 1 KiB file limit in a child only. Ignore SIGXFSZ so pwrite returns EFBIG.
    if std::env::var_os("FORGE_LIMIT_CHILD").is_none() {
        for mode in ["single", "batch"] {
            let status = std::process::Command::new("bash")
            .args([
                "-c",
                r#"trap '' XFSZ; ulimit -f 1 && exec "$1" --exact partial_write_requires_recovery"#,
                "test",
            ])
            .arg(std::env::current_exe().unwrap())
            .env("FORGE_LIMIT_CHILD", mode)
            .status()
            .unwrap();
            assert!(status.success());
        }
        return;
    }
    let file = Fixture::new();
    let mut segment = Segment::create(&file.0, 4096).unwrap();
    let first = segment.append(b"good").unwrap();
    let snapshot = segment.reader().unwrap();
    if std::env::var("FORGE_LIMIT_CHILD").unwrap() == "single" {
        assert!(segment.append(&[7; 2048]).is_err());
    } else {
        assert!(segment.append_batch(&[&[6; 512], &[7; 2048]]).is_err());
    }
    assert!(segment.reader().is_err());
    assert_eq!(snapshot.read(&first).unwrap(), b"good");
    drop(snapshot);
    assert_eq!(fs::metadata(&file.0).unwrap().len(), 1024);
    assert_eq!(
        segment.append(b"x").unwrap_err().kind(),
        std::io::ErrorKind::Other
    );
    assert_eq!(segment.read(&first).unwrap(), b"good");
    drop(segment);
    let recovered = Segment::open(&file.0, 4096).unwrap();
    assert_eq!(recovered.len(), 1024);
    assert_eq!(recovered.read(&first).unwrap(), b"good");
}

#[test]
fn batch_rejections_preserve_the_tail_and_allow_retry() {
    let file = Fixture::new();
    let mut writer = Segment::create(&file.0, 8).unwrap();
    let first = writer.append(b"abc").unwrap();
    let oversized = vec![7; MAX + 1];
    for bad in [
        &[][..],
        &[b"ok".as_slice(), b""][..],
        &[b"x".as_slice(), oversized.as_slice()][..],
        &[b"123".as_slice(), b"456"][..],
    ] {
        assert!(writer.append_batch(bad).is_err());
        assert_eq!(writer.len(), 3);
        assert_eq!(fs::read(&file.0).unwrap(), b"abc");
    }
    let locations = writer.append_batch(&[b"ab", b"cde"]).unwrap();
    assert_eq!(locations.len(), 2);
    verify_location(&locations[0], 3, b"ab");
    verify_location(&locations[1], 5, b"cde");
    drop(writer);
    let recovered = Segment::open(&file.0, 8).unwrap();
    assert_eq!(recovered.read(&first).unwrap(), b"abc");
    assert_eq!(recovered.read(&locations[0]).unwrap(), b"ab");
    assert_eq!(recovered.read(&locations[1]).unwrap(), b"cde");
}

#[test]
fn batch_count_and_bytes_are_independent_limits() {
    let file = Fixture::new();
    let mut writer = Segment::create(&file.0, 8 * 1024 * 1024).unwrap();
    let one = b"x".as_slice();
    let block = vec![42; MAX];
    let mut chunks = vec![block.as_slice(); 16];
    chunks.push(one);
    assert!(writer.append_batch(&[one; 65]).is_err());
    assert!(writer.append_batch(&chunks).is_err());
    assert!(writer.append_batch(&[one, &vec![0; MAX + 1]]).is_err());
    assert!(writer.is_empty());
    assert_eq!(fs::metadata(&file.0).unwrap().len(), 0);
    let small = writer.append_batch(&[one; 64]).unwrap();
    assert_eq!(small.len(), 64);
    for (i, loc) in small.iter().enumerate() {
        verify_location(loc, i as u64, one);
    }
    let large = writer.append_batch(&chunks[..16]).unwrap();
    assert_eq!(large.len(), 16);
    for (i, loc) in large.iter().enumerate() {
        verify_location(loc, (64 + i * MAX) as u64, &block);
        assert_eq!(writer.read(loc).unwrap(), block);
    }
    assert_eq!(writer.len(), 64 + 4 * 1024 * 1024);
}

#[test]
fn snapshot_readers_verify_frozen_ranges_and_hold_the_lock() {
    let file = Fixture::new();
    let mut writer = Segment::create(&file.0, 32).unwrap();
    let first = writer.append(b"old").unwrap();
    let snapshot = writer.reader().unwrap();
    let barrier = std::sync::Barrier::new(3);
    let next = std::thread::scope(|scope| {
        for _ in 0..2 {
            scope.spawn(|| {
                barrier.wait();
                for _ in 0..64 {
                    assert_eq!(snapshot.read(&first).unwrap(), b"old");
                }
            });
        }
        barrier.wait();
        writer.append_batch(&[b"new", b"tail"]).unwrap()
    });
    let fresh = writer.reader().unwrap();
    drop(writer);
    assert!(Segment::open(&file.0, 32).is_err());
    assert!(snapshot.read(&next[0]).is_err());
    let crossing = Location {
        offset: 2,
        len: 2,
        digest: Sha256::digest(b"dn").into(),
    };
    assert!(snapshot.read(&crossing).is_err());
    assert_eq!(fresh.read(&next[0]).unwrap(), b"new");
    assert_eq!(fresh.read(&next[1]).unwrap(), b"tail");
    drop(fresh);
    assert!(Segment::open(&file.0, 32).is_err());
    assert_eq!(snapshot.read(&first).unwrap(), b"old");
    let mut forged = first.clone();
    forged.digest[0] ^= 1;
    assert!(snapshot.read(&forged).is_err());
    drop(snapshot);
    let reopened = Segment::open(&file.0, 32).unwrap();
    assert_eq!(reopened.len(), 10);
}
