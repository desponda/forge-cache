#![cfg(target_os = "linux")]
//! Independent range oracle for an authenticated stream backed by a real segment.
//! Run with cargo test --locked --offline --no-default-features --test stream_verification.

mod support;

use forge_storage::segment::{Location, Segment};
use sha2::{Digest, Sha256};
use std::{
    fs::{File, OpenOptions},
    io::{ErrorKind, Write},
    ops::Range,
    os::unix::fs::FileExt,
};
use support::Fixture;

const MIB: usize = 1 << 20;
const CHUNK_LIMIT: usize = 256 << 10;
const OBJECT_LIMIT: usize = 16 << 20;

fn digest(bytes: &[u8]) -> [u8; 32] {
    Sha256::digest(bytes).into()
}

fn file_with_chunks(chunks: &[&[u8]]) -> (Fixture, Segment, Vec<Location>) {
    let path = Fixture::new();
    let mut file = File::create_new(&path.0).unwrap();
    let mut offset = 0;
    let locations = chunks
        .iter()
        .map(|bytes| {
            file.write_all(bytes).unwrap();
            let loc = Location {
                offset,
                len: bytes.len().try_into().unwrap(),
                digest: digest(bytes),
            };
            offset += u64::from(loc.len);
            loc
        })
        .collect();
    drop(file);
    let segment = Segment::open(&path.0, offset).unwrap();
    (path, segment, locations)
}

fn next(state: &mut u32) -> u32 {
    *state = state.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
    *state
}

fn check_range(
    segment: &Segment,
    locations: &[Location],
    reference: &[u8],
    hash: [u8; 32],
    range: Range<usize>,
) {
    let actual = segment
        .read_verified_range(locations, reference.len(), hash, range.clone())
        .unwrap_or_else(|error| panic!("range {range:?} failed: {error}"));
    assert_eq!(actual.len(), range.len(), "range {range:?}");
    assert!(
        actual == reference[range.clone()],
        "wrong bytes for range {range:?}"
    );
}

#[test]
fn exact_ranges_cover_contiguous_windows_and_fragmented_repeated_locations() {
    let mut state = 0x41ab_c972;
    let lengths = [
        CHUNK_LIMIT,
        CHUNK_LIMIT - 17,
        11,
        CHUNK_LIMIT,
        CHUNK_LIMIT,
        CHUNK_LIMIT - 9,
        CHUNK_LIMIT,
        CHUNK_LIMIT,
        73,
        CHUNK_LIMIT - 3,
        CHUNK_LIMIT,
        43,
    ];
    let physical = lengths.map(|length| {
        (0..length)
            .map(|_| (next(&mut state) >> 24) as u8)
            .collect::<Vec<_>>()
    });
    let (_file, segment, locations) = file_with_chunks(&physical.each_ref().map(Vec::as_slice));

    // The long adjacent run from 0 through 6 exceeds a 1 MiB window.
    // Repeated or backward references and jumps disrupt physical adjacency.
    let order = [9, 2, 0, 1, 2, 3, 4, 5, 6, 1, 0, 8, 7, 11, 2];
    let logical: Vec<_> = order
        .iter()
        .map(|&index| locations[index].clone())
        .collect();
    let reference: Vec<_> = order
        .iter()
        .flat_map(|&index| physical[index].iter().copied())
        .collect();
    let size = reference.len();
    let hash = digest(&reference);

    let adjacent_start = physical[9].len() + physical[2].len();
    let repeated_start = adjacent_start + lengths[..=6].iter().sum::<usize>();
    for range in [
        0..0,
        0..1,
        0..size,
        size - 1..size,
        size..size,
        MIB - 1..MIB + 1,
        2 * MIB - 3..2 * MIB + 5,
        adjacent_start - 1..adjacent_start + 1,
        adjacent_start + MIB - 1..adjacent_start + MIB + 1,
        repeated_start - 1..repeated_start + 1,
        repeated_start + physical[1].len() - 1..repeated_start + physical[1].len() + 1,
    ] {
        check_range(&segment, &logical, &reference, hash, range);
    }

    for case in 0..48 {
        let a = next(&mut state) as usize % (size + 1);
        let b = if case % 2 == 0 {
            (a + (next(&mut state) as usize % 257)).min(size)
        } else {
            next(&mut state) as usize % (size + 1)
        };
        check_range(&segment, &logical, &reference, hash, a.min(b)..a.max(b));
    }
}

#[test]
fn cold_reads_reject_corruption_before_or_after_the_slice_even_when_empty() {
    let chunks: [&[u8]; 3] = [b"before", b"requested", b"after"];
    let reference = chunks.concat();
    let size = reference.len();
    let hash = digest(&reference);
    let offset = chunks[0].len();
    let selected = offset..offset + 1;

    // Use a fresh handle for each damaged location. No successful streaming
    // verification has occurred when the first corrupted read runs.
    for damaged in [0, 1, 2] {
        let (path, segment, locations) = file_with_chunks(&chunks);
        let file = OpenOptions::new().write(true).open(&path.0).unwrap();
        // For the selected chunk, change a byte beyond the requested slice.
        let index = chunks[damaged].len() - 1;
        let damage = locations[damaged].offset + index as u64;
        let original = chunks[damaged][index];
        file.write_all_at(&[original ^ 1], damage).unwrap();
        file.sync_data().unwrap();
        for range in [selected.clone(), 0..0, offset..offset, size..size] {
            let error = segment
                .read_verified_range(&locations, size, hash, range.clone())
                .unwrap_err();
            assert_eq!(
                error.kind(),
                ErrorKind::InvalidData,
                "chunk {damaged}, range {range:?}: {error}"
            );
        }
        file.write_all_at(&[original], damage).unwrap();
        file.sync_data().unwrap();
        check_range(&segment, &locations, &reference, hash, selected.clone());
        check_range(&segment, &locations, &reference, hash, size..size);
    }
}

#[test]
fn rejects_short_physical_reads_even_if_manifest_bounds_were_valid() {
    let chunks: [&[u8]; 2] = [b"requested", b"unexpectedly short"];
    let reference = chunks.concat();
    let size = reference.len();
    let (path, segment, locations) = file_with_chunks(&chunks);
    let fault = OpenOptions::new().write(true).open(&path.0).unwrap();
    // The open Segment still has the original high-water mark.
    fault.set_len((size - 1) as u64).unwrap();
    assert_eq!(segment.len(), size as u64);
    for range in [0..1, size..size] {
        assert!(
            segment
                .read_verified_range(&locations, size, digest(&reference), range.clone())
                .is_err(),
            "truncated segment accepted for {range:?}"
        );
    }
}

#[test]
fn verifies_each_chunk_proof_and_the_ordered_whole_digest_separately() {
    let chunks: [&[u8]; 3] = [b"same selected prefix", b"first", b"later"];
    let reference = chunks.concat();
    let size = reference.len();
    let hash = digest(&reference);
    let (_file, segment, locations) = file_with_chunks(&chunks);

    // Reordering preserves each chunk proof and the selected prefix.
    let reordered = [
        locations[0].clone(),
        locations[2].clone(),
        locations[1].clone(),
    ];
    let reordered_bytes = [chunks[0], chunks[2], chunks[1]].concat();
    let mut wrong_chunk = locations.clone();
    wrong_chunk[2].digest[0] ^= 1;
    let mut wrong_whole = hash;
    wrong_whole[0] ^= 1;
    for range in [0..1, size..size, 0..size] {
        for (manifest, expected_hash) in [
            (reordered.as_slice(), hash),
            (wrong_chunk.as_slice(), hash),
            (locations.as_slice(), wrong_whole),
        ] {
            let error = segment
                .read_verified_range(manifest, size, expected_hash, range.clone())
                .unwrap_err();
            assert_eq!(error.kind(), ErrorKind::InvalidData, "{range:?}: {error}");
        }
        check_range(
            &segment,
            &reordered,
            &reordered_bytes,
            digest(&reordered_bytes),
            range,
        );
    }
}

#[test]
fn rejects_invalid_requested_bounds_manifest_lengths_and_physical_extents() {
    let bytes = vec![0xd3; CHUNK_LIMIT];
    let (_file, segment, locations) = file_with_chunks(&[&bytes, b"tail"]);
    let size = bytes.len();
    let hash = digest(&bytes);
    let one = &locations[..1];
    let with_empty_location = [
        Location {
            offset: 0,
            len: 0,
            digest: digest(b""),
        },
        locations[0].clone(),
    ];

    for (start, end) in [(2, 1), (0, size + 1), (size + 1, size + 1), (0, usize::MAX)] {
        let range = start..end;
        assert!(
            segment
                .read_verified_range(one, size, hash, range.clone())
                .is_err(),
            "invalid range {range:?}"
        );
    }
    for (case, manifest, declared_size, expected) in [
        ("zero size", &[][..], 0, digest(b"")),
        ("missing locations", &[][..], size, hash),
        ("size below sum", one, size - 1, hash),
        ("size above sum", one, size + 1, hash),
        ("empty location", with_empty_location.as_slice(), size, hash),
    ] {
        let error = segment
            .read_verified_range(manifest, declared_size, expected, 0..0)
            .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidData, "{case}: {error}");
    }

    for physical in [
        Location {
            offset: 0,
            len: (CHUNK_LIMIT + 1) as u32,
            digest: digest(&[bytes.as_slice(), b"t"].concat()),
        },
        Location {
            offset: segment.len(),
            len: 1,
            digest: digest(b"x"),
        },
        Location {
            offset: u64::MAX,
            len: 2,
            digest: digest(b"xy"),
        },
    ] {
        let error = segment
            .read_verified_range(
                std::slice::from_ref(&physical),
                physical.len as usize,
                physical.digest,
                0..0,
            )
            .unwrap_err();
        assert_eq!(
            error.kind(),
            ErrorKind::InvalidData,
            "{physical:?}: {error}"
        );
    }
}

#[test]
fn accepts_maximum_size_and_rejects_a_larger_consistent_manifest() {
    let mut state = 137;
    let bytes: Vec<_> = (0..CHUNK_LIMIT)
        .map(|_| (next(&mut state) >> 24) as u8)
        .collect();
    let (_file, segment, locations) = file_with_chunks(&[&bytes, b"x"]);
    let mut manifest = vec![locations[0].clone(); OBJECT_LIMIT / CHUNK_LIMIT];
    let mut hash = Sha256::new();
    for _ in &manifest {
        hash.update(&bytes);
    }
    let full = hash.clone().finalize().into();
    assert_eq!(
        segment
            .read_verified_range(
                &manifest,
                OBJECT_LIMIT,
                full,
                OBJECT_LIMIT - 3..OBJECT_LIMIT
            )
            .unwrap(),
        bytes[CHUNK_LIMIT - 3..]
    );

    manifest.push(locations[1].clone());
    hash.update(b"x");
    let error = segment
        .read_verified_range(&manifest, OBJECT_LIMIT + 1, hash.finalize().into(), 0..0)
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidData, "{error}");
}
