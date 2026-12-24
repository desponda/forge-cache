//! Versioned synthetic build outputs for placement experiments.

const FAMILIES: u32 = 16;
const REVISIONS: u32 = 8;
const MAX_BYTES: usize = 1024 * 1024;
const ARCHIVE_MEMBERS: usize = 12;
const LINKED_BYTES: usize = 896 * 1024;
const TEXT: usize = 4 * 1024;
const RODATA: usize = 640 * 1024;
const SYMBOLS: usize = LINKED_BYTES - 16 * 1024;
const SYMBOL_BYTES: usize = 32;
const BODY_BYTES: usize = 96;

/// Emit full objects in workload, family, then revision order. The slice
/// borrows one reusable buffer, so callers can account for each object in place.
pub fn visit(mut emit: impl FnMut(&str, u32, u32, &[u8])) {
    type BuildRevision = fn(&mut Vec<u8>, u32, u32);
    let workloads: [(&str, BuildRevision); 4] = [
        ("archive-reorder", archive),
        ("linked-symbol-edit", linked),
        ("tiny-unrelated", tiny),
        ("regenerated", regenerated),
    ];
    let mut data = Vec::with_capacity(MAX_BYTES);
    for (label, build) in workloads {
        for family in 0..FAMILIES {
            for revision in 0..REVISIONS {
                build(&mut data, family, revision);
                emit(label, family, revision, &data);
            }
        }
    }
}

fn seed(workload: u8, family: u32, stream: u32) -> u64 {
    (u64::from(workload) << 56) | (u64::from(family) << 32) | u64::from(stream)
}

fn fill(bytes: &mut [u8], mut state: u64) {
    // SplitMix64 with explicit little-endian serialization for all hosts.
    for block in bytes.chunks_mut(8) {
        state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut value = state;
        value = (value ^ (value >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        value = (value ^ (value >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        block.copy_from_slice(&(value ^ (value >> 31)).to_le_bytes()[..block.len()]);
    }
}

fn archive(data: &mut Vec<u8>, family: u32, revision: u32) {
    use std::io::Write;

    let mut order = std::array::from_fn::<_, ARCHIVE_MEMBERS, _>(|member| member);
    order.rotate_left((family + revision * 5) as usize % ARCHIVE_MEMBERS);
    if !revision.is_multiple_of(2) {
        order[4..8].reverse();
    }

    data.clear();
    data.extend_from_slice(b"!<arch>\n");
    for member in order {
        let size = 60 * 1024 + (family as usize * 997 + member * 3371) % (19 * 1024);
        let name = format!("member-{member:02}.o/");
        // Portable ar header with fixed ownership, mode and timestamp.
        writeln!(
            data,
            "{name:<16}{:<12}{:<6}{:<6}{:<8}{size:<10}`",
            0, 0, 0, "100644"
        )
        .expect("writing to a Vec cannot fail");
        let start = data.len();
        data.resize(start + size, 0);
        fill(&mut data[start..], seed(1, family, member as u32));
        if !size.is_multiple_of(2) {
            data.push(b'\n');
        }
    }
}

fn linked(data: &mut Vec<u8>, family: u32, revision: u32) {
    let body = TEXT + 37 * 1024 + family as usize * 17 * 1024 + 13;
    let symbol = SYMBOLS + family as usize * SYMBOL_BYTES;
    if revision == 0 {
        data.clear();
        data.resize(LINKED_BYTES, 0);
        fill(&mut data[TEXT..SYMBOLS], seed(2, family, 0));
        data[..8].copy_from_slice(b"FCLINK01");
        for (field, value) in [TEXT, RODATA, symbol].into_iter().enumerate() {
            let start = 8 + field * 4;
            data[start..start + 4].copy_from_slice(&(value as u32).to_le_bytes());
        }
        data[symbol..symbol + 8].copy_from_slice(b"hot_path");
        data[symbol + 8..symbol + 12].copy_from_slice(&(body as u32).to_le_bytes());
        data[symbol + 12..symbol + 16].copy_from_slice(&(BODY_BYTES as u32).to_le_bytes());
    }
    fill(
        &mut data[body..body + BODY_BYTES],
        seed(2, family, revision + 1),
    );
    data[symbol + 16..symbol + 20].copy_from_slice(&revision.to_le_bytes());
}

fn tiny(data: &mut Vec<u8>, family: u32, revision: u32) {
    data.resize(64 + ((family * 173 + revision * 43) % 705) as usize, 0);
    fill(data, seed(3, family, revision));
}

fn regenerated(data: &mut Vec<u8>, family: u32, revision: u32) {
    data.resize(MAX_BYTES, 0);
    fill(data, seed(4, family, revision));
}

#[cfg(test)]
mod tests {
    use super::*;
    use sha2::{Digest, Sha256};
    use std::collections::{BTreeMap, HashSet};

    #[test]
    fn ordered_workloads_have_pinned_fingerprints() {
        let expected = [
            (
                "archive-reorder",
                109_058_816,
                "a3a531bd935196891f9034b3d71503b49317959550c1e03b80abb6ae75d39b6a",
            ),
            (
                "linked-symbol-edit",
                117_440_512,
                "fc6e6dbf9b8761a51e52b9783ee80950a641acce0f5fab3cd4844263b8a9f0d8",
            ),
            (
                "tiny-unrelated",
                52_536,
                "92357f9e703becae6c3f86daf9d87080a68630688e9b43bcb5b8b93d2c26712e",
            ),
            (
                "regenerated",
                134_217_728,
                "008a84532b32a9c23d6d5165edf9c05c52f263e3d4d9caf4bf7eecd768082507",
            ),
        ];
        let mut hashes = expected.map(|_| Sha256::new());
        let mut totals = [0; 4];
        let mut seen = HashSet::new();
        let mut count = 0;
        visit(|label, family, revision, data| {
            let workload = count / 128;
            assert_eq!(label, expected[workload].0);
            assert_eq!(family, (count % 128 / 8) as u32);
            assert_eq!(revision, (count % 8) as u32);
            assert!((1..=1_048_576).contains(&data.len()));
            assert!(seen.insert(Sha256::digest(data)));
            hashes[workload].update(label.as_bytes());
            hashes[workload].update([0]);
            hashes[workload].update(family.to_le_bytes());
            hashes[workload].update(revision.to_le_bytes());
            hashes[workload].update((data.len() as u32).to_le_bytes());
            hashes[workload].update(data);
            totals[workload] += data.len();
            count += 1;
        });
        assert_eq!(count, 512);
        for ((label, bytes, fingerprint), (total, hash)) in
            expected.into_iter().zip(totals.into_iter().zip(hashes))
        {
            assert_eq!(total, bytes, "{label}");
            assert_eq!(format!("{:x}", hash.finalize()), fingerprint, "{label}");
        }
    }

    fn read_archive(mut file: &[u8]) -> (Vec<&str>, BTreeMap<&str, [u8; 32]>) {
        assert_eq!(&file[..8], b"!<arch>\n");
        file = &file[8..];
        let mut names = Vec::new();
        let mut members = BTreeMap::new();
        while !file.is_empty() {
            let header = &file[..60];
            assert_eq!(&header[58..], b"`\n");
            let name = std::str::from_utf8(&header[..16]).unwrap().trim_end();
            let size: usize = std::str::from_utf8(&header[48..58])
                .unwrap()
                .trim()
                .parse()
                .unwrap();
            let body = &file[60..60 + size];
            let padding = size & 1;
            if padding == 1 {
                assert_eq!(file[60 + size], b'\n');
            }
            names.push(name);
            assert!(members.insert(name, Sha256::digest(body).into()).is_none());
            file = &file[60 + size + padding..];
        }
        (names, members)
    }

    #[test]
    fn archive_revisions_change_order_and_preserve_members() {
        for family in [0, 15] {
            let (mut first, mut next) = (Vec::new(), Vec::new());
            archive(&mut first, family, 0);
            let (_, expected) = read_archive(&first);
            assert_eq!(expected.len(), 12);
            let mut first_members = HashSet::new();
            for revision in 0..8 {
                archive(&mut next, family, revision);
                let (order, members) = read_archive(&next);
                assert_eq!(members, expected);
                assert_eq!(
                    order[0],
                    format!("member-{:02}.o/", (family + revision * 5) % 12)
                );
                assert!(first_members.insert(order[0].to_owned()));
            }
        }
    }

    fn word(bytes: &[u8], offset: usize) -> usize {
        u32::from_le_bytes(bytes[offset..offset + 4].try_into().unwrap()) as usize
    }

    #[test]
    fn linked_revision_edits_only_the_declared_body_and_symbol_revision() {
        for family in [0, 15] {
            let mut data = Vec::new();
            linked(&mut data, family, 0);
            assert_eq!(&data[..8], b"FCLINK01");
            let (text, rodata, symbol) = (word(&data, 8), word(&data, 12), word(&data, 16));
            assert_eq!(text, 4096);
            assert_eq!(rodata, 640 * 1024);
            assert!(rodata < symbol && symbol + 32 <= data.len());
            assert_eq!(&data[symbol..symbol + 8], b"hot_path");
            let start = word(&data, symbol + 8);
            let end = start + word(&data, symbol + 12);
            assert!(text <= start && start < end && end < rodata);
            let baseline = data.clone();
            let mut bodies = HashSet::from([Sha256::digest(&data[start..end])]);
            for revision in 1..8 {
                linked(&mut data, family, revision);
                assert_eq!(data.len(), 896 * 1024);
                assert_eq!(word(&data, symbol + 16), revision as usize);
                assert!(bodies.insert(Sha256::digest(&data[start..end])));
                assert_eq!(data[..start], baseline[..start]);
                assert_eq!(data[end..symbol + 16], baseline[end..symbol + 16]);
                assert_eq!(data[symbol + 20..], baseline[symbol + 20..]);
            }
        }
    }

    #[test]
    fn independent_objects_have_the_expected_size_and_byte_distribution() {
        let mut data = Vec::new();
        for (family, revision) in [(0, 0), (0, 7), (15, 0), (15, 7)] {
            tiny(&mut data, family, revision);
            assert!((64..=768).contains(&data.len()));
            regenerated(&mut data, family, revision);
            assert_eq!(data.len(), 1_048_576);
            let mut counts = [0; 256];
            for byte in &data {
                counts[usize::from(*byte)] += 1;
            }
            assert!(
                counts
                    .into_iter()
                    .all(|count| (3500..=4700).contains(&count))
            );
        }
    }
}
