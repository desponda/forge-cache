//! Model unique payload, before replication and without metadata or reclamation.
use forge_storage::split;
use sha2::{Digest, Sha256};
use std::collections::HashSet;

fn bytes(mut state: u32) -> Vec<u8> {
    (0..8 * 1024 * 1024)
        .map(|_| {
            state = state.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
            (state >> 24) as u8
        })
        .collect()
}

fn main() {
    let base = bytes(42);
    assert_eq!(split(&base).count(), 99);
    for mode in ["prefix", "unrelated"] {
        let mut seen = [1, 2, 4, 8].map(|groups| (groups, HashSet::new(), 0usize));
        let mut whole = 0;
        let mut blobs = HashSet::new();
        for version in 0..32u8 {
            let data = match (mode, version) {
                (_, 0) => base.clone(),
                ("prefix", n) => [&[n][..], base.as_slice()].concat(),
                _ => (0..262144u32)
                    .flat_map(|i| {
                        Sha256::new()
                            .chain_update([version])
                            .chain_update(i.to_le_bytes())
                            .finalize()
                    })
                    .collect(),
            };
            let hash: [u8; 32] = Sha256::digest(&data).into();
            assert!(blobs.insert(hash));
            whole += data.len();
            let mut accounted = 0;
            for chunk in split(&data) {
                accounted += chunk.len();
                let key: [u8; 32] = Sha256::digest(chunk).into();
                for (groups, index, stored) in &mut seen {
                    let group = hash[0] % *groups;
                    if index.insert((group, key)) {
                        *stored += chunk.len();
                    }
                }
            }
            assert_eq!(accounted, data.len());
            if [1, 31].contains(&version) {
                let stored = seen.each_ref().map(|(_, _, n)| *n);
                assert!(stored.windows(2).all(|v| v[0] <= v[1]));
                assert!(stored[3] <= whole);
                println!(
                    "{mode} versions={} whole={whole} payload_1_2_4_8={stored:?}",
                    version + 1
                );
            }
        }
    }
}
