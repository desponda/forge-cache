use super::*;
use crate::store::cas_dir::Dir;

fn artifact(name: &str) -> Vec<u8> {
    for nonce in 0..128 {
        let mut bytes = format!("forge rolling pressure v1 {name} {nonce}").into_bytes();
        bytes.resize(4096, b' ');
        if digest(&bytes)[0] % 4 == 0 {
            return bytes;
        }
    }
    panic!("no fixture digest for slot 0");
}

#[test]
fn singleton_pressure_offers_distinct_victims_under_second_chance() {
    let old = artifact("a");
    let incoming = artifact("c");
    let small = vec![0x91; 245]; // Same extent length, unknown historical contents.
    assert_ne!(digest(&old), digest(&incoming));
    for (small_first, expected) in [
        (false, Placement::Gap(digest(&old))),
        (true, Placement::Tail(digest(&old))),
    ] {
        for warm in 0..4 {
            let dir = Dir::new();
            let mut store = Store::open_disposable(&dir.0, 8191, 16, 16, false).unwrap();
            store.ensure_member_id().unwrap();
            let mut owner = store
                .into_retaining(|_| unreachable!(), RetentionPolicy::SecondChance)
                .unwrap();
            let order = if small_first {
                [&small, &old]
            } else {
                [&old, &small]
            };
            for bytes in order {
                assert_eq!(
                    owner.put(digest(bytes), bytes).unwrap().placement,
                    Placement::Stored
                );
            }
            for (bit, bytes) in [&old, &small].into_iter().enumerate() {
                if warm & (1 << bit) != 0 {
                    assert_eq!(
                        owner
                            .get(digest(bytes), bytes.len() as u64)
                            .unwrap()
                            .as_ref(),
                        Some(bytes)
                    );
                }
            }
            let result = owner.put(digest(&incoming), &incoming).unwrap();
            assert_eq!(result.placement, expected);
            if small_first && warm == 1 {
                // The 245-byte candidate fails. Rotating the warm artifact
                // must not let the small candidate use a second attempt.
                assert_eq!((result.attempts, result.rotations), (2, 1));
            }
            assert_eq!(
                owner.get(digest(&incoming), 4096).unwrap(),
                Some(incoming.clone())
            );
            assert_eq!(owner.get(digest(&old), 4096).unwrap(), None);
            assert_eq!(owner.get(digest(&small), 245).unwrap(), Some(small.clone()));
        }
    }
}

#[test]
fn singleton_pressure_refuses_when_live_neighbors_prevent_aligned_reuse() {
    let old = artifact("a");
    let incoming = artifact("c");
    let left = vec![0x92];
    let right = vec![0x93; 244];
    let dir = Dir::new();
    let store = Store::open_disposable(&dir.0, 8191, 16, 16, false).unwrap();
    let mut owner = store
        .into_retaining(|_| unreachable!(), RetentionPolicy::SecondChance)
        .unwrap();
    for bytes in [&left, &old, &right] {
        assert_eq!(
            owner.put(digest(bytes), bytes).unwrap().placement,
            Placement::Stored
        );
    }
    assert_eq!(
        owner.put(digest(&incoming), &incoming).unwrap().placement,
        Placement::Full
    );
    assert_eq!(owner.get(digest(&incoming), 4096).unwrap(), None);
    for bytes in [&left, &old, &right] {
        assert_eq!(
            owner
                .get(digest(bytes), bytes.len() as u64)
                .unwrap()
                .as_ref(),
            Some(bytes)
        );
    }
}
