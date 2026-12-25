//! Resident integrity across a grouped commit and its bounded retry.

use super::*;
use std::{
    fs::{self, OpenOptions},
    io::{Seek, SeekFrom, Write},
};

const CHUNK: usize = 256 << 10;

fn item(bytes: &[u8]) -> (Key, &[u8]) {
    (digest(bytes), bytes)
}

fn assert_resident(store: &Store, bytes: &[u8], present: bool) {
    let data = store.get(digest(bytes), bytes.len() as u64).unwrap();
    assert!(
        data.as_deref() == present.then_some(bytes),
        "unexpected read for {} bytes",
        bytes.len()
    );
}

#[test]
fn pressure_retry_protects_verified_duplicates_and_new_shared_aliases() {
    let dir = Dir::new();
    let capacity = (3 * CHUNK) as u64;
    let store = Store::open(&dir.0, capacity, 3, 8).unwrap();
    let mut db = store
        .into_retaining(|_| unreachable!(), RetentionPolicy::Fifo)
        .unwrap();
    let [shared, kept, evicted, fresh] = [7, 8, 9, 10].map(|byte| vec![byte; CHUNK]);
    let resident = [shared.as_slice(), &kept].concat();
    let victim = [shared.as_slice(), &evicted].concat();
    let replacement = [shared.as_slice(), &fresh].concat();
    for object in [&resident, &victim, &replacement] {
        assert!(
            split(object).eq(object.chunks(CHUNK)),
            "expected two aligned chunks"
        );
    }

    // Without protecting the acknowledged resident, this FIFO order
    // offers its exclusive interior gap before the victim's tail.
    for bytes in [&resident, &victim] {
        assert_eq!(
            db.put(digest(bytes), bytes).unwrap().placement,
            Placement::Stored
        );
    }
    let before = db.monitor().snapshot();
    let mut bad = resident.clone();
    bad[0] ^= 1;
    let batch = [
        item(&replacement),
        item(&resident),
        (digest(&resident), bad.as_slice()),
        item(&shared),
        item(&resident),
        item(&shared),
        item(&replacement),
    ];
    assert_eq!(
        batch.iter().map(|(_, data)| data.len()).sum::<usize>(),
        3 << 20
    );
    let replies = db.put_batch(&batch).unwrap();
    let status: Vec<_> = replies
        .into_iter()
        .map(|reply| reply.map_err(|error| error.kind()))
        .collect();
    assert_eq!(
        status,
        [
            Ok(()),
            Ok(()),
            Err(ErrorKind::InvalidInput),
            Ok(()),
            Ok(()),
            Ok(()),
            Err(ErrorKind::StorageFull)
        ]
    );

    let after = db.monitor().snapshot();
    assert_eq!(
        (
            after.stored - before.stored,
            after.tail - before.tail,
            after.gap - before.gap,
            after.full - before.full,
            after.invalid - before.invalid
        ),
        (4, 1, 0, 1, 1)
    );
    drop(db);

    let store = Store::open_existing(&dir.0, capacity, 3, 8).unwrap();
    for bytes in [&resident, &shared, &replacement] {
        assert_resident(&store, bytes, true);
    }
    assert_resident(&store, &victim, false);
    let audit = store.audit(None).unwrap();
    assert_eq!((audit.parts, audit.end), (5, capacity));
    assert!(
        fs::read(dir.0.join("payload.v1.seg")).unwrap()
            == [shared.as_slice(), &kept, &fresh].concat()
    );
}

#[test]
fn indexed_presence_after_damage_cannot_satisfy_prepared_duplicates() {
    for metadata_fault in [true, false] {
        let dir = Dir::new();
        let mut store = Store::open(&dir.0, (3 * CHUNK) as u64, 4, 8).unwrap();
        let [shared, suspect, fresh] = [7, 8, 10].map(|byte| vec![byte; CHUNK]);
        let resident = [shared.as_slice(), &suspect].concat();
        let staged = [shared.as_slice(), &fresh].concat();
        let key = digest(&resident);
        store.put(key, &resident).unwrap();
        store.put(digest(&shared), &shared).unwrap();
        let path = dir.0.join("payload.v1.seg");
        assert!(fs::read(&path).unwrap() == resident);

        let mut prepared = [
            BatchInput::new(digest(&staged), staged.clone()),
            BatchInput::new(key, resident.clone()),
        ];
        for input in &mut prepared {
            input.prevalidate();
        }

        if metadata_fault {
            let tx = store.db.begin_write().unwrap();
            assert!(
                tx.open_table(CHUNKS)
                    .unwrap()
                    .remove(&digest(&suspect))
                    .unwrap()
                    .is_some()
            );
            tx.commit().unwrap();
        } else {
            let mut file = OpenOptions::new().write(true).open(&path).unwrap();
            file.seek(SeekFrom::Start(CHUNK as u64)).unwrap();
            file.write_all(&[suspect[0] ^ 1]).unwrap();
            file.sync_data().unwrap();
        }

        {
            let view = store.presence_index().unwrap();
            assert!(view.contains(key, resident.len() as u64).unwrap());
            assert!(!view.contains(key, resident.len() as u64 - 1).unwrap());
        }
        let before = fs::read(&path).unwrap();
        // A valid overlapping write can be staged before the resident is
        // checked. Neither cached input validity nor metadata presence is
        // evidence that the resident's payload can be authenticated.
        let error = store
            .put_batch_inputs(&[&prepared[0], &prepared[1], &prepared[1]])
            .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidData);
        assert!(
            !store
                .contains(digest(&staged), staged.len() as u64)
                .unwrap()
        );
        assert!(fs::read(&path).unwrap() == before);
        assert_resident(&store, &shared, true);
    }
}
