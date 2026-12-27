use super::{Budget, Cache, FRAME, OBJECT_LIMIT, api, storage_error};
use crate::{Backend, ContentAddressableStorage, Store, cas_dir::Dir};
use sha2::{Digest as _, Sha256};
use std::{fs::File, sync::mpsc, time::Duration};
use tokio::{sync::oneshot, task::spawn_blocking, time::timeout};
use tonic::{Code, Request, Status};

const WAIT: Duration = Duration::from_secs(5);
const LARGE: usize = OBJECT_LIMIT + 1;
const FIRST: &[u8] = b"a previously committed object";
const SECOND: &[u8] = b"another previously committed object";
const ADMITTED: &[u8] = b"an object first visible after releasing the writer";
const MISSING: &[u8] = b"an object never written";

fn digest(bytes: &[u8]) -> api::Digest {
    api::Digest {
        hash: format!("{:x}", Sha256::digest(bytes)),
        size_bytes: bytes.len() as i64,
    }
}

fn read_set() -> Vec<api::Digest> {
    let mut wrong_size = digest(FIRST);
    wrong_size.size_bytes += 1;
    [FIRST, ADMITTED, MISSING, SECOND, FIRST, b""]
        .into_iter()
        .map(digest)
        .chain([wrong_size])
        .collect()
}

type Batch = Result<tonic::Response<api::BatchReadBlobsResponse>, Status>;
type Presence = Result<tonic::Response<api::FindMissingBlobsResponse>, Status>;

async fn observe(cache: &Cache, large: api::Digest) -> (Batch, Presence) {
    let digests = read_set();
    tokio::join!(
        cache.batch_read_blobs(Request::new(api::BatchReadBlobsRequest {
            digest_function: 1,
            digests: digests.clone(),
            ..Default::default()
        })),
        cache.find_missing_blobs(Request::new(api::FindMissingBlobsRequest {
            digest_function: 1,
            blob_digests: digests.into_iter().chain([large]).collect(),
            ..Default::default()
        })),
    )
}

fn expect(
    (batch, missing): (Batch, Presence),
    large: &api::Digest,
    new: bool,
    large_committed: bool,
) {
    let digests = read_set();
    let expected = [
        Some(FIRST),
        new.then_some(ADMITTED),
        None,
        Some(SECOND),
        Some(FIRST),
        Some(b"".as_slice()),
        None,
    ];
    let batch = batch.unwrap().into_inner().responses;
    assert_eq!(batch.len(), digests.len());
    for ((item, digest), bytes) in batch.into_iter().zip(digests.iter()).zip(expected) {
        assert_eq!(item.digest.as_ref(), Some(digest));
        assert_eq!(item.compressor, 0);
        let code = item.status.map_or(0, |status| status.code);
        if let Some(bytes) = bytes {
            assert_eq!(code, Code::Ok as i32);
            assert_eq!(item.data.as_ref(), bytes);
        } else {
            assert_eq!(code, Code::NotFound as i32);
            assert!(item.data.is_empty());
        }
    }
    let absent: Vec<_> = digests
        .into_iter()
        .zip(expected)
        .filter_map(|(digest, bytes)| bytes.is_none().then_some(digest))
        .chain((!large_committed).then(|| large.clone()))
        .collect();
    assert_eq!(missing.unwrap().into_inner().missing_blob_digests, absent);
}

#[tokio::test]
async fn batch_and_presence_keep_the_pre_write_cut_until_successful_admission_exits() {
    exercise(false).await;
}

#[tokio::test]
async fn failed_admission_does_not_leave_a_stale_batch_or_presence_view() {
    exercise(true).await;
}

async fn exercise(fail: bool) {
    let dir = Dir::new();
    let mut store = Store::open_large(&dir.0, 64 << 20, 8, 256, false).unwrap();
    for bytes in [FIRST, SECOND] {
        store.put(Sha256::digest(bytes).into(), bytes).unwrap();
    }
    let mut cache = Cache::new(store);
    cache.staging = Some(Budget::open_with_floor(&dir.0, 0).unwrap());

    let mut hash = Sha256::new();
    let zeros = [0; FRAME];
    for offset in (0..LARGE).step_by(FRAME) {
        hash.update(&zeros[..FRAME.min(LARGE - offset)]);
    }
    let hash = hash.finalize();
    let large = api::Digest {
        hash: format!("{hash:x}"),
        size_bytes: LARGE as i64,
    };
    let key = hash.into();
    let scratch = File::options()
        .create_new(true)
        .read(true)
        .write(true)
        .open(dir.0.join("synthetic-upload"))
        .unwrap();
    scratch.set_len(LARGE as u64).unwrap();
    let prepared = Store::prepare_large(key, LARGE as u64, scratch).unwrap();

    let (held, entered) = oneshot::channel();
    let (release, resume) = mpsc::channel();
    let writer_cache = cache.clone();
    let writer = spawn_blocking(move || {
        writer_cache
            .staging
            .as_ref()
            .unwrap()
            .admit(&writer_cache.store, |owner| {
                if !fail {
                    prepared(owner).map_err(storage_error)?;
                    owner
                        .put(Sha256::digest(ADMITTED).into(), ADMITTED)
                        .map_err(storage_error)?;
                }
                // Committed redb writes are already in the store on success,
                // but ordinary readers still cannot acquire the Backend lock.
                let _ = held.send(());
                resume
                    .recv_timeout(WAIT * 3)
                    .map_err(|_| Status::deadline_exceeded("test writer was not released"))?;
                if fail {
                    return Err(Status::aborted("synthetic failed admission"));
                }
                Ok(())
            })
    });
    if !matches!(timeout(WAIT, entered).await, Ok(Ok(()))) {
        drop(release);
        let outcome = writer.await;
        panic!("writer did not reach the held admission: {outcome:?}");
    }

    let guard_was_held = cache.store.try_read().is_err();
    let reader_cache = cache.clone();
    let reader_large = large.clone();
    let mut reader = tokio::spawn(async move { observe(&reader_cache, reader_large).await });
    let during = timeout(WAIT, &mut reader).await;
    let released = release.send(());
    let outcome = writer.await;
    // Even on regression, unblock the writer and join both tasks before
    // failing. An old RwLock path can now finish without outliving the fixture.
    let during = match during {
        Ok(during) => during.unwrap(),
        Err(_) => {
            let _ = reader.await;
            panic!("batch or presence waited for the staged writer");
        }
    };
    released.unwrap();
    assert!(
        guard_was_held,
        "admission did not hold the Backend writer lock"
    );
    let outcome = outcome.unwrap();
    expect(during, &large, false, false);

    if fail {
        assert_eq!(outcome.unwrap_err().code(), Code::Aborted);
        // Publish through the ordinary store guard without creating a later
        // staged view that could accidentally erase the stale one.
        let mut owner = cache.store.write().unwrap();
        let Backend::Standard(store) = &mut *owner else {
            panic!("expected a dedicated large store");
        };
        store
            .put(Sha256::digest(ADMITTED).into(), ADMITTED)
            .unwrap();
    } else {
        outcome.unwrap();
    }
    let after = timeout(WAIT, observe(&cache, large.clone())).await.unwrap();
    expect(after, &large, true, !fail);
}
