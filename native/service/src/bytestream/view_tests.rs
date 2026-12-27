//! The staged writer owns the Backend lock even after its store mutation
//! succeeds. Public ByteStream calls must use the last acknowledged cut.

use super::*;
use crate::{Store, cas_dir::Dir};
use sha2::{Digest, Sha256};
use std::{
    fs::OpenOptions,
    sync::{TryLockError, mpsc},
};
use tokio::{sync::oneshot, time::timeout};
use tokio_stream::StreamExt;
use tonic::Code;

const LARGE_SIZE: usize = OBJECT_LIMIT + 1;
const OBSERVE: Duration = Duration::from_secs(5);
const WRITER: Duration = Duration::from_secs(20);

fn blob_name(digest: sha2::digest::Output<Sha256>, size: usize) -> String {
    format!("blobs/{digest:x}/{size}")
}

async fn bytes(
    cache: &Cache,
    resource: &str,
    offset: usize,
    len: usize,
) -> Result<Vec<u8>, Status> {
    let response = cache
        .read(Request::new(ReadRequest {
            resource_name: resource.to_owned(),
            read_offset: offset as i64,
            read_limit: len as i64,
        }))
        .await?;
    let mut stream = response.into_inner();
    let mut received = Vec::with_capacity(len);
    while let Some(frame) = stream.next().await {
        let data = frame?.data;
        if data.len() > len - received.len() {
            return Err(Status::data_loss(
                "read returned more than the requested range",
            ));
        }
        received.extend_from_slice(&data);
    }
    Ok(received)
}

async fn status(cache: &Cache, resource: &str) -> Result<QueryWriteStatusResponse, Status> {
    Ok(cache
        .query_write_status(Request::new(QueryWriteStatusRequest {
            resource_name: format!("uploads/snapshot-fixture/{resource}"),
        }))
        .await?
        .into_inner())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn staged_admission_serves_resident_bytes_without_exposing_its_private_commit() {
    let owner = Dir::new();
    let scratch = Dir::new();
    let mut store = Store::open_large(&owner.0, 64 << 20, 8, 256, false).unwrap();
    let resident = b"known committed owner payload";
    let digest = Sha256::digest(resident);
    let resident_name = blob_name(digest, resident.len());
    store.put(digest.into(), resident).unwrap();

    // Real prepared admission with a bounded sparse scratch file. The
    // writes deduplicate the repeated zero extents on the destination.
    let file = OpenOptions::new()
        .create_new(true)
        .read(true)
        .write(true)
        .open(scratch.0.join("payload"))
        .unwrap();
    file.set_len(LARGE_SIZE as u64).unwrap();
    let zeros = [0; FRAME];
    let mut digest = Sha256::new();
    for offset in (0..LARGE_SIZE).step_by(FRAME) {
        digest.update(&zeros[..FRAME.min(LARGE_SIZE - offset)]);
    }
    let digest = digest.finalize();
    let incoming_name = blob_name(digest, LARGE_SIZE);
    let commit = Store::prepare_large(digest.into(), LARGE_SIZE as u64, file).unwrap();

    let mut cache = Cache::new(store);
    let budget = Budget::open_with_floor(&owner.0, 0).unwrap();
    cache.staging = Some(budget.clone());
    let db = cache.store.clone();
    let (committed, held) = oneshot::channel();
    let (release, gate) = mpsc::channel();
    let writer = tokio::task::spawn_blocking(move || {
        budget.admit(&db, |store| {
            commit(store).map_err(storage_error)?;
            // The new manifest is now committed inside the exclusive guard,
            // but the admission has not returned or acknowledged the upload.
            committed
                .send(())
                .map_err(|_| Status::cancelled("fixture stopped observing"))?;
            gate.recv_timeout(WRITER)
                .map_err(|_| Status::deadline_exceeded("fixture did not release writer"))
        })
    });

    // Defer all assertions until the writer has been released and joined.
    // A read blocked on the Backend lock should time out here on the old path.
    let began = timeout(OBSERVE, held).await;
    let observed = if matches!(began, Ok(Ok(()))) {
        let locked = matches!(cache.store.try_read(), Err(TryLockError::WouldBlock));
        let reader = cache.clone();
        let resident = resident_name.clone();
        let incoming = incoming_name.clone();
        let sample = tokio::spawn(async move {
            timeout(OBSERVE, async {
                tokio::join!(
                    bytes(&reader, &resident, 3, 9),
                    status(&reader, &resident),
                    bytes(&reader, &incoming, 0, 9),
                    status(&reader, &incoming),
                )
            })
            .await
        })
        .await;
        Some((locked, sample))
    } else {
        None
    };
    let released = release.send(());
    let joined = timeout(WRITER, writer).await;
    joined
        .expect("join released writer")
        .expect("writer did not panic")
        .unwrap();
    released.expect("writer must remain gated through the observation");
    let (locked, sample) = observed.expect("writer never reached its private commit");
    assert!(locked, "the Backend write lock was not held");
    let (resident_read, resident_status, incoming_read, incoming_status) = sample
        .expect("ByteStream probe panicked")
        .expect("ByteStream calls waited on staged admission");
    assert_eq!(resident_read.unwrap(), &resident[3..12]);
    let resident_status = resident_status.unwrap();
    assert!(resident_status.complete);
    assert_eq!(resident_status.committed_size, resident.len() as i64);
    assert_eq!(incoming_read.unwrap_err().code(), Code::NotFound);
    assert_eq!(incoming_status.unwrap_err().code(), Code::NotFound);

    timeout(OBSERVE, async {
        let published = status(&cache, &incoming_name).await.unwrap();
        assert!(published.complete);
        assert_eq!(published.committed_size, LARGE_SIZE as i64);
        assert_eq!(
            bytes(&cache, &incoming_name, LARGE_SIZE - 9, 9)
                .await
                .unwrap(),
            [0; 9]
        );
    })
    .await
    .expect("the acknowledged upload was not visible");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pinned_verification_uses_the_same_committed_cut_during_upload() {
    use crate::{
        incoming,
        local_verify::Verifier,
        wire::forge::migration::v1::{Entry, content_verifier_server::ContentVerifier},
    };

    let dir = Dir::new();
    let mut owner = Store::open_large(&dir.0, 64 << 20, 8, 256, false).unwrap();
    let identity = incoming::member_header(&owner.ensure_member_id().unwrap());
    let pin = incoming::large_member_pin(&identity);
    let old = b"committed object";
    let new = b"incoming object";
    owner.put(Sha256::digest(old).into(), old).unwrap();
    let mut cache = Cache::new(owner);
    let budget = Budget::open_with_floor(&dir.0, 0).unwrap();
    cache.staging = Some(budget.clone());
    let service = Verifier::new_large(cache.clone(), identity);
    let wrong_id = incoming::member_header(&[77; 32]);
    let wrong_pin = incoming::large_member_pin(&wrong_id);
    let wrong = Verifier::new_large(cache.clone(), wrong_id);
    let request = |bytes: &[u8], pin: &hyper::header::HeaderValue| {
        let mut request = Request::new(Entry {
            digest: Sha256::digest(bytes).to_vec(),
            size: bytes.len() as u64,
        });
        request.metadata_mut().insert(
            incoming::REPLICA,
            tonic::metadata::AsciiMetadataValue::try_from(pin.as_bytes()).unwrap(),
        );
        request
    };
    let db = cache.store.clone();
    let (committed, held) = oneshot::channel();
    let (release, gate) = mpsc::channel();
    let writer = tokio::task::spawn_blocking(move || {
        budget.admit(&db, |store| {
            store
                .put(Sha256::digest(new).into(), new)
                .map_err(storage_error)?;
            let _ = committed.send(());
            gate.recv_timeout(WRITER)
                .map_err(|_| Status::deadline_exceeded("test writer timeout"))
        })
    });
    timeout(OBSERVE, held).await.unwrap().unwrap();
    let sample = timeout(OBSERVE, async {
        tokio::join!(
            service.verify(request(old, &pin)),
            service.verify(request(new, &pin)),
            wrong.verify(request(old, &wrong_pin)),
        )
    })
    .await;
    release.send(()).unwrap();
    writer.await.unwrap().unwrap();
    let (resident, private, mismatched) = sample.expect("verification waited for admission");
    let resident = resident.unwrap();
    assert_eq!(
        resident
            .metadata()
            .get(incoming::REPLICA)
            .unwrap()
            .as_encoded_bytes(),
        pin.as_bytes()
    );
    assert_eq!(resident.into_inner(), request(old, &pin).into_inner());
    assert_eq!(private.unwrap_err().code(), Code::NotFound);
    assert_eq!(mismatched.unwrap_err().code(), Code::FailedPrecondition);
    service.verify(request(new, &pin)).await.unwrap();
}
