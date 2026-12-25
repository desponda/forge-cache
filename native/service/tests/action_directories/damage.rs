//! Warm actions must revalidate Tree bytes and every reachable payload.

use super::*;
use std::{fs, os::unix::fs::FileExt as _};

#[derive(Clone, Copy, Debug)]
enum Damage {
    Descriptor,
    NestedFile,
}

impl Damage {
    fn select<'a>(self, descriptor: &'a Blob, leaf: &'a Blob) -> &'a Blob {
        match self {
            Self::Descriptor => descriptor,
            Self::NestedFile => leaf,
        }
    }
}

fn damage_at(path: &Path, before: &[u8], victim_start: usize, victim: &Blob) -> Vec<u8> {
    assert_eq!(fs::metadata(path).unwrap().len(), before.len() as u64);
    assert_eq!(fs::read(path).unwrap(), before);
    let end = victim_start + victim.bytes.len();
    assert_eq!(&before[victim_start..end], &victim.bytes);
    // Change one byte at the end of the verified extent without changing
    // any other object, the file length, or the index.
    let offset = end - 1;
    let mut damaged = before.to_vec();
    damaged[offset] ^= 1;
    let file = fs::OpenOptions::new().write(true).open(path).unwrap();
    file.write_all_at(&damaged[offset..end], offset as u64)
        .unwrap();
    file.sync_data().unwrap();
    assert_eq!(fs::read(path).unwrap(), damaged);
    damaged
}

async fn warm_then_damage(kind: Damage) {
    const CHUNK: usize = 256 << 10;
    let root = TestRoot::new().unwrap();
    let path = root.store("owner").unwrap();
    let payload = path.join("payload.v1.seg");
    let corpus = Corpus::new();
    let mut bytes = vec![7; CHUNK];
    bytes.extend_from_slice(&[8; 37]);
    // A full read of this multi-chunk leaf can populate a warm range proof.
    assert!(forge_storage::split(&bytes).eq(bytes.chunks(CHUNK)));
    let leaf = Blob::new(bytes);
    let descriptor = corpus.tree(&leaf, |_| {});
    let neighbor_tree = corpus.tree(&corpus.leaf, |_| {});
    let result = corpus.result(&descriptor);
    let neighbor = corpus.result(&neighbor_tree);
    let victim = kind.select(&descriptor, &leaf);
    let key = digest(b"Tree action whose closure will be damaged");
    let neighbor_key = digest(b"Tree action with healthy descriptor and leaf");
    let blobs: Vec<_> = corpus
        .blobs()
        .into_iter()
        .chain([&descriptor, &leaf, &neighbor_tree])
        .collect();
    let sound: Vec<_> = blobs
        .iter()
        .copied()
        .filter(|blob| blob.digest != victim.digest)
        .collect();

    let (service, client) = owner(&root, &path, false).await;
    let mut segment = Vec::new();
    let mut victim_start = None;
    // Acknowledged singleton writes determine object order. Independently
    // check the entire expected layout before using those offsets.
    for blob in &blobs {
        client.put(&[blob]).await.unwrap();
        if blob.digest == victim.digest {
            assert!(victim_start.replace(segment.len()).is_none());
        }
        segment.extend_from_slice(&blob.bytes);
    }
    client.verify(&blobs, &[]).await.unwrap();
    assert_eq!(client.update(&key, &result).await.unwrap(), result);
    assert_eq!(
        client.update(&neighbor_key, &neighbor).await.unwrap(),
        neighbor
    );
    assert_eq!(client.action(&key).await.unwrap(), result);
    assert_eq!(client.action(&neighbor_key).await.unwrap(), neighbor);

    let damaged = damage_at(&payload, &segment, victim_start.unwrap(), victim);
    expect_code(client.action(&key).await, Code::DataLoss)
        .expect("warm action must reject damaged CAS");
    assert_eq!(client.action(&neighbor_key).await.unwrap(), neighbor);
    client.verify(&sound, &[]).await.unwrap();
    assert_eq!(fs::read(&payload).unwrap(), damaged);
    stop(service, client).await;

    let (reopened, client) = owner(&root, &path, true).await;
    expect_code(client.action(&key).await, Code::DataLoss)
        .expect("reopened action must reject damaged CAS");
    assert_eq!(client.action(&neighbor_key).await.unwrap(), neighbor);
    client.verify(&sound, &[]).await.unwrap();
    assert_eq!(fs::read(&payload).unwrap(), damaged);
    stop(reopened, client).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn warm_tree_action_rechecks_damaged_descriptor_across_reopen() {
    warm_then_damage(Damage::Descriptor).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn warm_tree_action_rechecks_damaged_nested_file_across_reopen() {
    warm_then_damage(Damage::NestedFile).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn missing_nested_replacement_preserves_the_previous_action_across_reopen() {
    let root = TestRoot::new().unwrap();
    let path = root.store("owner").unwrap();
    let corpus = Corpus::new();
    let old_tree = corpus.tree(&corpus.leaf, |_| {});
    let absent = Blob::new(b"unpublished replacement output".to_vec());
    let new_tree = corpus.tree(&absent, |_| {});
    let old = corpus.result(&old_tree);
    let replacement = corpus.result(&new_tree);
    let key = digest(b"stable action key with changing Tree result");
    let present: Vec<_> = corpus
        .blobs()
        .into_iter()
        .chain([&old_tree, &new_tree])
        .collect();

    let (service, client) = owner(&root, &path, false).await;
    client.put(&present).await.unwrap();
    client.verify(&present, &[&absent]).await.unwrap();
    assert_eq!(client.update(&key, &old).await.unwrap(), old);
    assert_eq!(client.action(&key).await.unwrap(), old);
    expect_code(
        client.update(&key, &replacement).await,
        Code::FailedPrecondition,
    )
    .expect("the new Tree exists but its nested file is missing");
    assert_eq!(client.action(&key).await.unwrap(), old);
    stop(service, client).await;

    let (reopened, client) = owner(&root, &path, true).await;
    assert_eq!(client.action(&key).await.unwrap(), old);
    client.verify(&present, &[&absent]).await.unwrap();
    client.put(&[&absent]).await.unwrap();
    // Restoring the leaf must not make the previously refused result visible.
    assert_eq!(client.action(&key).await.unwrap(), old);
    assert_eq!(
        client.update(&key, &replacement).await.unwrap(),
        replacement
    );
    assert_eq!(client.action(&key).await.unwrap(), replacement);
    let complete: Vec<_> = present.into_iter().chain([&absent]).collect();
    client.verify(&complete, &[]).await.unwrap();
    stop(reopened, client).await;
}
