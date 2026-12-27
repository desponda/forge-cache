//! Share immutable input work only. Every destination still checks its own
//! space, existing objects, reused chunks and durability independently.
use super::{BatchInput, Error, ErrorKind, Key, OBJECT_LIMIT, Store, digest, io, split};

#[cfg(test)]
#[derive(Default)]
pub(super) struct InputWork {
    pub(super) split_bytes: std::sync::atomic::AtomicUsize,
    pub(super) chunk_hash_bytes: std::sync::atomic::AtomicUsize,
    pub(super) object_hash_bytes: std::sync::atomic::AtomicUsize,
}

#[cfg(test)]
impl InputWork {
    // Count bytes in yielded CDC chunks. A capacity exit can stop the iterator.
    pub(super) fn chunk(&self, len: usize, hashed: bool) {
        use std::sync::atomic::Ordering::Relaxed;
        self.split_bytes.fetch_add(len, Relaxed);
        if hashed {
            self.chunk_hash_bytes.fetch_add(len, Relaxed);
        }
    }

    pub(super) fn snapshot(&self) -> [usize; 3] {
        use std::sync::atomic::Ordering::Relaxed;
        [
            self.split_bytes.load(Relaxed),
            self.chunk_hash_bytes.load(Relaxed),
            self.object_hash_bytes.load(Relaxed),
        ]
    }
}

pub(super) trait Input {
    fn object(&self) -> (Key, &[u8]);
    fn valid(&self) -> bool;
    fn chunks(&self) -> impl Iterator<Item = (Key, &[u8])>;

    #[cfg(test)]
    fn valid_measured(&self, work: &InputWork) -> bool {
        let len = self.object().1.len();
        if len <= OBJECT_LIMIT {
            work.object_hash_bytes
                .fetch_add(len, std::sync::atomic::Ordering::Relaxed);
        }
        self.valid()
    }

    #[cfg(test)]
    fn chunks_measured<'a>(
        &'a self,
        _work: &'a InputWork,
    ) -> impl Iterator<Item = (Key, &'a [u8])> {
        self.chunks()
    }
}

impl Input for (Key, &[u8]) {
    fn object(&self) -> (Key, &[u8]) {
        *self
    }

    fn valid(&self) -> bool {
        self.1.len() <= OBJECT_LIMIT && digest(self.1) == self.0
    }

    fn chunks(&self) -> impl Iterator<Item = (Key, &[u8])> {
        let (key, data) = *self;
        input_chunks(key, data)
    }

    #[cfg(test)]
    fn chunks_measured<'a>(&'a self, work: &'a InputWork) -> impl Iterator<Item = (Key, &'a [u8])> {
        self.chunks()
            .inspect(move |(_, part)| work.chunk(part.len(), part.len() != self.1.len()))
    }
}

impl Input for &BatchInput {
    fn object(&self) -> (Key, &[u8]) {
        self.as_pair()
    }

    fn valid(&self) -> bool {
        self.valid.unwrap_or_else(|| self.as_pair().valid())
    }

    fn chunks(&self) -> impl Iterator<Item = (Key, &[u8])> {
        input_chunks(self.key, &self.data)
    }

    #[cfg(test)]
    fn valid_measured(&self, work: &InputWork) -> bool {
        self.valid
            .unwrap_or_else(|| self.as_pair().valid_measured(work))
    }

    #[cfg(test)]
    fn chunks_measured<'a>(&'a self, work: &'a InputWork) -> impl Iterator<Item = (Key, &'a [u8])> {
        self.chunks()
            .inspect(move |(_, part)| work.chunk(part.len(), part.len() != self.data.len()))
    }
}

fn input_chunks(key: Key, data: &[u8]) -> impl Iterator<Item = (Key, &[u8])> {
    split(data).map(move |part| {
        let hash = if part.len() == data.len() {
            key
        } else {
            digest(part)
        };
        (hash, part)
    })
}

// The constructor binds the hashes and lengths to the borrowed input.
struct Prepared<'a> {
    object: (Key, &'a [u8]),
    chunks: Vec<(Key, &'a [u8])>,
}

impl<'a> Prepared<'a> {
    fn new(key: Key, data: &'a [u8]) -> io::Result<Self> {
        let object = (key, data);
        if !object.valid() {
            return Err(Error::new(
                ErrorKind::InvalidInput,
                "invalid object length or digest",
            ));
        }
        Ok(Self {
            object,
            chunks: input_chunks(key, data).collect(),
        })
    }
}

impl Input for Prepared<'_> {
    fn object(&self) -> (Key, &[u8]) {
        self.object
    }
    fn valid(&self) -> bool {
        true
    }
    fn chunks(&self) -> impl Iterator<Item = (Key, &[u8])> {
        self.chunks.iter().copied()
    }

    #[cfg(test)]
    fn valid_measured(&self, _work: &InputWork) -> bool {
        self.valid()
    }
}

impl Store {
    /// Publish queued ByteStream uploads with a shared sync only when none
    /// can fail verification of bytes that another request did not supply.
    /// None leaves every input untouched for ordinary singleton admission.
    /// Once publication starts, return storage errors without retrying.
    pub fn try_group_fresh(
        &mut self,
        items: &[&BatchInput],
    ) -> io::Result<Option<Vec<io::Result<()>>>> {
        self.group_fresh(items, false)
    }

    /// Like the stream-only group, with no shared object or chunk identities
    /// across callers of different RPCs. A decline starts no storage writes.
    pub fn try_group_mixed_fresh(
        &mut self,
        items: &[&BatchInput],
    ) -> io::Result<Option<Vec<io::Result<()>>>> {
        self.group_fresh(items, true)
    }

    fn group_fresh(
        &mut self,
        items: &[&BatchInput],
        disjoint: bool,
    ) -> io::Result<Option<Vec<io::Result<()>>>> {
        if !(2..=4).contains(&items.len())
            || self.format != super::StoreFormat::Standard
            || self.owners.is_some()
            || self.min_free_bytes != 0
            || items
                .iter()
                .any(|input| input.valid != Some(true) || input.data.is_empty())
            || items
                .iter()
                .try_fold(3usize << 20, |left, item| left.checked_sub(item.data.len()))
                .is_none()
        {
            return Ok(None);
        }
        let Some(prepared) = self.index_mutation(|store| store.fresh_inputs(items, disjoint))?
        else {
            return Ok(None);
        };
        self.admit_batch(&prepared).map(Some)
    }

    // Caller retains the exclusive Store borrow through admission. Keep no
    // read transaction during writes, and reuse these exact chunk boundaries.
    fn fresh_inputs<'a>(
        &self,
        items: &[&'a BatchInput],
        disjoint: bool,
    ) -> io::Result<Option<Vec<Prepared<'a>>>> {
        use redb::ReadableTableMetadata;

        self.payload.ensure_writable()?;
        let view = self.index()?.begin_read().map_err(Error::other)?;
        let objects = view.open_table(super::OBJECTS).map_err(Error::other)?;
        let chunks = view.open_table(super::CHUNKS).map_err(Error::other)?;
        // A caller already over quota must receive its own capacity error,
        // even if a later upload fails at commit. Only group requests that
        // fit without relying on any inter-request deduplication.
        let usage = view.open_table(super::USAGE).map_err(Error::other)?;
        let (actions, action_bytes) = super::action_usage(&usage)?;
        let (parts, _) = usage
            .get(0)
            .map_err(Error::other)?
            .ok_or_else(super::corrupt)?
            .value();
        let slots = self
            .max_objects
            .saturating_sub(actions)
            .saturating_sub(objects.len().map_err(Error::other)?);
        let available = self
            .max_bytes
            .saturating_sub(action_bytes)
            .saturating_sub(self.payload.len());
        if items.len() as u64 > slots
            || items.iter().map(|item| item.data.len() as u64).sum::<u64>() > available
        {
            return Ok(None);
        }
        let mut remaining_parts = self.max_parts.saturating_sub(actions).saturating_sub(parts);
        let mut uploads = Vec::with_capacity(items.len());
        let mut earlier_chunks = disjoint.then(std::collections::HashSet::new);
        for (index, &item) in items.iter().enumerate() {
            let (key, data) = item.as_pair();
            if (disjoint && items[..index].iter().any(|prior| prior.as_pair().0 == key))
                || objects.get(&key).map_err(Error::other)?.is_some()
            {
                return Ok(None);
            }
            let mut fresh = Vec::new();
            for (hash, part) in input_chunks(key, data) {
                if remaining_parts == 0
                    || earlier_chunks
                        .as_ref()
                        .is_some_and(|seen| seen.contains(&hash))
                    || chunks.get(&hash).map_err(Error::other)?.is_some()
                {
                    return Ok(None);
                }
                remaining_parts -= 1;
                fresh.push((hash, part));
            }
            if let Some(earlier_chunks) = &mut earlier_chunks {
                earlier_chunks.extend(fresh.iter().map(|(hash, _)| *hash));
            }
            uploads.push(Prepared {
                object: (key, data),
                chunks: fresh,
            });
        }
        Ok(Some(uploads))
    }

    /// Copy one growth batch to exactly three independent stores in order.
    /// Validate the complete input before writing. A storage error may leave
    /// a partial batch on any visited store. Reopen after an uncertain commit
    /// before retrying the same inputs on a resumable stage.
    pub fn put_replicas(targets: &mut [Store], items: &[(Key, &[u8])]) -> io::Result<()> {
        if targets.len() != 3
            || items.len() > 128
            || (items.len() > 1
                && items
                    .iter()
                    .try_fold(3usize << 20, |left, (_, data)| left.checked_sub(data.len()))
                    .is_none())
        {
            return Err(Error::new(ErrorKind::InvalidInput, "invalid replica batch"));
        }
        for target in targets.iter() {
            target.require_non_disposable()?;
        }
        let mut prepared = Vec::with_capacity(items.len());
        for &(key, data) in items {
            prepared.push(Prepared::new(key, data)?);
        }
        for target in targets {
            for result in target.admit(&prepared, None)? {
                result?;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::ptr;

    const CHUNK: usize = 256 << 10;

    #[test]
    fn mixed_fresh_declines_distinct_objects_with_a_shared_chunk() {
        let dir = super::super::cas_dir::Dir::new();
        let mut store = Store::open(&dir.0, 4 << 20, 8, 32).unwrap();
        // An identical full-length prefix has the same first CDC boundary,
        // while the different final bytes make the object digests distinct.
        let first = vec![42; CHUNK + 1];
        let mut second = first.clone();
        second[CHUNK] ^= 1;
        assert_ne!(digest(&first), digest(&second));
        assert_eq!(split(&first).next(), split(&second).next());
        let mut first = BatchInput::new(digest(&first), first);
        let mut second = BatchInput::new(digest(&second), second);
        first.prevalidate();
        second.prevalidate();

        assert!(
            store
                .try_group_mixed_fresh(&[&first, &second])
                .unwrap()
                .is_none()
        );
        assert_eq!(
            std::fs::metadata(dir.0.join("payload.v1.seg"))
                .unwrap()
                .len(),
            0
        );
        assert!(
            store
                .get(first.as_pair().0, (CHUNK + 1) as u64)
                .unwrap()
                .is_none()
        );
        assert!(
            store
                .get(second.as_pair().0, (CHUNK + 1) as u64)
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn mixed_fresh_uses_one_index_sync_and_recovers_atomically() {
        use super::super::failed_sync::{Timing, inject};
        for timing in [None, Some(Timing::Before), Some(Timing::After)] {
            let dir = super::super::cas_dir::Dir::new();
            let mut store = Store::open(&dir.0, 65536, 8, 8).unwrap();
            let inputs = [41, 42, 43, 44].map(|n| {
                let bytes = vec![n; 8192];
                let mut input = BatchInput::new(digest(&bytes), bytes);
                input.prevalidate();
                input
            });
            let backend = inject(&mut store, &dir.0);
            let before = backend.io_counts().1;
            if let Some(when) = timing {
                backend.arm(1, when);
            }
            let result = store.try_group_mixed_fresh(&inputs.each_ref());
            assert_eq!(backend.io_counts().1 - before, 1, "{timing:?}");
            if timing.is_some() {
                assert!(backend.fired());
                assert!(result.is_err());
                assert!(store.get(inputs[0].as_pair().0, 8192).is_err());
            } else {
                let replies = result.unwrap().expect("fresh group must be admitted");
                assert_eq!(replies.len(), inputs.len());
                assert!(replies.into_iter().all(|item| item.is_ok()));
            }
            drop(store);
            let reopened = Store::open_existing(&dir.0, 65536, 8, 8).unwrap();
            let mut found = 0;
            for input in &inputs {
                let (key, expected) = input.as_pair();
                if let Some(bytes) = reopened.get(key, 8192).unwrap() {
                    assert_eq!(bytes, expected);
                    found += 1;
                }
            }
            // A failed sync can leave an unknown commit. Never a partial one.
            assert!(
                found == inputs.len() || (timing.is_some() && found == 0),
                "{timing:?}"
            );
        }
    }

    #[test]
    fn mixed_fresh_index_failure_fences_the_store_without_publishing_the_group() {
        use super::super::failed_sync;

        let dir = super::super::cas_dir::Dir::new();
        let path = dir.0.join("payload.v1.seg");
        let mut store = Store::open(&dir.0, 8192, 4, 4).unwrap();
        let [a, b] = [[19; 4096], [20; 4096]].map(|bytes| {
            let mut input = BatchInput::new(digest(&bytes), bytes.to_vec());
            input.prevalidate();
            input
        });

        let fault = failed_sync::inject(&mut store, &dir.0);
        fault.arm_post_payload_write(&path, 8192);
        assert!(store.try_group_mixed_fresh(&[&a, &b]).is_err());
        assert!(fault.write_failed());
        assert!(store.get(a.as_pair().0, 4096).is_err());
        drop(store);

        let reopened = Store::open_existing(&dir.0, 8192, 4, 4).unwrap();
        assert!(reopened.get(a.as_pair().0, 4096).unwrap().is_none());
        assert!(reopened.get(b.as_pair().0, 4096).unwrap().is_none());
        assert_eq!(reopened.inventory_summary().unwrap().tail_bytes, 8192);
    }

    #[test]
    fn preparation_borrows_exact_ordered_split_coverage() {
        let bytes: Vec<_> = (0..2 * CHUNK + 31).map(|i| (i % 251) as u8).collect();
        for size in [0, 1, 16 << 10, CHUNK, CHUNK + 1, bytes.len()] {
            let data = &bytes[..size];
            let key = digest(data);
            let prepared = Prepared::new(key, data).unwrap();
            assert!(prepared.valid());
            let (prepared_key, original) = prepared.object();
            assert_eq!(prepared_key, key);
            assert!(ptr::eq(original, data));
            let mut expected = split(data);
            let mut offset = 0;
            for (hash, part) in prepared.chunks() {
                assert!(ptr::eq(part, expected.next().unwrap()));
                assert_eq!(hash, digest(part));
                let end = offset + part.len();
                assert!(ptr::eq(part, &data[offset..end]));
                offset = end;
            }
            assert!(expected.next().is_none());
            assert_eq!(offset, data.len());
        }
    }

    #[test]
    fn preparation_preserves_duplicate_chunk_references() {
        let data = vec![7; 2 * CHUNK];
        let prepared = Prepared::new(digest(&data), &data).unwrap();
        let chunks: Vec<_> = prepared.chunks().collect();
        assert_eq!(chunks.len(), 2);
        assert_eq!(chunks[0].0, chunks[1].0);
        assert!(ptr::eq(chunks[0].1, &data[..CHUNK]));
        assert!(ptr::eq(chunks[1].1, &data[CHUNK..]));
    }

    #[test]
    fn preparation_rejects_bad_digests_and_an_oversized_object() {
        let oversized = vec![9; OBJECT_LIMIT + 1];
        for (key, data) in [
            (digest(b"a"), &b"b"[..]),
            (digest(b"a"), &b""[..]),
            (digest(&oversized), oversized.as_slice()),
        ] {
            let Err(error) = Prepared::new(key, data) else {
                panic!("invalid input was prepared");
            };
            assert_eq!(error.kind(), ErrorKind::InvalidInput);
            assert_eq!(error.to_string(), "invalid object length or digest");
        }
    }
}
