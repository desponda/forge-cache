//! Share immutable input work only. Every destination still checks its own
//! space, existing objects, reused chunks and durability independently.
use super::{Error, ErrorKind, Key, OBJECT_LIMIT, Store, digest, io, split};

pub(super) trait Input {
    fn object(&self) -> (Key, &[u8]);
    fn valid(&self) -> bool;
    fn chunks(&self) -> impl Iterator<Item = (Key, &[u8])>;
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
        split(data).map(move |part| {
            let hash = if part.len() == data.len() {
                key
            } else {
                digest(part)
            };
            (hash, part)
        })
    }
}

// Private to this module. The slices borrow the same immutable input for
// the entire operation. No caller can supply precomputed hashes.
struct Prepared<'a> {
    object: (Key, &'a [u8]),
    chunks: Vec<(Key, &'a [u8])>,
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
}

impl Store {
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
        let mut prepared = Vec::with_capacity(items.len());
        for item in items {
            if !item.valid() {
                return Err(Error::new(
                    ErrorKind::InvalidInput,
                    "invalid object length or digest",
                ));
            }
            prepared.push(Prepared {
                object: *item,
                chunks: item.chunks().collect(),
            });
        }
        for target in targets {
            for result in target.admit(&prepared, None)? {
                result?;
            }
        }
        Ok(())
    }
}
