//! Router-local block proofs from previously authenticated whole responses.
use crate::bytestream::{FRAME, ReadRange};
use forge_service::store::OBJECT_LIMIT;
use sha2::{Digest, Sha256};
use std::sync::{Arc, Mutex};

type Key = [u8; 32];
const SLOTS: usize = 256;

pub(super) struct Proofs {
    slots: [Mutex<Option<Arc<Proof>>>; SLOTS],
}

struct Proof {
    key: Key,
    size: usize,
    blocks: Vec<Key>,
}

pub(super) struct Plan {
    pub key: Key,
    pub size: usize,
    pub offset: usize,
    pub length: usize,
    proof: Option<Arc<Proof>>,
}

impl Default for Proofs {
    fn default() -> Self {
        Self {
            slots: std::array::from_fn(|_| Mutex::new(None)),
        }
    }
}

impl Proofs {
    pub fn plan(&self, range: &ReadRange) -> Plan {
        let size = range.size as usize;
        let offset = range.start as usize / FRAME * FRAME;
        let end = ((range.end as usize).div_ceil(FRAME) * FRAME).min(size);
        let whole = || Plan::whole(range.key, range.size);
        if range.start == range.end || (offset == 0 && end == size) {
            return whole();
        }
        let proof = self.slots[usize::from(range.key[0])]
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .as_ref()
            .filter(|proof| proof.key == range.key && proof.size == size)
            .cloned();
        let Some(proof) = proof else { return whole() };
        Plan {
            key: range.key,
            size,
            offset,
            length: end - offset,
            proof: Some(proof),
        }
    }

    /// The caller must authenticate the complete response against `key` first.
    /// Hash outside the slot lock. A concurrent lookup can pin the old proof.
    pub async fn remember(&self, key: Key, bytes: &[u8]) {
        if bytes.len() > OBJECT_LIMIT {
            return;
        }
        const MIB: usize = 1024 * 1024;
        let mut blocks = Vec::with_capacity(bytes.len().div_ceil(FRAME));
        for group in bytes.chunks(MIB) {
            blocks.extend(
                group
                    .chunks(FRAME)
                    .map(|block| Key::from(Sha256::digest(block))),
            );
            if group.len() == MIB {
                tokio::task::yield_now().await;
            }
        }
        let proof = Arc::new(Proof {
            key,
            size: bytes.len(),
            blocks,
        });
        *self.slots[usize::from(key[0])]
            .lock()
            .unwrap_or_else(|err| err.into_inner()) = Some(proof);
    }
}

impl Plan {
    pub fn whole(key: Key, size: u64) -> Self {
        let size = size as usize;
        Self {
            key,
            size,
            offset: 0,
            length: size,
            proof: None,
        }
    }

    pub fn whole_read(&self) -> bool {
        self.proof.is_none()
    }

    /// Authenticate the assembled request payload before returning any bytes.
    pub async fn verified(&self, hash: Sha256, bytes: &[u8]) -> bool {
        if bytes.len() != self.length {
            return false;
        }
        let Some(proof) = &self.proof else {
            return Key::from(hash.finalize()) == self.key;
        };
        let first = self.offset / FRAME;
        if !self.offset.is_multiple_of(FRAME) {
            return false;
        }
        for (i, block) in bytes.chunks(FRAME).enumerate() {
            if proof.blocks.get(first + i) != Some(&Key::from(Sha256::digest(block))) {
                return false;
            }
            if (i + 1) % 16 == 0 {
                tokio::task::yield_now().await;
            }
        }
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn request(bytes: &[u8], start: usize, end: usize) -> ReadRange {
        ReadRange {
            key: Sha256::digest(bytes).into(),
            size: bytes.len() as u64,
            start: start as u64,
            end: end as u64,
        }
    }

    #[tokio::test]
    async fn aligns_outward_and_authenticates_short_tail() {
        let bytes: Vec<_> = (0..(3 * FRAME + 11)).map(|i| (i / FRAME) as u8).collect();
        let proofs = Proofs::default();
        let range = request(&bytes, 2 * FRAME - 1, 3 * FRAME + 1);
        assert!(proofs.plan(&range).whole_read());
        proofs.remember(range.key, &bytes).await;
        let plan = proofs.plan(&range);
        assert!(!plan.whole_read());
        assert_eq!((plan.offset, plan.length), (FRAME, 2 * FRAME + 11));
        assert!(plan.verified(Sha256::new(), &bytes[FRAME..]).await);
        assert!(
            !plan
                .verified(Sha256::new(), &bytes[FRAME..bytes.len() - 1])
                .await
        );
        for position in [0, FRAME, 2 * FRAME + 10] {
            let mut corrupt = bytes[FRAME..].to_vec();
            corrupt[position] ^= 1;
            assert!(!plan.verified(Sha256::new(), &corrupt).await);
        }

        for (start, end) in [
            (1, bytes.len() - 1),
            (FRAME, FRAME),
            (bytes.len(), bytes.len()),
        ] {
            let whole = proofs.plan(&request(&bytes, start, end));
            assert!(whole.whole_read());
            assert!(
                whole
                    .verified(Sha256::new_with_prefix(&bytes), &bytes)
                    .await
            );
            assert!(!whole.verified(Sha256::new(), &bytes).await);
            assert!(
                !whole
                    .verified(Sha256::new_with_prefix(&bytes), &bytes[1..])
                    .await
            );
        }
    }

    #[tokio::test]
    async fn direct_map_collision_keeps_pinned_proof_and_checks_full_identity() {
        let a = vec![3; 3 * FRAME + 11];
        let b = vec![10; a.len()];
        let range_a = request(&a, FRAME + 1, FRAME + 2);
        let range_b = request(&b, FRAME + 1, FRAME + 2);
        assert_eq!(range_a.key[0], range_b.key[0]);
        assert_ne!(range_a.key, range_b.key);
        let proofs = Proofs::default();
        proofs.remember(range_a.key, &a).await;
        let pinned = proofs.plan(&range_a);
        assert!(!pinned.whole_read());
        assert!(
            proofs
                .plan(&ReadRange {
                    size: range_a.size + 1,
                    ..range_a
                })
                .whole_read()
        );
        assert!(proofs.plan(&range_b).whole_read());

        proofs.remember(range_b.key, &b).await;
        assert!(proofs.plan(&range_a).whole_read());
        assert!(pinned.verified(Sha256::new(), &a[FRAME..2 * FRAME]).await);
        assert!(!pinned.verified(Sha256::new(), &b[FRAME..2 * FRAME]).await);
        let replacement = proofs.plan(&range_b);
        assert!(!replacement.whole_read());
        assert!(
            replacement
                .verified(Sha256::new(), &b[FRAME..2 * FRAME])
                .await
        );
    }
}
