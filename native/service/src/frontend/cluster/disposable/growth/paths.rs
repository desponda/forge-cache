//! An RPC uses a single write placement. A bucket can have several
//! historical homes, but only at widths where the fleet served requests.
//! Store one bit per slot, never a list per digest or per transition.
use super::{Placement, Result};
use crate::frontend::cluster::placement::MAX_GROUPS;
use std::sync::Arc;

const _: () = assert!(MAX_GROUPS <= u8::BITS as usize);

#[derive(Clone)]
pub(super) struct Paths {
    pub(super) writes: Arc<Placement>,
    sources: Option<Arc<[u8]>>,
}

impl Paths {
    pub(super) fn initial(writes: Arc<Placement>) -> Self {
        Self {
            writes,
            sources: None,
        }
    }

    // The fixed, single-append protocol uses the same source mask on
    // either side of activation. Its durable format is unchanged.
    pub(super) fn pair(before: Arc<Placement>, after: Arc<Placement>) -> [Self; 2] {
        let sources: Arc<[u8]> = before
            .buckets()
            .iter()
            .zip(after.buckets())
            .map(|(&a, &b)| (1 << a) | (1 << b))
            .collect();
        [before, after].map(|writes| Self {
            writes,
            sources: Some(sources.clone()),
        })
    }

    // Called by the blocking roster reader on each transition and cold
    // open. Only the published widths matter. For an append of two slots
    // together, the intermediate placement was never a possible writer.
    pub(super) fn replay(base: Arc<Placement>, widths: &[usize], preparing: bool) -> Result<Self> {
        let Some((&initial, later)) = widths.split_first() else {
            return Err("missing rolling CAS widths".into());
        };
        if initial != base.weights().len() || (preparing && later.is_empty()) {
            return Err("wrong initial rolling CAS width".into());
        }
        if later.is_empty() {
            return Ok(Self::initial(base));
        }
        let mut sources: Vec<u8> = base.buckets().iter().map(|&slot| 1 << slot).collect();
        let mut writes = base;
        for (index, &width) in later.iter().enumerate() {
            if width <= writes.weights().len() || width > MAX_GROUPS {
                return Err("invalid rolling CAS width".into());
            }
            let mut expanded = writes.append(1)?;
            while expanded.weights().len() < width {
                expanded = expanded.append(1)?;
            }
            for (mask, &slot) in sources.iter_mut().zip(expanded.buckets()) {
                *mask |= 1 << slot;
            }
            // A prepared edge reads the target of the in-progress append
            // in case a different root has already activated. It still
            // writes to the last active placement.
            if !preparing || index + 1 < later.len() {
                writes = Arc::new(expanded);
            }
        }
        Ok(Self {
            writes,
            sources: Some(sources.into()),
        })
    }

    pub(super) fn expanded(&self) -> bool {
        self.sources.is_some()
    }

    pub(super) fn alternatives(&self, key: &[u8; 32]) -> impl Iterator<Item = usize> + use<> {
        let bucket = usize::from(u16::from_le_bytes([key[0], key[1]]));
        let mut mask = self
            .sources
            .as_ref()
            .map_or(0, |slots| slots[bucket] & !(1 << self.writes.route(key)));
        // Placement::append moves a bucket only to the new highest slot.
        // Descending slot order therefore visits recent homes first.
        std::iter::from_fn(move || {
            if mask == 0 {
                return None;
            }
            let next = u8::BITS - 1 - mask.leading_zeros();
            mask &= !(1 << next);
            Some(next as usize)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn replay_rejects_inconsistent_widths() {
        let base = Arc::new(Placement::initial(1).unwrap());
        for invalid in [&[][..], &[2], &[1, 1], &[1, 3, 2], &[1, 9]] {
            assert!(Paths::replay(base.clone(), invalid, false).is_err());
        }
        assert!(Paths::replay(base, &[1], true).is_err());
    }
}
