//! Legacy placements preserve every distinct served slot. Beyond eight,
//! the writer and one other eligible slot are precomputed per bucket.
mod wide;
use super::{APPEND_LIMIT, Placement, ROLLING_LIMIT, Result};
use crate::frontend::cluster::placement::MAX_GROUPS;
use std::sync::Arc;

const _: () = assert!(MAX_GROUPS <= u8::BITS as usize);

#[derive(Clone)]
pub(super) enum Paths {
    Legacy {
        writes: Arc<Placement>,
        sources: Option<Arc<[u8]>>,
    },
    Wide(Arc<[[u16; 2]]>),
}

impl Paths {
    pub(super) fn initial(writes: Arc<Placement>) -> Self {
        Self::Legacy {
            writes,
            sources: None,
        }
    }

    pub(super) fn base(&self) -> Result<Arc<Placement>> {
        match self {
            Self::Legacy {
                writes,
                sources: None,
            } => Ok(writes.clone()),
            _ => Err("expected initial CAS placement".into()),
        }
    }

    pub(super) fn pair(before: Arc<Placement>, after: Arc<Placement>) -> [Self; 2] {
        let sources: Arc<[u8]> = before
            .buckets()
            .iter()
            .zip(after.buckets())
            .map(|(&a, &b)| (1 << a) | (1 << b))
            .collect();
        [before, after].map(|writes| Self::Legacy {
            writes,
            sources: Some(sources.clone()),
        })
    }

    pub(super) fn replay(base: Arc<Placement>, widths: &[usize], preparing: bool) -> Result<Self> {
        if widths.first() != Some(&base.weights().len())
            || (preparing && widths.len() == 1)
            || widths.last().is_some_and(|&n| n > ROLLING_LIMIT)
            || widths
                .windows(2)
                .any(|p| p[1] <= p[0] || p[1] - p[0] > APPEND_LIMIT)
        {
            return Err("invalid rolling CAS widths".into());
        }
        let cut = widths.partition_point(|&n| n <= MAX_GROUPS);
        if cut < widths.len() {
            let legacy = Self::replay(base, &widths[..cut], false)?;
            return Ok(wide::expand(legacy, &widths[cut..], preparing));
        }
        let later = &widths[1..];
        if later.is_empty() {
            return Ok(Self::initial(base));
        }
        let mut sources: Vec<u8> = base.buckets().iter().map(|&slot| 1 << slot).collect();
        let mut writes = base;
        for (index, &width) in later.iter().enumerate() {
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
        Ok(Self::Legacy {
            writes,
            sources: Some(sources.into()),
        })
    }

    // Use only for the validated activation of this prepared append.
    pub(super) fn activate_wide_append(&self, preceding_width: usize) -> Option<Self> {
        let Self::Wide(prepared) = self else {
            return None;
        };
        let active = prepared
            .iter()
            .map(|&[writer, source]| {
                // Only the final append can have put a new slot in the
                // prepared fallback position. Historical slots stay put.
                if source != u16::MAX && usize::from(source) >= preceding_width {
                    [source, writer]
                } else {
                    [writer, source]
                }
            })
            .collect();
        Some(Self::Wide(active))
    }

    pub(super) fn expanded(&self) -> bool {
        !matches!(self, Self::Legacy { sources: None, .. })
    }

    pub(super) fn same_map(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Wide(a), Self::Wide(b)) => Arc::ptr_eq(a, b),
            (
                Self::Legacy {
                    writes: a,
                    sources: x,
                },
                Self::Legacy {
                    writes: b,
                    sources: y,
                },
            ) => {
                Arc::ptr_eq(a, b)
                    && match (x, y) {
                        (Some(p), Some(q)) => Arc::ptr_eq(p, q),
                        (None, None) => true,
                        _ => false,
                    }
            }
            _ => false,
        }
    }

    pub(super) fn index(&self, key: &[u8; 32]) -> usize {
        match self {
            Self::Legacy { writes, .. } => writes.route(key),
            Self::Wide(pairs) => usize::from(pairs[bucket(key)][0]),
        }
    }

    pub(super) fn alternatives(&self, key: &[u8; 32]) -> impl Iterator<Item = usize> + use<> {
        let (mut mask, mut other) = match self {
            Self::Legacy { writes, sources } => (
                sources
                    .as_ref()
                    .map_or(0, |slots| slots[bucket(key)] & !(1 << writes.route(key))),
                None,
            ),
            Self::Wide(pairs) => {
                let slot = pairs[bucket(key)][1];
                (0, (slot != u16::MAX).then_some(usize::from(slot)))
            }
        };
        std::iter::from_fn(move || {
            if mask == 0 {
                return other.take();
            }
            let next = u8::BITS - 1 - mask.leading_zeros();
            mask &= !(1 << next);
            Some(next as usize)
        })
    }
}

fn bucket(key: &[u8; 32]) -> usize {
    usize::from(u16::from_le_bytes([key[0], key[1]]))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn replay_rejects_inconsistent_widths() {
        let base = Arc::new(Placement::initial(1).unwrap());
        for invalid in [&[][..], &[2], &[1, 1], &[1, 3, 2], &[1, 10], &[8, 1025]] {
            assert!(Paths::replay(base.clone(), invalid, false).is_err());
        }
        assert!(Paths::replay(base, &[1], true).is_err());
    }
}

#[cfg(test)]
mod oracle;
