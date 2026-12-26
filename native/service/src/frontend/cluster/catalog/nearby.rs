//! A per-process hint for ranking already eligible, pinned copies.
//! No peer, endpoint, quorum or repair decision is derived from this list.
use super::super::{placement::MAX_GROUPS, rotation::Rotation};
use std::{ffi::OsStr, sync::Arc};

#[derive(Default)]
pub(super) struct Owners(Vec<[u8; 32]>);

impl Owners {
    pub(super) fn parse(value: Option<&OsStr>) -> Result<Self, &'static str> {
        const MAX: usize = MAX_GROUPS * 3;
        const INVALID: &str =
            "FORGE_NEAR_OWNER_IDS must list 1 to 24 distinct lowercase nonzero owner IDs";
        let Some(value) = value else {
            return Ok(Self::default());
        };
        if value.len() > MAX * 65 - 1 {
            return Err(INVALID);
        }
        let mut owners = Vec::new();
        for item in value.to_str().ok_or(INVALID)?.split(',') {
            let id = crate::parse_hash(item).map_err(|_| INVALID)?;
            if id == [0; 32] || owners.contains(&id) {
                return Err(INVALID);
            }
            owners.push(id);
        }
        Ok(Self(owners))
    }

    pub(super) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    // A replacement outside the preferred set, or a hint for an owner
    // that never joined, must not restart the base view's cooldowns.
    pub(super) fn changed(&self, original: &[[u8; 32]], current: &[[u8; 32]]) -> bool {
        debug_assert!(current.len() >= original.len());
        !self.is_empty()
            && original
                .iter()
                .zip(current)
                .any(|(old, new)| old != new && self.0.contains(old) != self.0.contains(new))
    }

    pub(super) fn rotation(&self, ids: &[[u8; 32]]) -> Arc<Rotation> {
        let (groups, tail) = ids.as_chunks::<3>();
        debug_assert!(tail.is_empty() && groups.len() <= MAX_GROUPS);
        if self.is_empty() {
            return Arc::new(Rotation::new(groups.len()));
        }
        // Project onto this view exactly once. Unknown and retired IDs
        // have no effect. The hot path only reads a three-bit mask.
        let mut masks = [0; MAX_GROUPS];
        for (mask, members) in masks.iter_mut().zip(groups) {
            for (slot, id) in members.iter().enumerate() {
                if self.0.contains(id) {
                    *mask |= 1 << slot;
                }
            }
        }
        Arc::new(Rotation::with_nearby(&masks[..groups.len()]))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn canonical_bounded_identity_list() {
        let list = |n| {
            (1..=n)
                .map(|i| format!("{i:064x}"))
                .collect::<Vec<_>>()
                .join(",")
        };
        let parse = |text: &str| Owners::parse(Some(OsStr::new(text)));
        assert!(Owners::parse(None).unwrap().is_empty());
        let all = list(MAX_GROUPS * 3);
        assert_eq!(parse(&all).unwrap().0.len(), 24);
        for invalid in [
            String::new(),
            "0".repeat(64),
            "A".repeat(64),
            "1".repeat(63),
            format!(" {},{}", list(1), list(1)),
            format!("{},", list(1)),
            format!("{},{}", list(1), list(1)),
            list(25),
        ] {
            assert!(parse(&invalid).is_err());
        }
    }

    #[test]
    fn appending_and_replacing_recompute_preferences_without_changing_old_views() {
        let hints = Owners(vec![[2; 32], [5; 32]]);
        let mut ids = [[1; 32], [2; 32], [3; 32], [4; 32], [5; 32], [6; 32]];
        let original = hints.rotation(&ids[..3]);
        let base = ids;
        assert!(!hints.changed(&base[..3], &ids));
        ids[0] = [8; 32];
        assert!(!hints.changed(&base[..3], &ids));
        ids[1] = [7; 32];
        assert!(hints.changed(&base[..3], &ids));
        let replacement = hints.rotation(&ids);
        for turn in 0..6 {
            assert_eq!(original.order(0)[0], 1);
            assert_eq!(replacement.order(0)[0], turn % 3);
            assert_eq!(replacement.order(1)[0], 1);
        }
    }
}
