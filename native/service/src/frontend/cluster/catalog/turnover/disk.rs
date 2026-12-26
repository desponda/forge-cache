//! Local phase of an orphan sweep on one stopped, exclusively locked owner.
//! The caller retains this Store across both phases and fences remote
//! authority before applying the inspected selection.
use crate::Store;
use std::{error::Error, io};

type Result<T> = std::result::Result<T, Box<dyn Error>>;

/// Audit the dedicated CAS once and retain its reference map. An absent key
/// is safe to skip on retry. A present key with the wrong size refuses the
/// whole selection before any manifest or segment mutation.
pub(super) fn inspect(owner: &mut Store, items: &[([u8; 32], u64)]) -> Result<Vec<[u8; 32]>> {
    if owner.inventory_summary()?.actions != 0 {
        return Err("turnover sweep requires a dedicated CAS owner without actions".into());
    }
    owner.enable_ownership_with_actions(|_| {
        Err(io::Error::other(
            "unexpected action on turnover sweep owner",
        ))
    })?;

    let presence = owner.presence_index()?;
    let mut selected = Vec::with_capacity(items.len());
    for &(key, size) in items {
        if presence.contains(key, size)? {
            selected.push(key);
        } else if owner.ownership(key)?.is_some() {
            return Err("turnover sweep target size differs from the local manifest".into());
        }
    }
    Ok(selected)
}

/// Commit each selected manifest removal before trimming the audited tail.
/// After any error, close and strictly reopen the owner. A fresh inspection
/// can skip already committed removals and still trim an unpublished suffix.
/// The returned count is the synced reduction in segment length.
pub(super) fn apply(owner: &mut Store, selected: &[[u8; 32]]) -> Result<u64> {
    for &key in selected {
        if !owner.remove_dedicated_cas(key)? {
            return Err("turnover sweep target disappeared after inspection".into());
        }
    }
    if owner.inventory_summary()?.tail_bytes == 0 {
        return Ok(0);
    }
    Ok(owner.trim_tracked_dedicated_cas()?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cas_dir::Dir;
    use sha2::{Digest, Sha256};

    fn key(data: &[u8]) -> [u8; 32] {
        Sha256::digest(data).into()
    }

    #[test]
    fn sweep_validates_sizes_and_retries_a_committed_removal_before_trim() {
        let keep = b"retained prefix";
        let orphan = b"exclusive tail for logical retirement";
        let retained = key(keep);
        let victim = key(orphan);
        let size = orphan.len() as u64;
        let items = [(key(b"already absent"), 14), (victim, size)];
        for interrupted in [false, true] {
            let dir = Dir::new();
            let mut owner = Store::open(&dir.0, 4096, 8, 16).unwrap();
            owner.put(retained, keep).unwrap();
            owner.put(victim, orphan).unwrap();
            let segment = dir.0.join("payload.v1.seg");
            let original = std::fs::read(&segment).unwrap();

            assert!(inspect(&mut owner, &[(victim, size + 1)]).is_err());
            assert_eq!(
                owner.get(victim, size).unwrap().as_deref(),
                Some(&orphan[..])
            );
            let selected = inspect(&mut owner, &items).unwrap();
            assert_eq!(selected, [victim]);
            assert_eq!(std::fs::read(&segment).unwrap(), original);
            let trimmed = if interrupted {
                assert!(owner.remove_dedicated_cas(victim).unwrap());
                drop(owner);
                assert_eq!(std::fs::read(&segment).unwrap(), original);
                owner = Store::open_existing(&dir.0, 4096, 8, 16).unwrap();
                let selected = inspect(&mut owner, &items).unwrap();
                assert!(selected.is_empty());
                apply(&mut owner, &selected).unwrap()
            } else {
                apply(&mut owner, &selected).unwrap()
            };
            assert_eq!(trimmed, size);
            drop(owner);

            let mut owner = Store::open_existing(&dir.0, 4096, 8, 16).unwrap();
            assert_eq!(std::fs::read(&segment).unwrap(), keep);
            assert_eq!(
                owner.get(retained, keep.len() as u64).unwrap().as_deref(),
                Some(&keep[..])
            );
            assert!(owner.get(victim, size).unwrap().is_none());
            let selected = inspect(&mut owner, &items).unwrap();
            assert!(selected.is_empty());
            assert_eq!(apply(&mut owner, &selected).unwrap(), 0);
        }
    }

    #[test]
    fn sweep_refuses_an_owner_with_actions_even_when_targets_are_absent() {
        let dir = Dir::new();
        let mut owner = Store::open(&dir.0, 4096, 8, 16).unwrap();
        let action_key = key(b"action input");
        let action = b"\x20\x07";
        owner.put_action(action_key, 12, action).unwrap();

        assert!(inspect(&mut owner, &[(key(b"orphan"), 6)]).is_err());
        assert_eq!(
            owner.get_action(action_key, 12).unwrap().as_deref(),
            Some(&action[..])
        );
    }
}
