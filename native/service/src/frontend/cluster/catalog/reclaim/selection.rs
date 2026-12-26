use crate::Store;
use crate::frontend::cluster::Placement;
use forge_service::store::inventory::Entry;
use std::io::{self, ErrorKind};

#[derive(Debug)]
pub(super) struct Selection {
    pub(super) entries: Vec<(Entry, usize)>,
    pub(super) scanned: usize,
    pub(super) pages: usize,
    pub(super) next: Option<[u8; 32]>,
}

/// Select metadata candidates only. The caller holds the source store lock
/// and supplies the verified append history. Owner payloads and catalog
/// receipts still need independent verification before applying this selection.
pub(super) fn select(
    owner: &Store,
    history: &[Placement],
    source_group: usize,
    after: Option<[u8; 32]>,
    victims: usize,
    pages: usize,
) -> io::Result<Selection> {
    if !(1..=64).contains(&victims) || !(1..=16).contains(&pages) {
        return Err(io::Error::new(
            ErrorKind::InvalidInput,
            "expected 1 through 64 victims and 1 through 16 pages",
        ));
    }
    let Some((current, previous)) = history.split_last() else {
        return Err(io::Error::new(ErrorKind::InvalidInput, "missing placement"));
    };
    if previous
        .last()
        .is_none_or(|p| source_group >= p.weights().len())
        || !matches!(history[0].weights().len(), 1 | 2 | 4 | 8)
        || history[0].weights().iter().any(|&weight| weight != 1)
        || history.windows(2).any(|pair| {
            let older = pair[0].weights();
            let newer = pair[1].weights();
            newer.len() != older.len() + 1 || !newer.starts_with(older)
        })
    {
        return Err(io::Error::new(
            ErrorKind::InvalidInput,
            "source requires an ordered historical placement",
        ));
    }

    let mut result = Selection {
        entries: Vec::with_capacity(victims),
        scanned: 0,
        pages: 0,
        next: after,
    };
    for _ in 0..pages {
        let page = owner.cas_page_after(result.next)?;
        result.pages += 1;
        let len = page.entries.len();
        for (index, entry) in page.entries.into_iter().enumerate() {
            result.scanned += 1;
            result.next = (index + 1 < len || page.more).then_some(entry.digest);
            let target = current.route(&entry.digest);
            if target == source_group {
                continue;
            }
            if !previous
                .iter()
                .any(|prior| prior.route(&entry.digest) == source_group)
            {
                return Err(io::Error::new(
                    ErrorKind::InvalidData,
                    "source contains a digest with no historical assignment",
                ));
            }
            result.entries.push((entry, target));
            if result.entries.len() == victims {
                return Ok(result);
            }
        }
        if len == 0 || !page.more {
            result.next = None;
            break;
        }
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cas_dir::Dir;
    use forge_service::store::inventory::Kind;
    use sha2::{Digest, Sha256};

    fn placements() -> [Placement; 4] {
        let base = Placement::initial(2).unwrap();
        let first = base.append(2).unwrap();
        let second = first.append(1).unwrap();
        let third = second.append(3).unwrap();
        [base, first, second, third]
    }

    fn corpus(mut accept: impl FnMut(&[u8; 32]) -> bool, count: usize) -> Vec<([u8; 32], [u8; 4])> {
        let mut entries: Vec<_> = (0u32..16_384)
            .map(|n| {
                let data = n.to_le_bytes();
                (Sha256::digest(data).into(), data)
            })
            .filter(|(digest, _)| accept(digest))
            .take(count)
            .collect();
        assert_eq!(entries.len(), count);
        entries.sort_unstable();
        entries
    }

    fn open(dir: &Dir, entries: &[([u8; 32], [u8; 4])]) -> Store {
        let mut store = Store::open(&dir.0, 1 << 20, 1024, 1024).unwrap();
        let batch: Vec<_> = entries
            .iter()
            .map(|(key, data)| (*key, &data[..]))
            .collect();
        for outcome in store.put_batch(&batch).unwrap() {
            outcome.unwrap();
        }
        store
    }

    #[test]
    fn selects_only_moved_keys_and_uses_latest_route_after_weighted_appends() {
        let history = placements();
        let stationary = corpus(|key| history[3].route(key) == 0, 1);
        let moved_twice = corpus(
            |key| history.iter().map(|p| p.route(key)).eq([0, 2, 2, 4]),
            1,
        );
        let older_destination = corpus(
            |key| history.iter().map(|p| p.route(key)).eq([0, 2, 2, 2]),
            1,
        );
        let dir = Dir::new();
        let source = open(&dir, &[stationary[0], moved_twice[0], older_destination[0]]);
        let before = source.inventory_summary().unwrap();

        let result = select(&source, &history, 0, None, 64, 16).unwrap();
        let mut expected = [(moved_twice[0].0, 4), (older_destination[0].0, 2)];
        expected.sort_unstable();
        assert_eq!(
            result
                .entries
                .iter()
                .map(|(e, g)| (e.digest, *g))
                .collect::<Vec<_>>(),
            expected
        );
        assert!(
            result
                .entries
                .iter()
                .all(|(e, _)| e.kind == Kind::Cas && e.size == 4)
        );
        assert_eq!((result.scanned, result.pages, result.next), (3, 1, None));
        assert_eq!(source.inventory_summary().unwrap(), before);
        for (key, bytes) in [stationary[0], moved_twice[0], older_destination[0]] {
            assert_eq!(source.get(key, 4).unwrap().unwrap(), bytes);
        }

        // Group 2 did not exist in the original layout. It is nevertheless
        // a valid source for the key after its first move to that group.
        let intermediate = Dir::new();
        let source = open(&intermediate, &moved_twice);
        let result = select(&source, &history, 2, None, 1, 1).unwrap();
        assert_eq!(result.entries[0].1, 4);
    }

    #[test]
    fn candidate_budget_resumes_strictly_after_last_inspected_digest() {
        let history = placements();
        let candidates = corpus(
            |key| history[0].route(key) == 0 && history[3].route(key) != 0,
            129,
        );
        let dir = Dir::new();
        let source = open(&dir, &candidates);
        let mut cursor = None;
        for (start, count) in [(0, 64), (64, 64), (128, 1)] {
            let result = select(&source, &history, 0, cursor, 64, 16).unwrap();
            assert!(
                result
                    .entries
                    .iter()
                    .map(|(e, _)| e.digest)
                    .eq(candidates[start..start + count].iter().map(|(key, _)| *key))
            );
            assert_eq!((result.scanned, result.pages), (count, 1));
            cursor = result.next;
            assert_eq!(
                cursor,
                (start + count < 129).then_some(candidates[start + count - 1].0)
            );
        }
        assert_eq!(
            select(&source, &history, 0, Some(candidates[128].0), 1, 1)
                .unwrap()
                .next,
            None
        );
    }

    #[test]
    fn page_budget_counts_skipped_rows_and_can_advance_without_victims() {
        let history = placements();
        let stationary = corpus(|key| history[3].route(key) == 0, 257);
        let dir = Dir::new();
        let source = open(&dir, &stationary);

        let result = select(&source, &history, 0, None, 1, 2).unwrap();
        assert!(result.entries.is_empty());
        assert_eq!(
            (result.scanned, result.pages, result.next),
            (256, 2, Some(stationary[255].0))
        );

        // Cursor need not name an existing row. Prefixing the final digest
        // with a smaller last byte still resumes with the final row.
        let mut absent_cursor = stationary[256].0;
        let last = &mut absent_cursor[31];
        *last = last.checked_sub(1).unwrap();
        assert!(stationary[255].0 < absent_cursor && absent_cursor < stationary[256].0);
        let result = select(&source, &history, 0, Some(absent_cursor), 1, 1).unwrap();
        assert!(result.entries.is_empty());
        assert_eq!((result.scanned, result.pages, result.next), (1, 1, None));
    }

    #[test]
    fn refuses_unknown_source_assignment_and_unordered_history() {
        let history = placements();
        let dir = Dir::new();
        let candidates = corpus(|key| history.iter().all(|p| p.route(key) != 0), 1);
        let source = open(&dir, &candidates);

        assert_eq!(
            select(&source, &history, 0, None, 1, 1).unwrap_err().kind(),
            ErrorKind::InvalidData
        );
        for (history, group) in [
            (history.as_slice(), 4),
            (&history[..1], 0),
            (&history[1..], 0),
            (&[][..], 0),
        ] {
            assert_eq!(
                select(&source, history, group, None, 1, 1)
                    .unwrap_err()
                    .kind(),
                ErrorKind::InvalidInput
            );
        }

        let [base, first, _, third] = placements();
        assert_eq!(
            select(&source, &[base, first, third], 0, None, 1, 1)
                .unwrap_err()
                .kind(),
            ErrorKind::InvalidInput
        );
    }

    #[test]
    fn rejects_zero_and_excess_budgets() {
        let dir = Dir::new();
        let source = open(&dir, &[]);
        let history = placements();
        for (victims, pages) in [(0, 1), (65, 1), (1, 0), (1, 17)] {
            let error = select(&source, &history, 0, None, victims, pages).unwrap_err();
            assert_eq!(error.kind(), ErrorKind::InvalidInput);
        }
        let result = select(&source, &history, 0, None, 64, 16).unwrap();
        assert!(result.entries.is_empty());
        assert_eq!((result.scanned, result.pages, result.next), (0, 1, None));
    }
}
