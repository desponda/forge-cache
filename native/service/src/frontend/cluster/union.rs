//! A bounded union of three independently observed CAS inventory pages.
use super::Frontend;
use crate::wire::forge::migration::v1::{
    ListRequest, ListResponse, migration_client::MigrationClient,
};
use forge_service::store::OBJECT_LIMIT;
use std::{collections::BTreeMap, error::Error, time::Duration};

#[cfg(test)]
mod live_tests;

type Result<T> = std::result::Result<T, Box<dyn Error>>;
type Key = [u8; 32];
type Page = (Vec<(Key, u64)>, bool);
const ROWS: usize = 128;

/// Query the three pinned owners once each. Every call reads fresh store
/// revisions, so inserts at or before the returned cursor require a new pass.
pub(super) async fn page(peers: &[Frontend], after: Option<Key>, limit: usize) -> Result<Page> {
    collect(peers, after, limit, false).await
}

/// Moving writes are already staged before reaching the source. A live
/// walk can re-read just the contended owner at the same exclusive cursor.
pub(super) async fn live_page(
    peers: &[Frontend],
    after: Option<Key>,
    limit: usize,
) -> Result<Page> {
    collect(peers, after, limit, true).await
}

async fn collect(peers: &[Frontend], after: Option<Key>, limit: usize, live: bool) -> Result<Page> {
    let [a, b, c] = peers else {
        return Err("inventory union requires three owners".into());
    };
    if !(1..=ROWS).contains(&limit) {
        return Err("inventory union limit must be 1 through 128".into());
    }
    if peers.iter().any(|peer| peer.replica.is_none()) {
        return Err("inventory union requires pinned owner identities".into());
    }
    let (a, b, c) = tokio::join!(
        fetch(a, after, live),
        fetch(b, after, live),
        fetch(c, after, live)
    );
    merge([a?, b?, c?], after, limit)
}

async fn fetch(peer: &Frontend, after: Option<Key>, live: bool) -> Result<ListResponse> {
    let request = ListRequest {
        after: after.map_or_else(Vec::new, |key| key.to_vec()),
    };
    // Preserve the original per-owner deadline, including retries. Drop the
    // call and channel before yielding so sleep cannot hold a unary permit.
    Ok(tokio::time::timeout(Duration::from_secs(5), async {
        let mut retries = 0;
        loop {
            let result = MigrationClient::new(peer.unary_channel()?)
                .max_decoding_message_size(8192)
                .list_cas(request.clone())
                .await;
            match result {
                Err(error)
                    if live
                        && retries < 15
                        && error.code() == tonic::Code::Unavailable
                        && error.message() == crate::migration::STORE_BUSY =>
                {
                    let delay = 25 << retries.min(2);
                    retries += 1;
                    tokio::time::sleep(Duration::from_millis(delay)).await;
                }
                other => return other,
            }
        }
    })
    .await??
    .into_inner())
}

fn merge(pages: [ListResponse; 3], after: Option<Key>, limit: usize) -> Result<Page> {
    let mut entries = BTreeMap::new();
    let mut fence: Option<Key> = None;
    for page in pages {
        if page.entries.len() > ROWS || (page.more && page.entries.len() != ROWS) {
            return Err("invalid migration page length".into());
        }
        let mut previous = after;
        for entry in page.entries {
            let key: Key = entry
                .digest
                .try_into()
                .map_err(|_| "invalid migration digest")?;
            if previous.is_some_and(|prev| prev >= key)
                || !(1..=OBJECT_LIMIT as u64).contains(&entry.size)
            {
                return Err("invalid migration entry".into());
            }
            if entries
                .insert(key, entry.size)
                .is_some_and(|size| size != entry.size)
            {
                return Err("conflicting inventory sizes for one digest".into());
            }
            previous = Some(key);
        }
        if page.more {
            let last = previous.expect("unfinished page contains 128 entries");
            if last == [u8::MAX; 32] {
                return Err("invalid migration continuation".into());
            }
            // Any unseen key on this owner sorts after its last visible key.
            // Do not advance past the earliest such boundary across all owners.
            fence = Some(fence.map_or(last, |end| end.min(last)));
        }
    }
    let more = fence.is_some() || entries.len() > limit;
    let page = entries
        .into_iter()
        .take_while(|&(key, _)| fence.is_none_or(|end| key <= end))
        .take(limit)
        .collect();
    Ok((page, more))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wire::forge::migration::v1::Entry;

    fn key(number: u16) -> Key {
        let mut key = [0; 32];
        key[..2].copy_from_slice(&number.to_be_bytes());
        key
    }

    fn row(number: u16) -> Entry {
        Entry {
            digest: key(number).to_vec(),
            size: u64::from(number) + 1,
        }
    }

    fn source(numbers: impl IntoIterator<Item = u16>, more: bool) -> ListResponse {
        ListResponse {
            entries: numbers.into_iter().map(row).collect(),
            more,
        }
    }

    #[test]
    fn mixed_pages_do_not_skip_hidden_interleaved_keys() {
        let (page, more) = merge(
            [
                source([0, 700], false),
                source(200..328, true),
                source(1..129, true),
            ],
            None,
            ROWS,
        )
        .unwrap();
        assert_eq!(page.len(), 128);
        assert_eq!(page.last(), Some(&(key(127), 128)));
        assert!(more);
        let (page, more) = merge(
            [
                source([700], false),
                source(200..328, true),
                source([128, 129], false),
            ],
            Some(key(127)),
            ROWS,
        )
        .unwrap();
        assert_eq!(page.first(), Some(&(key(128), 129)));
        assert_eq!(page[1], (key(129), 130));
        assert_eq!(page.last(), Some(&(key(325), 326)));
        assert!(more);
    }

    #[test]
    fn inventory_union_matches_a_full_sorted_oracle_across_cursors() {
        let owners: [Vec<u16>; 3] = [
            (0..579).filter(|n| n % 3 == 0 || *n < 140).collect(),
            (0..579).filter(|n| n % 5 < 2 && *n > 90).collect(),
            (0..579).filter(|n| n % 7 < 4 && *n > 200).collect(),
        ];
        let mut expected: Vec<_> = owners.iter().flatten().copied().collect();
        expected.sort_unstable();
        expected.dedup();
        let expected: Vec<_> = expected
            .into_iter()
            .map(|n| (key(n), u64::from(n) + 1))
            .collect();

        for limit in [1, 2, 31, 127, 128] {
            let mut after = None;
            let mut checked = 0;
            loop {
                let pages = std::array::from_fn(|i| {
                    let start =
                        owners[i].partition_point(|&n| after.is_some_and(|end| key(n) <= end));
                    let rows = &owners[i][start..];
                    source(rows.iter().copied().take(128), rows.len() > 128)
                });
                let (page, more) = merge(pages, after, limit).unwrap();
                assert!(page.len() <= limit);
                assert!(!page.is_empty());
                assert_eq!(page.as_slice(), &expected[checked..checked + page.len()]);
                checked += page.len();
                assert_eq!(more, checked != expected.len());
                if !more {
                    break;
                }
                after = page.last().map(|&(key, _)| key);
            }
        }
    }

    #[test]
    fn empty_and_exactly_full_exhausted_pages_finish() {
        assert_eq!(
            merge(std::array::from_fn(|_| source([], false)), None, ROWS).unwrap(),
            (vec![], false)
        );
        let (page, more) =
            merge(std::array::from_fn(|_| source(0..128, false)), None, ROWS).unwrap();
        assert_eq!(page.len(), ROWS);
        assert!(!more);
    }

    #[test]
    fn rejects_malformed_pages_even_after_the_output_limit() {
        let mut short_digest = source([20, 21], false);
        short_digest.entries[1].digest.pop();
        let mut bad_size = source([20, 21], false);
        bad_size.entries[1].size = OBJECT_LIMIT as u64 + 1;
        let mut empty_size = source([20, 21], false);
        empty_size.entries[1].size = 0;
        let mut impossible_more = source(2..130, true);
        impossible_more.entries[127].digest = vec![u8::MAX; 32];

        for invalid in [
            source([], true),
            source([20], true),
            source(0..129, false),
            source([20, 19], false),
            source([20, 20], false),
            source([1], false),
            short_digest,
            bad_size,
            empty_size,
            impossible_more,
        ] {
            assert!(
                merge(
                    [source([2], false), source([], false), invalid],
                    Some(key(1)),
                    1
                )
                .is_err()
            );
        }

        let mut conflict = source([1000], false);
        conflict.entries[0].size += 1;
        let error = merge(
            [source(1..129, true), source([1000], false), conflict],
            None,
            1,
        )
        .unwrap_err();
        assert!(error.to_string().contains("conflicting inventory sizes"));
    }
}
