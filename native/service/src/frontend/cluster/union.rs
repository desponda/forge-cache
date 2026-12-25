//! A bounded union of three independently observed CAS inventory pages.
use super::Frontend;
#[cfg(test)]
use crate::wire::forge::migration::v1::migration_client::MigrationClient;
use crate::wire::forge::migration::v1::{ListRequest, ListResponse};
use crate::{
    frontend::completion,
    migration::{LARGE_INVENTORY, LARGE_INVENTORY_VERSION, Profile},
};
use std::{error::Error, time::Duration};
use tokio::time::Instant;
use tonic::{Request, Status, metadata::MetadataValue};

#[cfg(test)]
mod live_tests;
mod observed;

type Result<T> = std::result::Result<T, Box<dyn Error>>;
type Key = [u8; 32];
pub(super) type Page = (Vec<(Key, u64)>, bool);
pub(super) const ROWS: usize = 128;
pub(super) type ObservedRow = (Key, u64, [Option<bool>; 3]);

#[derive(Debug)]
pub(super) struct Observation {
    pub rows: Vec<ObservedRow>,
    pub available: [bool; 3],
    /// Further rows may exist among the answering owners.
    pub more: bool,
}

/// One bounded diagnostic observation of the answering owners. An absent
/// owner supplies no presence evidence and does not constrain the cursor.
pub(super) async fn observed(
    peers: &[Frontend],
    after: Option<Key>,
    limit: usize,
    profile: Profile,
) -> Result<Observation> {
    let [a, b, c] = check_query(peers, limit)?;
    let until = Instant::now() + Duration::from_secs(2);
    let (a, b, c) = tokio::join!(
        observed::observe_peer(a, after, until, profile),
        observed::observe_peer(b, after, until, profile),
        observed::observe_peer(c, after, until, profile),
    );
    observed::merge_pages([a?, b?, c?], after, limit, profile)
}

/// Both selected survivors must answer under the caller's deadline. Keep the
/// third slot unknown and advance only through the shared merge frontier.
pub(super) async fn survivors(
    peers: [&Frontend; 2],
    after: Option<Key>,
    limit: usize,
) -> Result<Observation> {
    check_limit(limit)?;
    let [a, b] = peers;
    if a.replica.is_none() || b.replica.is_none() {
        return Err("survivor inventory requires pinned owner identities".into());
    }
    let request = request(after);
    let (a, b) = tokio::try_join!(
        fetch_once(a, request.clone(), Profile::Standard),
        fetch_once(b, request, Profile::Standard)
    )?;
    observed::merge_pages([Some(a), Some(b), None], after, limit, Profile::Standard)
}

/// Query the three pinned owners once each. Every call reads fresh store
/// revisions, so inserts at or before the returned cursor require a new pass.
pub(super) async fn page(peers: &[Frontend], after: Option<Key>, limit: usize) -> Result<Page> {
    collect(peers, after, limit, false, Profile::Standard).await
}

/// Scrub and live migration can re-read a contended owner at the same
/// exclusive cursor. No already-observed page or payload is replayed.
pub(super) async fn live_page(
    peers: &[Frontend],
    after: Option<Key>,
    limit: usize,
) -> Result<Page> {
    collect(peers, after, limit, true, Profile::Standard).await
}

/// Walk one page only after all three pinned owners confirm the selected profile.
pub(super) async fn live_profile_page(
    peers: &[Frontend],
    after: Option<Key>,
    limit: usize,
    profile: Profile,
) -> Result<Page> {
    match profile {
        Profile::Standard => live_page(peers, after, limit).await,
        Profile::Large => collect(peers, after, limit, true, profile).await,
    }
}

async fn collect(
    peers: &[Frontend],
    after: Option<Key>,
    limit: usize,
    live: bool,
    profile: Profile,
) -> Result<Page> {
    let [a, b, c] = check_query(peers, limit)?;
    let (a, b, c) = tokio::join!(
        fetch(a, after, live, profile),
        fetch(b, after, live, profile),
        fetch(c, after, live, profile)
    );
    merge([a?, b?, c?], after, limit, profile)
}

fn check_query(peers: &[Frontend], limit: usize) -> Result<&[Frontend; 3]> {
    let peers: &[Frontend; 3] = peers
        .try_into()
        .map_err(|_| "inventory union requires three owners")?;
    check_limit(limit)?;
    if peers.iter().any(|peer| peer.replica.is_none()) {
        return Err("inventory union requires pinned owner identities".into());
    }
    Ok(peers)
}

fn check_limit(limit: usize) -> Result<()> {
    if !(1..=ROWS).contains(&limit) {
        return Err("inventory union limit must be 1 through 128".into());
    }
    Ok(())
}

fn request(after: Option<Key>) -> ListRequest {
    ListRequest {
        after: after.map_or_else(Vec::new, |key| key.to_vec()),
    }
}

async fn fetch_once(
    peer: &Frontend,
    request: ListRequest,
    profile: Profile,
) -> std::result::Result<ListResponse, Status> {
    fn invalid() -> Status {
        Status::data_loss("invalid inventory profile or completion")
    }

    // The pinned channel checks the status envelope before tonic decodes it.
    let mut client =
        tonic::client::Grpc::new(peer.unary_channel()?).max_decoding_message_size(8192);
    client
        .ready()
        .await
        .map_err(|_| Status::unavailable("owner unavailable"))?;
    let mut request = Request::new(request);
    if matches!(profile, Profile::Large) {
        request.metadata_mut().insert(
            LARGE_INVENTORY,
            MetadataValue::from_static(LARGE_INVENTORY_VERSION),
        );
    }
    let reply = client
        .server_streaming(
            request,
            hyper::http::uri::PathAndQuery::from_static("/forge.migration.v1.Migration/ListCas"),
            tonic_prost::ProstCodec::default(),
        )
        .await?;
    if !profile.accepts(reply.metadata()) {
        return Err(invalid());
    }
    let mut body = completion::body(reply)?;
    let page = body
        .message()
        .await
        .map_err(|error| match profile {
            Profile::Standard => error,
            Profile::Large => invalid(),
        })?
        .ok_or_else(invalid)?;
    if body.message().await.map_err(|_| invalid())?.is_some()
        || completion::finish(&mut body)
            .await
            .map_err(|_| invalid())?
            .contains_key(LARGE_INVENTORY)
    {
        return Err(invalid());
    }
    Ok(page)
}

async fn fetch(
    peer: &Frontend,
    after: Option<Key>,
    live: bool,
    profile: Profile,
) -> Result<ListResponse> {
    let request = request(after);
    // Preserve the original per-owner deadline, including retries. Drop the
    // call and channel before yielding so sleep cannot hold a unary permit.
    Ok(tokio::time::timeout(Duration::from_secs(5), async {
        let mut retries = 0;
        loop {
            let result = fetch_once(peer, request.clone(), profile).await;
            match result {
                Err(error) if live && error.code() == tonic::Code::Unimplemented => {
                    return Err(Status::unimplemented(match profile {
                        Profile::Standard => "live growth requires inventory on every owner (FORGE_PREFILL_SOURCE=1)",
                        Profile::Large => "live growth requires inventory on every owner (FORGE_LARGE_INVENTORY=1)",
                    }));
                }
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
    .await??)
}

fn merge(
    pages: [ListResponse; 3],
    after: Option<Key>,
    limit: usize,
    profile: Profile,
) -> Result<Page> {
    let observation = observed::merge_pages(pages.map(Some), after, limit, profile)?;
    let rows = observation
        .rows
        .into_iter()
        .map(|(key, size, _)| (key, size))
        .collect();
    Ok((rows, observation.more))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wire::forge::migration::v1::Entry;
    use forge_service::store::OBJECT_LIMIT;

    fn merge(pages: [ListResponse; 3], after: Option<Key>, limit: usize) -> Result<Page> {
        super::merge(pages, after, limit, Profile::Standard)
    }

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

#[cfg(test)]
mod completion_tests;
