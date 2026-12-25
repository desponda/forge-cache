//! Merge independently observed pages without treating a failed RPC as absence.

use super::{
    Frontend, Key, ListRequest, ListResponse, Observation, ROWS, Result, check_limit, fetch_once,
    request,
};
use crate::{
    frontend::completion,
    migration::{LARGE_INVENTORY, LARGE_INVENTORY_VERSION, Profile},
};
use hyper::body::Body as _;
use std::{collections::BTreeMap, error::Error};
use tokio::time::{Instant, timeout_at};
use tonic::{Code, Request, Status};
use tower::ServiceExt as _;

pub(super) async fn observe_peer(
    peer: &Frontend,
    after: Option<Key>,
    until: Instant,
    profile: Profile,
) -> std::result::Result<Option<ListResponse>, Status> {
    let result = timeout_at(until, async {
        let request = request(after);
        match profile {
            Profile::Standard => fetch_once(peer, request).await,
            Profile::Large => large_page(peer, request).await,
        }
    })
    .await;
    match result {
        Ok(Ok(page)) => Ok(Some(page)),
        Ok(Err(error)) if !unavailable(&error) => Err(error),
        Ok(Err(_)) | Err(_) => Ok(None),
    }
}

async fn large_page(
    peer: &Frontend,
    request: ListRequest,
) -> std::result::Result<ListResponse, Status> {
    fn invalid() -> Status {
        Status::data_loss("invalid large inventory profile or completion")
    }

    // A trailers-only refusal has no positive profile evidence. Keep its
    // status, but never turn contradictory initial headers into absence.
    let channel =
        peer.unary_channel()?
            .map_response(|reply: hyper::Response<tonic::body::Body>| {
                let statuses = reply.headers().get_all("grpc-status");
                let mut statuses = statuses.iter();
                if statuses.next().is_some()
                    && (!reply.body().is_end_stream() || statuses.next().is_some())
                {
                    invalid().into_http()
                } else {
                    reply
                }
            });
    let mut client = tonic::client::Grpc::new(channel).max_decoding_message_size(8192);
    client
        .ready()
        .await
        .map_err(|_| Status::unavailable("owner unavailable"))?;
    let mut request = Request::new(request);
    request.metadata_mut().insert(
        LARGE_INVENTORY,
        tonic::metadata::MetadataValue::from_static(LARGE_INVENTORY_VERSION),
    );
    let reply = client
        .server_streaming(
            request,
            hyper::http::uri::PathAndQuery::from_static("/forge.migration.v1.Migration/ListCas"),
            tonic_prost::ProstCodec::default(),
        )
        .await?;
    if !Profile::Large.accepts(reply.metadata()) {
        return Err(invalid());
    }
    let mut body = completion::body(reply)?;
    let page = body
        .message()
        .await
        .map_err(|_| invalid())?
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

fn unavailable(error: &Status) -> bool {
    match error.code() {
        Code::Unavailable => error.message() != crate::incoming::WRONG_MEMBER,
        Code::DeadlineExceeded => true,
        Code::Unknown | Code::Cancelled => error.source().is_some(),
        // ResourceExhausted can also be a decoder rejecting an oversized
        // reply. Only the known local and server admission errors are busy.
        Code::ResourceExhausted => matches!(
            error.message(),
            "owner unary queue full" | "inventory busy" | "storage busy" | "RPC capacity exhausted"
        ),
        _ => false,
    }
}

pub(super) fn merge_pages(
    pages: [Option<ListResponse>; 3],
    after: Option<Key>,
    limit: usize,
    profile: Profile,
) -> Result<Observation> {
    check_limit(limit)?;
    let object_limit = profile.object_limit();
    let available = pages.each_ref().map(Option::is_some);
    if !available.contains(&true) {
        return Err("no owner inventory available".into());
    }
    let mut entries = BTreeMap::new();
    let mut fence: Option<Key> = None;
    for (slot, page) in pages.into_iter().enumerate() {
        let Some(page) = page else { continue };
        if page.entries.len() > ROWS || (page.more && page.entries.len() != ROWS) {
            return Err("invalid migration page length".into());
        }
        let mut previous = after;
        for entry in page.entries {
            let key: Key = entry
                .digest
                .try_into()
                .map_err(|_| "invalid migration digest")?;
            if previous.is_some_and(|prev| prev >= key) || !(1..=object_limit).contains(&entry.size)
            {
                return Err("invalid migration entry".into());
            }
            let (size, present) = entries.entry(key).or_insert((entry.size, [false; 3]));
            if *size != entry.size {
                return Err("conflicting inventory sizes for one digest".into());
            }
            present[slot] = true;
            previous = Some(key);
        }
        if page.more {
            let last = previous.expect("unfinished page contains 128 entries");
            if last == [u8::MAX; 32] {
                return Err("invalid migration continuation".into());
            }
            // Every answering owner's presence is known only up to this
            // minimum frontier. An exhausted page covers the full suffix.
            fence = Some(fence.map_or(last, |end| end.min(last)));
        }
    }
    let more = fence.is_some() || entries.len() > limit;
    let rows = entries
        .into_iter()
        .take_while(|&(key, _)| fence.is_none_or(|end| key <= end))
        .take(limit)
        .map(|(key, (size, present))| {
            (
                key,
                size,
                std::array::from_fn(|i| available[i].then_some(present[i])),
            )
        })
        .collect();
    Ok(Observation {
        rows,
        available,
        more,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wire::forge::migration::v1::Entry;

    fn standard_pages(
        pages: [Option<ListResponse>; 3],
        after: Option<Key>,
        limit: usize,
    ) -> Result<Observation> {
        merge_pages(pages, after, limit, Profile::Standard)
    }

    fn key(number: u16) -> Key {
        let mut key = [0; 32];
        key[..2].copy_from_slice(&number.to_be_bytes());
        key
    }

    fn source(rows: &[u16], more: bool) -> ListResponse {
        ListResponse {
            entries: rows
                .iter()
                .map(|&n| Entry {
                    digest: key(n).to_vec(),
                    size: u64::from(n) + 1,
                })
                .collect(),
            more,
        }
    }

    #[test]
    fn observed_empty_page_is_evidence_but_all_unavailable_is_an_error() {
        assert!(standard_pages([None, None, None], None, 32).is_err());
        let empty = standard_pages([None, Some(source(&[], false)), None], None, 32).unwrap();
        assert!(empty.rows.is_empty());
        assert_eq!(empty.available, [false, true, false]);
        assert!(!empty.more);
        let row = standard_pages(
            [None, Some(source(&[], false)), Some(source(&[9], false))],
            None,
            32,
        )
        .unwrap();
        assert_eq!(row.rows, [(key(9), 10, [None, Some(false), Some(true)])]);
        assert!(!row.more);
    }

    #[test]
    fn ordinary_merge_still_refuses_any_entry_above_16_mib() {
        let mut answer = source(&[3], false);
        answer.entries[0].size = (16 << 20) + 1;
        assert!(
            super::super::merge(
                [answer.clone(), source(&[], false), source(&[], false)],
                None,
                32
            )
            .is_err()
        );
        assert!(standard_pages([None, Some(answer), None], None, 32).is_err());
    }

    #[test]
    fn observed_continuation_matches_the_answering_owners_with_irregular_holes() {
        let owners: [Vec<u16>; 3] = [
            (0..590).filter(|n| n % 3 == 0 || *n < 140).collect(),
            (0..590).filter(|n| n % 5 < 2 && *n > 90).collect(),
            (0..590).filter(|n| n % 7 < 4 && *n > 200).collect(),
        ];
        for mask in 1..8 {
            let available: [bool; 3] = std::array::from_fn(|index| mask & (1 << index) != 0);
            let expected: Vec<_> = (0..590)
                .filter_map(|n| {
                    let present =
                        std::array::from_fn(|i| available[i].then(|| owners[i].contains(&n)));
                    present
                        .contains(&Some(true))
                        .then_some((key(n), u64::from(n) + 1, present))
                })
                .collect();
            for limit in [1, 17, 32, ROWS] {
                let mut after = None;
                let mut at = 0;
                while at < expected.len() {
                    let pages = std::array::from_fn(|i| {
                        available[i].then(|| {
                            let first = owners[i]
                                .partition_point(|&n| after.is_some_and(|last| key(n) <= last));
                            let rest = &owners[i][first..];
                            source(&rest[..rest.len().min(ROWS)], rest.len() > ROWS)
                        })
                    });
                    let page = standard_pages(pages, after, limit).unwrap();
                    assert_eq!(page.available, available);
                    assert!((1..=limit).contains(&page.rows.len()));
                    assert_eq!(page.rows, expected[at..at + page.rows.len()]);
                    at += page.rows.len();
                    assert_eq!(page.more, at < expected.len());
                    after = page.rows.last().map(|row| row.0);
                }
            }
        }
    }

    #[test]
    fn observed_rejects_bad_lengths_cursors_and_conflicts_beyond_the_returned_rows() {
        let full = (2..130).collect::<Vec<_>>();
        let mut wrong_size = source(&[140], false);
        wrong_size.entries[0].size += 1;
        assert!(
            standard_pages(
                [Some(source(&[2, 140], false)), None, Some(wrong_size)],
                Some(key(1)),
                1
            )
            .unwrap_err()
            .to_string()
            .contains("conflicting inventory sizes")
        );
        for malformed in [
            source(&[3], true),
            source(&[7, 6], false),
            source(&[1], false),
        ] {
            assert!(
                standard_pages(
                    [Some(source(&full, true)), None, Some(malformed)],
                    Some(key(1)),
                    1
                )
                .is_err()
            );
        }
        for limit in [0, ROWS + 1] {
            assert!(standard_pages([None, Some(source(&[], false)), None], None, limit).is_err());
        }
    }

    #[test]
    fn observed_distinguishes_busy_or_disconnected_from_protocol_errors() {
        let mut transport = Status::unknown("transport error");
        transport.set_source(std::sync::Arc::new(std::io::Error::from(
            std::io::ErrorKind::ConnectionRefused,
        )));
        for error in [
            transport,
            Status::unavailable("store busy"),
            Status::deadline_exceeded("late"),
            Status::resource_exhausted("inventory busy"),
        ] {
            assert!(unavailable(&error));
        }
        for error in [
            Status::unavailable(crate::incoming::WRONG_MEMBER),
            Status::unimplemented("inventory disabled"),
            Status::data_loss("damaged index"),
            Status::out_of_range("oversized frame"),
            Status::resource_exhausted("decompression limit"),
            Status::unknown("unknown wire status"),
        ] {
            assert!(!unavailable(&error));
        }
    }
}
