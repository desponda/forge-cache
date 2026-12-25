//! Canonical request targets for the local inventory dashboard.
use hyper::StatusCode;
use std::str::FromStr;

const BAD: StatusCode = StatusCode::BAD_REQUEST;
const MAX_PATH: usize = "/api/capacity".len();
// The longest form is group=<20 digits>&after=<64 hex digits>.
const MAX_QUERY: usize = "group=".len() + 20 + "&after=".len() + 64;

#[derive(Debug, PartialEq, Eq)]
pub(super) enum View {
    Cas(usize, Option<[u8; 32]>),
    Hot(Option<([u8; 32], u64)>),
    Actions(Option<([u8; 32], u64)>),
    Capacity,
    Lookup([u8; 32]),
}

enum Page {
    Cas,
    Hot,
    Actions,
    Capacity,
    Lookup,
}

impl super::Dashboard {
    pub(in crate::frontend) fn accepts_path(path: &str) -> bool {
        page(path).is_some()
    }
}

fn page(path: &str) -> Option<(Page, bool)> {
    Some(match path {
        "/" => (Page::Cas, false),
        "/api/cluster" => (Page::Cas, true),
        "/hot" => (Page::Hot, false),
        "/api/hot" => (Page::Hot, true),
        "/actions" => (Page::Actions, false),
        "/api/actions" => (Page::Actions, true),
        "/capacity" => (Page::Capacity, false),
        "/api/capacity" => (Page::Capacity, true),
        "/lookup" => (Page::Lookup, false),
        "/api/lookup" => (Page::Lookup, true),
        _ => return None,
    })
}

pub(super) fn parse(target: &str) -> Result<(View, bool), StatusCode> {
    // A known path has its query separator in this prefix. Unknown paths
    // still return 404 without scanning their suffix or parsing parameters.
    let (path, query) = match target
        .bytes()
        .take(MAX_PATH + 1)
        .position(|byte| byte == b'?')
    {
        Some(i) => (&target[..i], Some(&target[i + 1..])),
        None => (target, None),
    };
    let (page, json) = page(path).ok_or(StatusCode::NOT_FOUND)?;

    let (mut group, mut after, mut lookup) = (None, None, None);
    if let Some(query) = query {
        if query.is_empty() || query.len() > MAX_QUERY {
            return Err(BAD);
        }
        for parameter in query.split('&') {
            let (name, value) = parameter.split_once('=').ok_or(BAD)?;
            match name {
                "group" if group.is_none() && matches!(page, Page::Cas) => {
                    group = Some(decimal(value)?);
                }
                "after"
                    if after.is_none() && matches!(page, Page::Cas | Page::Hot | Page::Actions) =>
                {
                    after = Some(value);
                }
                "hash" if lookup.is_none() && matches!(page, Page::Lookup) => {
                    lookup = Some(hash(value)?);
                }
                _ => return Err(BAD),
            }
        }
    }

    let view = match page {
        Page::Cas => View::Cas(group.unwrap_or(0), after.map(hash).transpose()?),
        Page::Hot => View::Hot(after.map(sized_cursor).transpose()?),
        Page::Actions => View::Actions(after.map(sized_cursor).transpose()?),
        Page::Capacity => View::Capacity,
        Page::Lookup => View::Lookup(lookup.ok_or(BAD)?),
    };
    Ok((view, json))
}

fn decimal<T: FromStr>(value: &str) -> Result<T, StatusCode> {
    if value.is_empty()
        || (value.len() > 1 && value.starts_with('0'))
        || !value.bytes().all(|byte| byte.is_ascii_digit())
    {
        return Err(BAD);
    }
    value.parse().map_err(|_| BAD)
}

fn hash(value: &str) -> Result<[u8; 32], StatusCode> {
    crate::parse_hash(value).map_err(|_| BAD)
}

fn sized_cursor(value: &str) -> Result<([u8; 32], u64), StatusCode> {
    let (digest, size) = value.split_once('-').ok_or(BAD)?;
    Ok((hash(digest)?, decimal(size)?))
}

#[cfg(test)]
mod tests {
    use super::*;

    const HASH: &str = "afafafafafafafafafafafafafafafafafafafafafafafafafafafafafafafaf";

    #[test]
    fn lookup_requires_one_canonical_hash_including_sentinel_values() {
        for (path, api) in [("/lookup", false), ("/api/lookup", true)] {
            for (wire, key) in [
                (HASH.to_owned(), [0xaf; 32]),
                ("0".repeat(64), [0; 32]),
                ("f".repeat(64), [0xff; 32]),
            ] {
                assert_eq!(
                    parse(&format!("{path}?hash={wire}")),
                    Ok((View::Lookup(key), api))
                );
            }

            assert_eq!(parse(path), Err(BAD));
            for query in [
                String::new(),
                "hash".into(),
                "hash=".into(),
                format!("hash={}", &HASH[..63]),
                format!("hash={HASH}0"),
                format!("hash={}", HASH.to_ascii_uppercase()),
                format!("hash=g{}", &HASH[1..]),
                format!("hash=%61{}", &HASH[1..]),
                format!("Hash={HASH}"),
                format!("ha%73h={HASH}"),
                format!("hash={HASH}&hash={HASH}"),
                format!("hash={HASH}&hash="),
                format!("hash={HASH}&after=a"),
                format!("after={HASH}"),
                format!("hash={HASH}&group=0"),
                format!("hash={HASH}&size=1"),
                format!("hash={HASH}&"),
            ] {
                assert_eq!(parse(&format!("{path}?{query}")), Err(BAD), "{query}");
            }
        }
        for path in ["/", "/api/cluster", "/hot", "/api/actions"] {
            assert_eq!(parse(&format!("{path}?hash={HASH}")), Err(BAD));
        }
    }

    #[test]
    fn inventory_query_defaults_and_output_formats() {
        for (path, expected) in [
            ("/", (View::Cas(0, None), false)),
            ("/api/cluster", (View::Cas(0, None), true)),
            ("/hot", (View::Hot(None), false)),
            ("/api/hot", (View::Hot(None), true)),
            ("/actions", (View::Actions(None), false)),
            ("/api/actions", (View::Actions(None), true)),
        ] {
            assert_eq!(parse(path), Ok(expected), "{path}");
        }
    }

    #[test]
    fn inventory_query_preserves_both_parts_of_a_sized_cursor() {
        let hash = [0xaf; 32];
        assert_eq!(
            parse(&format!("/?after={HASH}")),
            Ok((View::Cas(0, Some(hash)), false))
        );
        for query in [
            format!("group=3&after={HASH}"),
            format!("after={HASH}&group=3"),
        ] {
            assert_eq!(
                parse(&format!("/api/cluster?{query}")),
                Ok((View::Cas(3, Some(hash)), true))
            );
        }
        assert_eq!(
            parse(&format!("/?group={}", usize::MAX)),
            Ok((View::Cas(usize::MAX, None), false))
        );
        assert_eq!(
            parse(&format!("/hot?after={HASH}-0")),
            Ok((View::Hot(Some((hash, 0))), false))
        );
        assert_eq!(
            parse(&format!("/api/actions?after={HASH}-{}", u64::MAX)),
            Ok((View::Actions(Some((hash, u64::MAX))), true)),
        );
    }

    #[test]
    fn inventory_query_rejects_bad_queries_on_known_paths() {
        for target in [
            "/?",
            "/?group",
            "/?group=",
            "/?group=00",
            "/?group=+1",
            "/?group=-1",
            "/?group=18446744073709551616",
            "/?group=1&group=1",
            "/?group=1&",
            "/?&group=1",
            "/?group=1&&after=",
            "/?group=１",
            "/?group=1#",
            "/?group=1=2",
            "/?Group=1",
            "/?gr%6fup=1",
            "/?group=%31",
            "/?limit=1",
            "/hot?group=0",
            "/api/actions?group=0",
            "/api/actions?after=",
            "/api/cluster?after=abc",
        ] {
            assert_eq!(parse(target), Err(BAD), "{target}");
        }
        for target in [
            format!("/?after={}", HASH.to_ascii_uppercase()),
            format!("/?after={HASH}a"),
            format!("/?after={HASH}-1"),
            format!("/?after={HASH}&after={HASH}"),
            format!("/api/hot?after={HASH}"),
            format!("/api/hot?after={HASH}-"),
            format!("/api/hot?after={HASH}-00"),
            format!("/actions?after={HASH}--1"),
            format!("/actions?after={HASH}-+1"),
            format!("/actions?after={HASH}-1-2"),
            format!("/api/actions?after={HASH}-18446744073709551616"),
            format!("/?{}", "a".repeat(MAX_QUERY + 1)),
        ] {
            assert_eq!(parse(&target), Err(BAD), "{target}");
        }
    }

    #[test]
    fn inventory_query_rejects_alias_paths_without_parsing_their_parameters() {
        for target in [
            "",
            "*",
            "//",
            "/hot/",
            "/cluster",
            "/api/cluster/",
            "/lookup/",
            "/api/%6cookup?hash=abc",
            "/%68ot",
            "/unknown?bad",
            "/ᴍissing?after=",
        ] {
            assert_eq!(parse(target), Err(StatusCode::NOT_FOUND), "{target}");
        }
    }
}
