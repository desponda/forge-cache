use crate::parse_hash;
use forge_service::store::{LARGE_OBJECT_LIMIT, OBJECT_LIMIT};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

#[derive(Debug, Eq, PartialEq)]
pub(super) struct Request<'a> {
    pub(super) file: &'a str,
    pub(super) generation: u64,
    pub(super) revision: i64,
    pub(super) op: Operation<'a>,
}

#[derive(Debug, Eq, PartialEq)]
pub(super) enum Operation<'a> {
    Enable,
    Protect,
    Cancel,
    Retire,
    Mark(Vec<([u8; 32], u64, i64)>),
    Sweep {
        port: u16,
        directory: &'a str,
        items: Vec<([u8; 32], u64)>,
    },
}

fn positive(text: &str, limit: u64, field: &str) -> Result<u64> {
    match text.parse::<u64>() {
        Ok(value) if value > 0 && value <= limit && value.to_string() == text => Ok(value),
        _ => Err(format!("expected canonical {field} from 1 through {limit}").into()),
    }
}

fn positive_revision(text: &str) -> Result<i64> {
    Ok(positive(text, i64::MAX as u64, "revision")? as i64)
}

fn unique_sorted<T>(items: &mut [T], digest: impl Fn(&T) -> &[u8; 32]) -> Result<()> {
    items.sort_unstable_by(|left, right| digest(left).cmp(digest(right)));
    if items
        .windows(2)
        .any(|pair| digest(&pair[0]) == digest(&pair[1]))
    {
        return Err("duplicate digest in turnover request".into());
    }
    Ok(())
}

fn group<const N: usize>(fields: &[String]) -> Result<&[[String; N]]> {
    let (items, rest) = fields.as_chunks::<N>();
    if !(1..=16).contains(&items.len()) || !rest.is_empty() {
        return Err(format!("expected one through 16 complete groups of {N} fields").into());
    }
    Ok(items)
}

/// Parse the arguments after the command name. Only mark and sweep
/// accept a variable number of trailing fields.
pub(super) fn parse(sweep: bool, args: &[String]) -> Result<Request<'_>> {
    parse_profile(sweep, false, args)
}

pub(super) fn parse_large(args: &[String]) -> Result<Request<'_>> {
    parse_profile(false, true, args)
}

pub(super) fn parse_large_sweep(args: &[String]) -> Result<Request<'_>> {
    parse_profile(true, true, args)
}

fn parse_profile(sweep: bool, large: bool, args: &[String]) -> Result<Request<'_>> {
    let (verb, args) = if sweep {
        ("sweep", args)
    } else {
        let (first, rest) = args.split_first().ok_or("missing turnover operation")?;
        (first.as_str(), rest)
    };
    let ([file, generation, revision], fields) = args
        .split_first_chunk::<3>()
        .ok_or("expected CONFIG GENERATION REVISION")?;
    if file.is_empty() {
        return Err("expected a configuration file".into());
    }
    let limit = if large {
        LARGE_OBJECT_LIMIT
    } else {
        OBJECT_LIMIT
    } as u64;
    let op = match (verb, fields) {
        ("enable", []) if !large => Operation::Enable,
        ("protect", []) => Operation::Protect,
        ("cancel", []) => Operation::Cancel,
        ("retire", []) => Operation::Retire,
        ("mark", fields) => {
            let triples = group::<3>(fields)?;
            let mut items = Vec::with_capacity(triples.len());
            for [hash, size, created] in triples {
                items.push((
                    parse_hash(hash)?,
                    positive(size, limit, "size")?,
                    positive_revision(created)?,
                ));
            }
            unique_sorted(&mut items, |item| &item.0)?;
            Operation::Mark(items)
        }
        ("sweep", [port, directory, fields @ ..]) if sweep && !directory.is_empty() => {
            let port = positive(port, u16::MAX as u64, "port")? as u16;
            let pairs = group::<2>(fields)?;
            let mut items = Vec::with_capacity(pairs.len());
            for [hash, size] in pairs {
                items.push((parse_hash(hash)?, positive(size, limit, "size")?));
            }
            unique_sorted(&mut items, |item| &item.0)?;
            Operation::Sweep {
                port,
                directory,
                items,
            }
        }
        _ => return Err("missing or invalid receipt maintenance arguments".into()),
    };
    Ok(Request {
        file,
        generation: positive(generation, u64::MAX, "generation")?,
        revision: positive_revision(revision)?,
        op,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn strings(values: &[&str]) -> Vec<String> {
        values.iter().map(|value| (*value).to_owned()).collect()
    }

    fn hash(byte: char) -> String {
        std::iter::repeat_n(byte, 64).collect()
    }

    #[test]
    fn parses_and_sorts_mark_receipts() {
        let args = strings(&[
            "mark",
            "quorum.conf",
            "7",
            "19",
            &hash('b'),
            "8",
            "15",
            &hash('a'),
            "9",
            "16",
        ]);
        let request = parse(false, &args).unwrap();
        assert_eq!(request.file, "quorum.conf");
        assert_eq!((request.generation, request.revision), (7, 19));
        let Operation::Mark(items) = request.op else {
            panic!("expected mark operation");
        };
        assert_eq!(items, vec![([0xaa; 32], 9, 16), ([0xbb; 32], 8, 15)]);
    }

    #[test]
    fn parses_and_sorts_sweep_pairs_with_borrowed_fields() {
        let args = strings(&[
            "quorum.conf",
            "4",
            "22",
            "19104",
            "/private/owner-4",
            &hash('f'),
            "3",
            &hash('1'),
            "2",
        ]);
        let request = parse(true, &args).unwrap();
        assert_eq!(request.file, "quorum.conf");
        assert_eq!((request.generation, request.revision), (4, 22));
        let Operation::Sweep {
            port,
            directory,
            items,
        } = request.op
        else {
            panic!("expected sweep operation");
        };
        assert_eq!((port, directory), (19104, "/private/owner-4"));
        assert_eq!(items, vec![([0x11; 32], 2), ([0xff; 32], 3)]);
    }

    #[test]
    fn parses_simple_turnover_verbs_and_rejects_unknown_or_wrong_arity() {
        for (verb, operation) in [
            ("enable", Operation::Enable),
            ("protect", Operation::Protect),
            ("cancel", Operation::Cancel),
            ("retire", Operation::Retire),
        ] {
            let args = strings(&[verb, "catalog", "2", "3"]);
            let parsed = parse(false, &args).unwrap();
            assert_eq!(parsed.op, operation);
            assert!(parse(false, &args[..3]).is_err());
            let extra = strings(&[verb, "catalog", "2", "3", "extra"]);
            assert!(parse(false, &extra).is_err());
        }
        assert!(parse(false, &strings(&["unknown", "c", "1", "1"])).is_err());
        assert!(parse(false, &[]).is_err());
    }

    #[test]
    fn protect_accepts_the_upper_bounds_without_a_grace_argument() {
        let args = strings(&[
            "protect",
            "catalog",
            "18446744073709551615",
            "9223372036854775807",
        ]);
        let parsed = parse(false, &args).unwrap();
        assert_eq!(
            parsed,
            Request {
                file: "catalog",
                generation: u64::MAX,
                revision: i64::MAX,
                op: Operation::Protect,
            }
        );
        assert!(parse(false, &strings(&["protect", "", "2", "3"])).is_err());
        assert!(parse(false, &strings(&["protect", "catalog", "2", "3", "0"])).is_err());
    }

    #[test]
    fn requires_nonempty_bounded_item_lists_and_rejects_duplicate_digests() {
        assert!(parse(false, &strings(&["mark", "c", "1", "1"])).is_err());
        assert!(parse(true, &strings(&["c", "1", "1", "7", "/owner"])).is_err());
        let duplicate_mark = strings(&[
            "mark",
            "c",
            "1",
            "1",
            &hash('a'),
            "2",
            "3",
            &hash('a'),
            "4",
            "5",
        ]);
        assert!(parse(false, &duplicate_mark).is_err());
        let duplicate_sweep = strings(&[
            "c",
            "1",
            "1",
            "7",
            "/owner",
            &hash('a'),
            "2",
            &hash('a'),
            "3",
        ]);
        assert!(parse(true, &duplicate_sweep).is_err());
    }

    #[test]
    fn rejects_noncanonical_numbers_bad_hashes_and_oversize_items() {
        for verb in ["enable", "protect"] {
            for generation in ["0", "01", "+1", "18446744073709551616"] {
                assert!(parse(false, &strings(&[verb, "c", generation, "1"])).is_err());
            }
            for revision in ["0", "01", "+1", "9223372036854775808"] {
                assert!(parse(false, &strings(&[verb, "c", "1", revision])).is_err());
            }
        }
        for created in ["0", "01", "+1", "9223372036854775808"] {
            let args = strings(&["mark", "c", "1", "1", &hash('a'), "1", created]);
            assert!(parse(false, &args).is_err());
        }
        for size in ["0", "01", "+1", "16777217", "18446744073709551616"] {
            let args = strings(&["mark", "c", "1", "1", &hash('a'), size, "3"]);
            assert!(parse(false, &args).is_err());
        }
        assert!(
            parse(
                true,
                &strings(&["c", "1", "1", "0", "/owner", &hash('a'), "1"])
            )
            .is_err()
        );
        assert!(
            parse(
                true,
                &strings(&["c", "1", "1", "01", "/owner", &hash('a'), "1"])
            )
            .is_err()
        );
        assert!(
            parse(
                true,
                &strings(&["c", "1", "1", "65536", "/owner", &hash('a'), "1"])
            )
            .is_err()
        );
        assert!(parse(true, &strings(&["c", "1", "1", "7", "", &hash('a'), "1"])).is_err());
        assert!(
            parse(
                false,
                &strings(&["mark", "c", "1", "1", &hash('A'), "1", "3"])
            )
            .is_err()
        );
        assert!(parse(false, &strings(&["mark", "c", "1", "1", "aa", "1", "3"])).is_err());
        let max_size = OBJECT_LIMIT.to_string();
        assert!(
            parse(
                false,
                &strings(&["mark", "c", "1", "1", &hash('a'), &max_size, "2"])
            )
            .is_ok()
        );
    }

    #[test]
    fn large_mark_accepts_small_and_large_receipts_at_their_exact_bounds() {
        let lower = OBJECT_LIMIT as u64;
        let upper = LARGE_OBJECT_LIMIT as u64;
        for size in [1, lower, lower + 1, upper] {
            let args = strings(&["mark", "c", "1", "2", &hash('a'), &size.to_string(), "3"]);
            assert_eq!(
                parse_large(&args).unwrap().op,
                Operation::Mark(vec![([0xaa; 32], size, 3)])
            );
            assert_eq!(parse(false, &args).is_ok(), size <= lower);
        }
        for size in ["0", "01", "+1", &(upper + 1).to_string()] {
            let args = strings(&["mark", "c", "1", "2", &hash('a'), size, "3"]);
            assert!(parse_large(&args).is_err(), "{size}");
        }
    }

    #[test]
    fn large_profile_has_no_enable_or_sweep_and_preserves_exact_arity() {
        for (verb, op) in [
            ("protect", Operation::Protect),
            ("cancel", Operation::Cancel),
            ("retire", Operation::Retire),
        ] {
            let mut args = strings(&[verb, "c", "1", "2"]);
            assert_eq!(parse_large(&args).unwrap().op, op);
            assert!(parse_large(&args[..3]).is_err());
            args.push("0".to_owned());
            assert!(parse_large(&args).is_err());
        }
        for args in [
            strings(&["enable", "c", "1", "2"]),
            strings(&["sweep", "c", "1", "2", "3", "/owner", &hash('a'), "4"]),
            strings(&["c", "1", "2", "3", "/owner", &hash('a'), "4"]),
            strings(&["mark", "c", "1", "2", &hash('a'), "1"]),
            strings(&["mark", "c", "1", "2", &hash('A'), "1", "3"]),
        ] {
            assert!(parse_large(&args).is_err(), "{args:?}");
        }
    }

    #[test]
    fn large_sweep_sorts_pairs_at_both_size_bounds() {
        let mut args = strings(&[
            "quorum.conf",
            "4",
            "22",
            "65535",
            "/private/owner-4",
            &hash('f'),
            "134217728",
            &hash('1'),
            "1",
        ]);
        assert_eq!(
            parse_large_sweep(&args).unwrap(),
            Request {
                file: "quorum.conf",
                generation: 4,
                revision: 22,
                op: Operation::Sweep {
                    port: 65535,
                    directory: "/private/owner-4",
                    items: vec![([0x11; 32], 1), ([0xff; 32], 134_217_728)],
                },
            }
        );
        assert!(parse(true, &args).is_err());
        args[6] = "16777216".into();
        assert_eq!(
            parse(true, &args).unwrap(),
            parse_large_sweep(&args).unwrap()
        );
        args[6] = "16777217".into();
        assert!(parse(true, &args).is_err());
        assert!(parse_large_sweep(&args).is_ok());
        args.insert(0, "sweep".into());
        assert!(parse_large(&args).is_err());
        assert!(parse_large_sweep(&args).is_err());
    }

    #[test]
    fn large_sweep_rejects_bad_fields_and_incomplete_or_duplicate_pairs() {
        let args = strings(&["c", "1", "2", "3", "/owner", &hash('a'), "1"]);
        assert!(parse_large_sweep(&args[..5]).is_err());
        assert!(parse_large_sweep(&args[..6]).is_err());
        for (index, invalid) in [
            (0, ""),
            (1, "0"),
            (2, "02"),
            (3, "0"),
            (3, "65536"),
            (4, ""),
            (5, "a"),
            (5, &hash('A')),
            (6, "0"),
            (6, "+1"),
            (6, "01"),
            (6, "134217729"),
        ] {
            let mut malformed = args.clone();
            malformed[index] = invalid.to_owned();
            assert!(parse_large_sweep(&malformed).is_err(), "{malformed:?}");
        }
        let mut duplicate = args;
        duplicate.extend([hash('a'), "2".into()]);
        assert!(parse_large_sweep(&duplicate).is_err());
    }

    #[test]
    fn bounds_mark_and_sweep_to_sixteen_items() {
        let mut mark = vec![
            "mark".to_owned(),
            "c".to_owned(),
            "1".to_owned(),
            "1".to_owned(),
        ];
        for byte in 0..16u8 {
            mark.push(format!("{byte:02x}{}", "00".repeat(31)));
            mark.extend(["1".to_owned(), "2".to_owned()]);
        }
        assert!(parse(false, &mark).is_ok());
        assert!(parse_large(&mark).is_ok());
        mark.extend(["ff".repeat(32), "1".to_owned(), "2".to_owned()]);
        assert!(parse(false, &mark).is_err());
        assert!(parse_large(&mark).is_err());

        let mut sweep = vec![
            "c".to_owned(),
            "1".to_owned(),
            "1".to_owned(),
            "7".to_owned(),
            "/owner".to_owned(),
        ];
        for byte in 0..16u8 {
            sweep.push(format!("{byte:02x}{}", "00".repeat(31)));
            sweep.push("1".to_owned());
        }
        assert!(parse(true, &sweep).is_ok());
        assert!(parse_large_sweep(&sweep).is_ok());
        sweep.extend(["ff".repeat(32), "1".to_owned()]);
        assert!(parse(true, &sweep).is_err());
        assert!(parse_large_sweep(&sweep).is_err());
    }
}
