use super::*;
use crate::frontend::cluster::catalog::record;
use prost::Message;
use tonic::Code;

const CLUSTER: u64 = 19;
const VOTER: u64 = 71;
const GUARD: i64 = 18;
const REVISION: i64 = 27;

fn key(index: u64) -> Vec<u8> {
    // Use the writer's key format as an independent source of valid keys.
    record::object_key([9; 32], index)
}

fn entry(index: u64) -> Entry {
    let key = key(index);
    let value = record::seal(&key, &[15; 32]);
    Entry {
        key,
        created: 11,
        revision: 22,
        version: 2,
        value,
        lease: 0,
    }
}

fn response(start: u64, rows: usize, count: i64, more: bool) -> TxnReply {
    TxnReply {
        header: Some(Header {
            cluster: CLUSTER,
            member: VOTER,
            revision: REVISION,
            term: 4,
        }),
        applied: true,
        responses: vec![Reply {
            op: Some(ResponseOp::Read(Read {
                rows: (start..start + rows as u64).map(entry).collect(),
                count,
                more,
            })),
        }],
    }
}

fn read(reply: &mut TxnReply) -> &mut Read {
    let Some(ResponseOp::Read(read)) = &mut reply.responses[0].op else {
        panic!("expected a range fixture response");
    };
    read
}

fn validate_page(cursor: Option<&[u8]>, reply: TxnReply) -> Result<(Vec<Entry>, bool), Status> {
    validate(CLUSTER, VOTER, GUARD, cursor, reply, Collection::Receipts)
}

#[test]
fn configuration_guard_and_exclusive_sorted_linearizable_range_are_exact() {
    let last = key(63);
    for (cursor, start) in [
        (None, b"/forge/v1/b/".to_vec()),
        (Some(last.as_slice()), [&last[..], b"\0"].concat()),
    ] {
        let txn = request(GUARD, cursor, Collection::Receipts).unwrap();
        assert_eq!(txn.conditions.len(), 1);
        assert_eq!(
            txn.conditions[0].encode_to_vec(),
            b"\x10\x02\x1a\x10/forge/v1/config\x30\x12"
        );
        let [op] = txn.ops.as_slice() else {
            panic!("expected exactly one operation");
        };
        let Some(RequestOp::Get(range)) = &op.op else {
            panic!("expected a read-only operation");
        };
        let mut expected = vec![0x0a, start.len() as u8];
        expected.extend(start);
        // Only key, range_end, limit and ASCEND may be sent. In particular
        // revision and serializable (tags 4 and 7) remain omitted.
        expected.extend_from_slice(b"\x12\x0c/forge/v1/b0\x18\x40\x28\x01");
        assert_eq!(range.encode_to_vec(), expected);
    }
}

#[test]
fn refuses_bad_guard_and_only_accepts_complete_receipt_cursors() {
    for revision in [i64::MIN, -1, 0] {
        assert_eq!(
            request(revision, None, Collection::Receipts)
                .unwrap_err()
                .code(),
            Code::InvalidArgument
        );
    }
    let k = key(0);
    let too_long = [&k[..], b"\0"].concat();
    let action = record::action_key([9; 32], 0);
    for bad in [
        b"".as_slice(),
        b"/forge/v1/b/",
        &k[..k.len() - 1],
        &too_long,
        &action,
        b"/forge/v1/b0",
    ] {
        assert_eq!(
            request(GUARD, Some(bad), Collection::Receipts)
                .unwrap_err()
                .code(),
            Code::InvalidArgument
        );
    }
    // The highest valid key still yields a lower bound strictly below end.
    let last = record::object_key([255; 32], u64::MAX);
    assert!(request(GUARD, Some(&last), Collection::Receipts).is_ok());
}

#[test]
fn accepts_etcd_range_total_and_exactly_full_terminal_page() {
    for (rows, count, more) in [
        (0, 0, false),
        (2, 2, false),
        (64, 64, false),
        (64, 89, true),
    ] {
        let (found, has_more) = validate_page(None, response(0, rows, count, more)).unwrap();
        assert_eq!(found.len(), rows);
        assert_eq!(has_more, more);
    }
    let cursor = key(63);
    let (rows, more) = validate_page(Some(&cursor), response(64, 25, 25, false)).unwrap();
    assert!(!more);
    assert_eq!(rows.first().unwrap().key, key(64));
    assert_eq!(rows.last().unwrap().key, key(88));
}

#[test]
fn rejects_false_progress_and_gaps_revealed_by_total_count() {
    for (rows, count, more) in [
        (0, 0, true),    // claims a continuation without returning a cursor
        (0, 7, false),   // hides all remaining receipts
        (1, 2, false),   // omits a row on a terminal short page
        (2, 1, false),   // returns more rows than it counted
        (2, 2, true),    // total is exhausted
        (63, 90, true),  // underfilled nonterminal page
        (64, 64, true),  // exact limit is terminal when no further rows exist
        (64, 65, false), // suppresses a known continuation
        (65, 65, true),  // exceeds the wire page limit
        (0, -1, false),
    ] {
        assert_eq!(
            validate_page(None, response(0, rows, count, more))
                .unwrap_err()
                .code(),
            Code::DataLoss,
            "{rows} {count} {more}"
        );
    }
}

#[test]
fn rejects_namespace_length_order_and_entry_metadata_violations() {
    let cursor = key(4);
    let mutate: [fn(&mut Entry); 11] = [
        |entry| entry.key = record::action_key([9; 32], 5),
        |entry| entry.key = b"/forge/v1/b0".to_vec(),
        |entry| {
            entry.key.pop();
        },
        |entry| entry.key.push(0),
        |entry| entry.key = key(4),
        |entry| entry.key = key(3),
        |entry| entry.version = 0,
        |entry| entry.created = 0,
        |entry| entry.revision = 10,
        |entry| entry.revision = REVISION + 1,
        |entry| entry.lease = 1,
    ];
    for corrupt in mutate {
        let mut reply = response(5, 2, 2, false);
        corrupt(&mut read(&mut reply).rows[0]);
        assert_eq!(
            validate_page(Some(&cursor), reply).unwrap_err().code(),
            Code::DataLoss
        );
    }
    for corrupt in [key(5), key(3)] {
        let mut reply = response(5, 2, 2, false);
        read(&mut reply).rows[1].key = corrupt;
        assert_eq!(
            validate_page(None, reply).unwrap_err().code(),
            Code::DataLoss
        );
    }
    let mut reply = response(5, 1, 1, false);
    read(&mut reply).rows[0].value.pop();
    assert_eq!(
        validate_page(None, reply).unwrap_err().code(),
        Code::DataLoss
    );
}

#[test]
fn stale_guard_aborts_only_after_identifying_the_voter_and_empty_branch() {
    let mut stale = response(0, 0, 0, false);
    stale.applied = false;
    assert_eq!(
        validate_page(None, stale.clone()).unwrap_err().code(),
        Code::DataLoss
    );
    stale.responses.clear();
    assert_eq!(
        validate_page(None, stale.clone()).unwrap_err().code(),
        Code::Aborted
    );

    for header in [
        Header {
            member: VOTER + 1,
            ..stale.header.clone().unwrap()
        },
        Header {
            cluster: CLUSTER + 1,
            ..stale.header.clone().unwrap()
        },
        Header {
            term: 0,
            ..stale.header.clone().unwrap()
        },
        Header {
            revision: 0,
            ..stale.header.clone().unwrap()
        },
    ] {
        let mut reply = stale.clone();
        reply.header = Some(header);
        assert_eq!(
            validate_page(None, reply).unwrap_err().code(),
            Code::FailedPrecondition
        );
    }

    let mut missing = stale;
    missing.header = None;
    assert_eq!(
        validate_page(None, missing).unwrap_err().code(),
        Code::DataLoss
    );

    let mut early = response(0, 0, 0, false);
    early.header.as_mut().unwrap().revision = GUARD - 1;
    assert_eq!(
        validate_page(None, early).unwrap_err().code(),
        Code::DataLoss
    );
}

#[test]
fn a_successful_guard_requires_one_range_response() {
    let mut reply = response(0, 0, 0, false);
    reply.responses.clear();
    assert_eq!(
        validate_page(None, reply).unwrap_err().code(),
        Code::DataLoss
    );

    let mut reply = response(0, 0, 0, false);
    reply.responses.push(reply.responses[0].clone());
    assert_eq!(
        validate_page(None, reply).unwrap_err().code(),
        Code::DataLoss
    );

    let mut reply = response(0, 0, 0, false);
    reply.responses[0].op = Some(ResponseOp::Written(Written {}));
    assert_eq!(
        validate_page(None, reply).unwrap_err().code(),
        Code::DataLoss
    );
}

fn repair_key(digest: [u8; 32], size: u64) -> Vec<u8> {
    [&b"/forge/v1/d/"[..], &digest, &size.to_be_bytes()].concat()
}

fn repair_response(start: u64, rows: usize, count: i64, more: bool) -> TxnReply {
    let mut reply = response(start, rows, count, more);
    for (size, row) in (start..).zip(&mut read(&mut reply).rows) {
        row.key = repair_key([9; 32], size);
        row.value = record::seal(&row.key, &[15; 32]);
    }
    reply
}

#[test]
fn repair_range_is_exact_and_excludes_the_debt_count() {
    let last = repair_key([255; 32], u64::MAX);
    for (cursor, start) in [
        (None, b"/forge/v1/d/".to_vec()),
        (Some(last.as_slice()), [&last[..], b"\0"].concat()),
    ] {
        let txn = request(GUARD, cursor, Collection::Repairs).unwrap();
        assert_eq!(txn.conditions.len(), 1);
        assert_eq!(
            txn.conditions[0].encode_to_vec(),
            b"\x10\x02\x1a\x10/forge/v1/config\x30\x12"
        );
        let [op] = txn.ops.as_slice() else {
            panic!("expected exactly one repair range");
        };
        let Some(RequestOp::Get(range)) = &op.op else {
            panic!("expected a read-only operation");
        };
        let mut expected = vec![0x0a, start.len() as u8];
        expected.extend(start);
        expected.extend_from_slice(b"\x12\x0c/forge/v1/d0\x18\x40\x28\x01");
        assert_eq!(range.encode_to_vec(), expected);
    }
    let receipt = key(4);
    for invalid in [
        receipt.as_slice(),
        &last[..last.len() - 1],
        b"/forge/v1/debt",
        b"/forge/v1/d0",
    ] {
        assert_eq!(
            request(GUARD, Some(invalid), Collection::Repairs)
                .unwrap_err()
                .code(),
            Code::InvalidArgument
        );
    }
}

#[test]
fn page_namespaces_are_isolated_even_with_a_validly_sealed_row() {
    for (collection, cursor, response) in [
        (
            Collection::Receipts,
            repair_key([9; 32], 4),
            repair_response(5, 1, 1, false),
        ),
        (Collection::Repairs, key(4), response(5, 1, 1, false)),
    ] {
        assert_eq!(
            validate(CLUSTER, VOTER, GUARD, None, response, collection)
                .unwrap_err()
                .code(),
            Code::DataLoss
        );
        assert_eq!(
            validate(
                CLUSTER,
                VOTER,
                GUARD,
                Some(&cursor),
                repair_response(0, 0, 0, false),
                collection
            )
            .unwrap_err()
            .code(),
            Code::InvalidArgument
        );
    }
}

#[test]
fn repair_page_retains_mod_revision_and_requires_exact_progress() {
    let cursor = repair_key([9; 32], 4);
    let validate_repair = |reply| {
        validate(
            CLUSTER,
            VOTER,
            GUARD,
            Some(&cursor),
            reply,
            Collection::Repairs,
        )
    };
    let (rows, more) = validate_repair(repair_response(5, 64, 65, true)).unwrap();
    assert!(more);
    assert_eq!(rows.len(), 64);
    assert_eq!(rows[0].key, repair_key([9; 32], 5));
    assert_eq!(rows[63].key, repair_key([9; 32], 68));
    assert_eq!((rows[0].created, rows[0].revision), (11, 22));
    for malformed in [
        repair_response(4, 1, 1, false),
        repair_response(5, 63, 65, true),
        repair_response(5, 65, 65, true),
    ] {
        assert_eq!(
            validate_repair(malformed).unwrap_err().code(),
            Code::DataLoss
        );
    }
    for wrong_len in [64, 66] {
        let mut reply = repair_response(5, 1, 1, false);
        read(&mut reply).rows[0].value.resize(wrong_len, 0);
        assert_eq!(validate_repair(reply).unwrap_err().code(), Code::DataLoss);
    }
    for invalid in [b"/forge/v1/debt".as_slice(), b"/forge/v1/d0"] {
        let mut reply = repair_response(5, 1, 1, false);
        let row = &mut read(&mut reply).rows[0];
        row.key = invalid.to_vec();
        row.value = record::seal(invalid, &[15; 32]);
        assert_eq!(validate_repair(reply).unwrap_err().code(), Code::DataLoss);
    }
}

#[test]
fn action_buckets_cover_the_namespace_at_each_canonical_width() {
    for (count, width) in [
        (0, 256),
        (255, 256),
        (256, 16),
        (4096, 16),
        (4097, 1),
        (16384, 1),
    ] {
        let ranges: Vec<_> = ActionBucket::all(count).map(ActionBucket::bounds).collect();
        assert_eq!(ranges.len(), 256 / width);
        let prefix = b"/forge/v1/a/";
        assert_eq!(ranges.first().unwrap().0, prefix);
        assert_eq!(ranges.last().unwrap().1, b"/forge/v1/a0");
        for (i, pair) in ranges.windows(2).enumerate() {
            let boundary = [prefix.as_slice(), &[((i + 1) * width) as u8]].concat();
            assert_eq!(pair[0].1, boundary);
            assert_eq!(pair[1].0, boundary);
        }
    }
}

fn action_window(bucket: usize, cursor: Option<&[u8]>) -> ActionPage<'_> {
    ActionPage {
        epoch: GUARD,
        cut: REVISION,
        cursor,
        bucket: ActionBucket::all(4097).nth(bucket).unwrap(),
    }
}

fn action_key(first: u8, index: u64) -> Vec<u8> {
    record::action_key([first; 32], index)
}

fn action_reply(first: u8, rows: usize, count: i64, more: bool) -> TxnReply {
    let mut reply = response(0, rows, count, more);
    for (i, row) in read(&mut reply).rows.iter_mut().enumerate() {
        row.key = action_key(first, i as u64);
        row.value = record::seal_action(&row.key, b"").unwrap();
    }
    reply
}

#[test]
fn action_windows_keep_the_historical_cut_and_exclusive_cursor() {
    let key = action_key(7, 8);
    let window = action_window(7, Some(&key));
    let txn = window.request().unwrap();
    assert_eq!(txn.conditions.len(), 1);
    assert_eq!(
        txn.conditions[0].encode_to_vec(),
        b"\x10\x02\x1a\x10/forge/v1/config\x30\x12"
    );
    let [op] = txn.ops.as_slice() else {
        panic!("expected one range")
    };
    let Some(RequestOp::Get(range)) = &op.op else {
        panic!("expected a read")
    };
    assert_eq!(range.key, [&key[..], b"\0"].concat());
    assert_eq!(range.end, b"/forge/v1/a/\x08");
    assert_eq!((range.revision, range.order, range.limit), (REVISION, 0, 8));

    assert_eq!(
        action_window(8, Some(&key)).request().unwrap_err().code(),
        Code::InvalidArgument
    );
    let ordinary = Page {
        epoch: GUARD,
        cut: Some(REVISION),
        cursor: None,
        collection: Collection::Actions,
        limit: 8,
    };
    assert_eq!(
        ordinary.request().unwrap_err().code(),
        Code::InvalidArgument
    );
}

#[test]
fn action_window_refuses_out_of_range_and_malformed_replies() {
    let page = action_window(7, None);
    for (rows, count, more) in [(0, 0, false), (8, 8, false), (8, 9, true)] {
        assert!(
            page.validate(CLUSTER, VOTER, action_reply(7, rows, count, more))
                .is_ok()
        );
    }
    let errors = [
        action_reply(6, 1, 1, false),
        action_reply(8, 1, 1, false),
        action_reply(7, 9, 9, false),
        action_reply(7, 7, 9, true),
        action_reply(7, 8, 9, false),
        action_reply(7, 8, 8, true),
    ];
    for reply in errors {
        assert_eq!(
            page.validate(CLUSTER, VOTER, reply).unwrap_err().code(),
            Code::DataLoss
        );
    }
    for mutate in [
        (|row: &mut Entry| row.key.push(0)) as fn(&mut Entry),
        |row| row.key = b"/forge/v1/a/\x07".to_vec(),
        |row| row.revision = REVISION + 1,
        |row| {
            row.value.pop();
        },
    ] {
        let mut reply = action_reply(7, 1, 1, false);
        mutate(&mut read(&mut reply).rows[0]);
        assert_eq!(
            page.validate(CLUSTER, VOTER, reply).unwrap_err().code(),
            Code::DataLoss
        );
    }
    let cursor = action_key(7, 0);
    let repeated = action_reply(7, 1, 1, false);
    assert_eq!(
        action_window(7, Some(&cursor))
            .validate(CLUSTER, VOTER, repeated)
            .unwrap_err()
            .code(),
        Code::DataLoss
    );

    let aborted = TxnReply {
        applied: false,
        responses: Vec::new(),
        ..action_reply(7, 0, 0, false)
    };
    assert_eq!(
        page.validate(CLUSTER, VOTER, aborted).unwrap_err().code(),
        Code::Aborted
    );
}

#[test]
fn only_operator_action_windows_admit_eight_maximum_values() {
    use super::super::{MAX_WIRE, TransactionMode};

    let mut reply = action_reply(7, 8, 8, false);
    for row in &mut read(&mut reply).rows {
        row.value
            .resize(record::HEADER_LEN + record::MAX_PAYLOAD, 0);
    }
    let maximum = TransactionMode::HistoricalActions.response_limit();
    assert_eq!(maximum, 8_421_376);
    assert!(reply.encoded_len() > MAX_WIRE);
    assert!(reply.encoded_len() <= maximum);
    assert_eq!(
        action_window(7, None)
            .validate(CLUSTER, VOTER, reply)
            .unwrap()
            .0
            .len(),
        8
    );
    for mode in [
        TransactionMode::Read,
        TransactionMode::Write,
        TransactionMode::HistoricalInventory,
    ] {
        assert_eq!(mode.response_limit(), MAX_WIRE);
    }
}

fn candidate_window(bucket: usize, cursor: Option<&[u8]>) -> CandidateReceiptPage<'_> {
    CandidateReceiptPage {
        epoch: GUARD,
        cut: REVISION,
        cursor,
        bucket: ReceiptBucket::all(65_536).nth(bucket).unwrap(),
    }
}

#[test]
fn candidate_receipts_use_contiguous_raw_ranges_and_the_same_cut() {
    for (count, buckets) in [(0, 1), (4096, 1), (4097, 16), (65_536, 16)] {
        let mut end = b"/forge/v1/b/".to_vec();
        let ranges = ReceiptBucket::all(count);
        assert_eq!(ReceiptBucket::all(count).count(), buckets);
        for (index, bucket) in ranges.enumerate() {
            let page = CandidateReceiptPage {
                epoch: GUARD,
                cut: REVISION,
                cursor: None,
                bucket,
            };
            let txn = page.request().unwrap();
            assert_eq!(txn.conditions.len(), 1);
            assert_eq!(
                txn.conditions[0].encode_to_vec(),
                b"\x10\x02\x1a\x10/forge/v1/config\x30\x12"
            );
            let [op] = txn.ops.as_slice() else {
                panic!("expected one range")
            };
            let Some(RequestOp::Get(range)) = &op.op else {
                panic!("expected a read")
            };
            assert_eq!(range.key, end);
            end = if index + 1 == buckets {
                b"/forge/v1/b0".to_vec()
            } else {
                [b"/forge/v1/b/".as_slice(), &[16 * (index as u8 + 1)]].concat()
            };
            assert_eq!(range.end, end);
            assert_eq!(
                (range.revision, range.order, range.limit),
                (REVISION, 0, 512)
            );
        }
    }

    let cursor = record::object_key([255; 32], u64::MAX);
    let txn = candidate_window(15, Some(&cursor)).request().unwrap();
    let Some(RequestOp::Get(range)) = &txn.ops[0].op else {
        panic!("expected a read")
    };
    assert_eq!(range.key, [&cursor[..], b"\0"].concat());
    assert_eq!(range.end, b"/forge/v1/b0");
    assert_eq!(
        candidate_window(14, Some(&cursor))
            .request()
            .unwrap_err()
            .code(),
        Code::InvalidArgument
    );
    assert_eq!(
        Page {
            epoch: GUARD,
            cut: Some(REVISION),
            cursor: None,
            collection: Collection::Receipts,
            limit: 512,
        }
        .request()
        .unwrap_err()
        .code(),
        Code::InvalidArgument
    );
}

#[test]
fn candidate_receipt_page_rejects_boundary_and_continuation_errors() {
    let page = candidate_window(0, None);
    let mut short = response(0, 1, 1, false);
    read(&mut short).rows[0].key = b"/forge/v1/b/".to_vec();
    let mut wrong_bucket = response(0, 1, 1, false);
    read(&mut wrong_bucket).rows[0].key = record::object_key([16; 32], 1);
    let mut duplicate = response(0, 2, 2, false);
    read(&mut duplicate).rows[1] = entry(0);
    for reply in [
        short,
        wrong_bucket,
        duplicate,
        response(0, 513, 513, true),
        response(0, 512, 513, false),
        response(0, 511, 513, true),
    ] {
        assert_eq!(
            page.validate(CLUSTER, VOTER, reply).unwrap_err().code(),
            Code::DataLoss
        );
    }
    let cursor = record::object_key([255; 32], u64::MAX);
    let mut malformed_tail = response(0, 1, 1, false);
    read(&mut malformed_tail).rows[0].key = [&cursor[..], b"\0"].concat();
    assert_eq!(
        candidate_window(15, Some(&cursor))
            .validate(CLUSTER, VOTER, malformed_tail)
            .unwrap_err()
            .code(),
        Code::DataLoss
    );
    let aborted = TxnReply {
        applied: false,
        responses: Vec::new(),
        ..response(0, 0, 0, false)
    };
    assert_eq!(
        page.validate(CLUSTER, VOTER, aborted).unwrap_err().code(),
        Code::Aborted
    );
}

#[test]
fn maximum_sized_receipt_page_fits_the_isolated_wire_cap() {
    use super::super::TransactionMode;

    let limit = TransactionMode::HistoricalCandidateReceipts.response_limit();
    assert_eq!(limit, 96 * 1024);
    let mut page = candidate_window(0, None);
    page.cut = i64::MAX;
    let mut reply = response(0, 512, 513, true);
    reply.header.as_mut().unwrap().revision = i64::MAX;
    for row in &mut read(&mut reply).rows {
        row.created = i64::MAX;
        row.revision = i64::MAX;
        row.version = 1;
    }
    assert!(reply.encoded_len() < limit);
    let (rows, count) = page.validate(CLUSTER, VOTER, reply).unwrap();
    assert_eq!((rows.len(), count), (512, 513));
}
