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
    validate(CLUSTER, VOTER, GUARD, cursor, reply)
}

#[test]
fn configuration_guard_and_exclusive_sorted_linearizable_range_are_exact() {
    let last = key(63);
    for (cursor, start) in [
        (None, b"/forge/v1/b/".to_vec()),
        (Some(last.as_slice()), [&last[..], b"\0"].concat()),
    ] {
        let txn = request(GUARD, cursor).unwrap();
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
            request(revision, None).unwrap_err().code(),
            Code::InvalidArgument
        );
    }
    let k = key(0);
    let too_long = [&k[..], b"\0"].concat();
    let action = record::action_key([9; 32], 0);
    for bad in [
        b"".as_slice(),
        PREFIX,
        &k[..k.len() - 1],
        &too_long,
        &action,
        END,
    ] {
        assert_eq!(
            request(GUARD, Some(bad)).unwrap_err().code(),
            Code::InvalidArgument
        );
    }
    // The highest valid key still yields a lower bound strictly below end.
    let last = record::object_key([255; 32], u64::MAX);
    assert!(request(GUARD, Some(&last)).is_ok());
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
        |entry| entry.key = END.to_vec(),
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
