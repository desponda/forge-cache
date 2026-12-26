//! Independent cut model for rotating a bounded action-pressure sample.

use super::{Candidate, Entry, record, sample};
use crate::api::{ActionResult, ExecutedActionMetadata};
use prost::Message;
use tonic::Code;

const ORIGIN: i64 = 2;
const WINDOW: usize = 16;

fn entry(id: u8, revision: i64, payload: &[u8]) -> Entry {
    let key = record::action_key([id; 32], 1);
    Entry {
        value: record::seal_action(&key, payload).unwrap(),
        key,
        created: revision,
        revision,
        version: 1,
        lease: 0,
    }
}

fn usage(rows: &[Entry], payload_len: usize) -> record::Usage {
    record::Usage {
        actions: rows.len() as u64,
        action_bytes: (rows.len() * payload_len) as u64,
        ..Default::default()
    }
}

async fn check_tick(
    rows: &[Entry],
    payload_len: usize,
    revision: i64,
    cursor: &mut Option<Vec<u8>>,
) -> Candidate {
    // Compute the expected window from key order, independently of the
    // sampler's individual page requests and candidate selection.
    let start = cursor.as_ref().map_or(0, |key| {
        rows.iter()
            .position(|row| row.key > *key)
            .unwrap_or_default()
    });
    let end = (start + WINDOW).min(rows.len());
    let window = &rows[start..end];
    let expected = window
        .iter()
        .min_by(|left, right| (left.revision, &left.key).cmp(&(right.revision, &right.key)))
        .unwrap();

    let mut calls = Vec::new();
    let (candidate, sampled) = sample(
        usage(rows, payload_len),
        ORIGIN,
        revision,
        cursor,
        async |after| {
            calls.push(after.map(<[u8]>::to_vec));
            let offset = after.map_or(0, |after| {
                rows.partition_point(|row| row.key.as_slice() <= after)
            });
            Ok((
                rows.get(offset).cloned().into_iter().collect(),
                (rows.len() - offset) as u64,
            ))
        },
    )
    .await
    .unwrap();

    assert_eq!(
        calls.first(),
        Some(&None),
        "each tick rechecks full cardinality"
    );
    assert!(
        calls.len() <= WINDOW + 2,
        "unbounded cursor probes: {calls:?}"
    );
    assert_eq!(sampled, window.len());
    assert_eq!(
        record::action_key(candidate.digest, candidate.size),
        expected.key,
        "selected outside the expected window"
    );
    assert_eq!(candidate.revision, expected.revision);
    assert_eq!(candidate.charged, payload_len as u64);

    let last = &window.last().unwrap().key;
    if end < rows.len() {
        assert_eq!(
            cursor.as_ref(),
            Some(last),
            "must advance past the whole sample"
        );
    } else if let Some(cursor) = cursor.as_ref() {
        // A terminal cursor can also be cleared eagerly. The following
        // tick must wrap in either representation.
        assert_eq!(
            cursor, last,
            "terminal cursor did not identify the sample end"
        );
    }
    candidate
}

#[tokio::test]
async fn continuously_republished_hot_prefix_cannot_starve_the_cold_suffix() {
    let payload = ActionResult {
        execution_metadata: Some(ExecutedActionMetadata {
            worker: "fixture".into(),
            ..Default::default()
        }),
        ..Default::default()
    }
    .encode_to_vec();
    assert!(!payload.is_empty());
    let mut rows: Vec<_> = (0..48)
        .map(|id| entry(id, 3 + i64::from(id), &payload))
        .collect();
    let mut cursor = None;
    let mut retired = Vec::new();
    for tick in 0..128 {
        let revision = 100 + tick;
        // All 16 hot keys exist again before every cut. A cold winner is
        // removed permanently, so remaining cold work cannot be hidden by
        // crediting a repeated hit on a previously retired candidate.
        for row in &mut rows[..WINDOW] {
            row.created = revision;
            row.revision = revision;
        }
        let winner = check_tick(&rows, payload.len(), revision, &mut cursor).await;
        let id = winner.digest[0];
        if usize::from(id) >= WINDOW {
            let key = record::action_key(winner.digest, winner.size);
            let index = rows.iter().position(|row| row.key == key).unwrap();
            rows.remove(index);
            retired.push(id);
        }
    }
    retired.sort_unstable();
    assert_eq!(retired, (16u8..48).collect::<Vec<_>>());
    assert_eq!(rows.len(), WINDOW);
}

#[tokio::test]
async fn missing_cursor_beyond_the_end_and_short_suffix_wrap_to_the_prefix() {
    let rows: Vec<_> = (0..19)
        .map(|id| entry(id, 3 + i64::from(id), &[]))
        .collect();
    // Simulate a previous key whose receipt was removed before this cut.
    let mut cursor = Some(record::action_key([99; 32], 1));

    let prefix = check_tick(&rows, 0, 30, &mut cursor).await;
    assert_eq!(prefix.digest, [0; 32]);
    assert_eq!(cursor.as_deref(), Some(rows[15].key.as_slice()));

    let tail = check_tick(&rows, 0, 30, &mut cursor).await;
    assert_eq!(tail.digest, [16; 32]);

    let wrapped = check_tick(&rows, 0, 30, &mut cursor).await;
    assert_eq!(wrapped.digest, [0; 32]);
    assert_eq!(cursor.as_deref(), Some(rows[15].key.as_slice()));
}

#[tokio::test]
async fn global_count_mismatch_refuses_a_cursor_before_reading_any_suffix() {
    let rows = [entry(0, 3, &[]), entry(1, 4, &[])];
    for wrong_total in [1, 3] {
        let mut cursor = Some(rows[0].key.clone());
        let saved = cursor.clone();
        let mut calls = 0;
        let result = sample(usage(&rows, 0), ORIGIN, 10, &mut cursor, async |after| {
            assert!(after.is_none(), "a bad full count must stop suffix reads");
            calls += 1;
            Ok((vec![rows[0].clone()], wrong_total))
        })
        .await;
        assert_eq!(result.err().unwrap().code(), Code::DataLoss);
        assert_eq!(calls, 1);
        assert_eq!(cursor, saved);
    }
}

#[tokio::test]
async fn contradictory_suffix_counts_never_advance_the_cursor() {
    let rows = [entry(0, 3, &[]), entry(1, 4, &[]), entry(2, 5, &[])];
    // Cases: exclusive suffix as large as the full cut, a zero count with
    // a row, and a continued suffix whose count did not fall by one.
    for responses in [
        vec![(rows[0].clone(), 3), (rows[1].clone(), 3)],
        vec![(rows[0].clone(), 3), (rows[1].clone(), 0)],
        vec![
            (rows[0].clone(), 3),
            (rows[1].clone(), 2),
            (rows[2].clone(), 2),
        ],
    ] {
        let mut cursor = Some(rows[0].key.clone());
        let saved = cursor.clone();
        let mut replies = responses.into_iter();
        let result = sample(usage(&rows, 0), ORIGIN, 10, &mut cursor, async |after| {
            let (row, count) = replies.next().expect("unexpected extra suffix read");
            assert_eq!(after.is_none(), row.key == rows[0].key);
            Ok((vec![row], count))
        })
        .await;
        assert_eq!(result.err().unwrap().code(), Code::DataLoss);
        assert_eq!(cursor, saved);
        assert_eq!(replies.len(), 0);
    }
}
