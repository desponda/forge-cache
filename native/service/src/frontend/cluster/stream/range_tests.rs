use super::super::ranges::Proofs;
use super::*;
use crate::bytestream::ReadRange;
use std::future::ready;

type ReplicaFrame = Result<ReadResponse, Status>;

fn frame(bytes: &[u8]) -> ReplicaFrame {
    Ok(ReadResponse {
        data: Bytes::copy_from_slice(bytes),
    })
}

fn framed(bytes: &[u8]) -> Vec<ReplicaFrame> {
    bytes.chunks(FRAME).map(frame).collect()
}

struct Fixture {
    original: Vec<u8>,
    request: ReadRange,
    proofs: Proofs,
}

impl Fixture {
    fn new() -> Self {
        let original = [
            vec![4; FRAME],
            vec![19; FRAME],
            vec![93; FRAME],
            vec![211; 11],
        ]
        .concat();
        let request = ReadRange {
            key: Sha256::digest(&original).into(),
            size: original.len() as u64,
            start: (FRAME + 13) as u64,
            end: (3 * FRAME + 3) as u64,
        };
        Self {
            original,
            request,
            proofs: Proofs::default(),
        }
    }

    fn aligned(&self) -> &[u8] {
        &self.original[FRAME..]
    }

    async fn prime(&self) -> Plan {
        let cold = self.proofs.plan(&self.request);
        assert!(cold.whole_read());
        let mut received = Vec::with_capacity(cold.length);
        collect(
            tokio_stream::iter(framed(&self.original)),
            &cold,
            &mut received,
        )
        .await
        .unwrap();
        self.remember_verified(&received).await
    }

    async fn remember_verified(&self, received: &[u8]) -> Plan {
        assert!(received == self.original, "whole response bytes differ");
        self.proofs.remember(self.request.key, received).await;
        let plan = self.proofs.plan(&self.request);
        assert!(!plan.whole_read());
        assert_eq!((plan.offset, plan.length), (FRAME, 2 * FRAME + 11));
        plan
    }
}

async fn receive(
    frames: Vec<ReplicaFrame>,
    plan: &Plan,
    bytes: &mut Vec<u8>,
) -> Result<ReadAttempt, Status> {
    receive_replica(
        ready(Ok(tokio_stream::iter(frames))),
        plan,
        bytes,
        Some(Instant::now() + Duration::from_secs(5)),
        async |_| Ok(()),
    )
    .await
}

#[tokio::test]
async fn warm_collect_authenticates_block_order_and_bytes_outside_requested_slice() {
    let fixture = Fixture::new();
    let plan = fixture.prime().await;
    let expected = fixture.aligned();
    let mut bytes = Vec::with_capacity(plan.length);
    let mut wrong = expected.to_vec();

    // Both corruptions are in aligned blocks but outside the downstream slice.
    for index in [0, expected.len() - 1] {
        wrong[index] ^= 1;
        let result = collect(tokio_stream::iter(framed(&wrong)), &plan, &mut bytes).await;
        assert!(matches!(result, Err(error) if error.code() == Code::DataLoss));
        wrong[index] ^= 1;
    }
    let (first, rest) = expected.split_at(FRAME);
    let (second, tail) = rest.split_at(FRAME);
    let reordered = [frame(second), frame(first), frame(tail)];
    let result = collect(tokio_stream::iter(reordered), &plan, &mut bytes).await;
    assert!(matches!(result, Err(error) if error.code() == Code::DataLoss));

    // The receiver authenticates proof-block boundaries even when each
    // transfer frame breaks at a different offset.
    let split = expected.chunks(FRAME - 17).map(frame);
    collect(tokio_stream::iter(split), &plan, &mut bytes)
        .await
        .unwrap();
    assert!(bytes == expected, "aligned response differs from reference");
    let start = fixture.request.start as usize;
    let end = fixture.request.end as usize;
    assert!(bytes[start - plan.offset..end - plan.offset] == fixture.original[start..end]);
}

#[tokio::test]
async fn warm_receive_rejects_invalid_lengths_without_growing_the_buffer() {
    let fixture = Fixture::new();
    let plan = fixture.prime().await;
    let expected = fixture.aligned();
    let mut bytes = Vec::with_capacity(plan.length);
    let backing = bytes.as_ptr();
    let mut too_long = framed(expected);
    too_long.push(frame(b"x"));

    for (name, frames) in [
        ("short body", framed(&expected[..expected.len() - 1])),
        (
            "oversized frame",
            vec![
                frame(&expected[..FRAME + 1]),
                frame(&expected[FRAME + 1..2 * FRAME]),
                frame(&expected[2 * FRAME..]),
            ],
        ),
        ("oversized body", too_long),
    ] {
        let result = receive(frames, &plan, &mut bytes).await;
        assert!(
            matches!(result, Err(error) if error.code() == Code::DataLoss),
            "{name}"
        );
        assert!(bytes.len() <= plan.length, "{name}");
        assert_eq!(bytes.as_ptr(), backing, "{name}");
    }

    let result = receive(framed(expected), &plan, &mut bytes).await;
    assert!(matches!(result, Ok(ReadAttempt::Verified)));
    assert!(bytes == expected, "valid retry differs from reference");
    assert_eq!(bytes.as_ptr(), backing);
}

#[tokio::test]
async fn warm_receive_requires_clean_trailers_and_reuses_the_failed_attempt_buffer() {
    let fixture = Fixture::new();
    let plan = fixture.prime().await;
    let expected = fixture.aligned();
    let mut bytes = Vec::with_capacity(plan.length);
    let backing = bytes.as_ptr();

    let result = receive(
        vec![Err(Status::not_found("initial miss"))],
        &plan,
        &mut bytes,
    )
    .await;
    assert!(matches!(result, Err(error) if error.code() == Code::NotFound));

    for (status, want) in [
        (
            Status::unavailable("terminal transport failure"),
            Code::Unavailable,
        ),
        (Status::not_found("late miss"), Code::DataLoss),
    ] {
        // The complete body is valid. A receiver that stops at the expected
        // length without consuming the terminal status will falsely succeed.
        let mut failed = framed(expected);
        failed.push(Err(status));
        let result = receive(failed, &plan, &mut bytes).await;
        assert!(matches!(result, Err(error) if error.code() == want));

        let result = receive(framed(expected), &plan, &mut bytes).await;
        assert!(matches!(result, Ok(ReadAttempt::Verified)));
        assert!(
            bytes == expected,
            "retry retained bytes from failed replica"
        );
        assert_eq!(bytes.as_ptr(), backing);
    }
}

#[tokio::test]
async fn cold_receiver_only_supplies_proof_input_after_whole_verification() {
    let fixture = Fixture::new();
    let cold = fixture.proofs.plan(&fixture.request);
    assert!(cold.whole_read());
    assert_eq!((cold.offset, cold.length), (0, fixture.original.len()));
    let mut bytes = Vec::with_capacity(cold.length);

    // Damage data entirely outside the warm response and downstream request.
    let mut corrupt = fixture.original.clone();
    corrupt[0] ^= 1;
    let mut bad_trailers = framed(&fixture.original);
    bad_trailers.push(Err(Status::data_loss("terminal integrity error")));
    for frames in [framed(&corrupt), bad_trailers] {
        let result = receive(frames, &cold, &mut bytes).await;
        assert!(matches!(result, Err(error) if error.code() == Code::DataLoss));
        assert!(fixture.proofs.plan(&fixture.request).whole_read());
    }

    let result = receive(framed(&fixture.original), &cold, &mut bytes).await;
    assert!(matches!(result, Ok(ReadAttempt::Verified)));
    // Mirror the router's handoff to Proofs after the receiver has accepted
    // the full body and its terminal status.
    let warm = fixture.remember_verified(&bytes).await;
    assert!(cold.whole_read());
    let result = receive(framed(fixture.aligned()), &warm, &mut bytes).await;
    assert!(matches!(result, Ok(ReadAttempt::Verified)));
    assert!(
        bytes == fixture.aligned(),
        "warm retry retained full-response bytes"
    );
}

#[tokio::test]
async fn cold_capture_keeps_only_the_slice_and_never_seeds_from_a_failed_tail() {
    let input = (0..(2 * FRAME + 19))
        .map(|n| (n % 251) as u8)
        .collect::<Vec<_>>();
    let key = Sha256::digest(&input).into();
    let request = ReadRange {
        key,
        size: input.len() as u64,
        start: (FRAME - 3) as u64,
        end: (FRAME + 5) as u64,
    };
    let cache = Arc::new(Proofs::default());
    let plan = cache.streaming(&request);
    let mut output = Vec::with_capacity(plan.retain.len());
    assert_eq!(output.capacity(), 8);
    let mut corrupt = input.clone();
    *corrupt.last_mut().unwrap() ^= 1;
    let mut failed = framed(&input);
    failed.push(Err(Status::unavailable("no clean EOF")));
    for frames in [framed(&corrupt), failed, framed(&input[..input.len() - 1])] {
        assert!(
            collect(tokio_stream::iter(frames), &plan, &mut output)
                .await
                .is_err()
        );
        assert!(cache.streaming(&request).whole_read());
        assert_eq!(output.capacity(), 8);
    }
    // Clean frame EOF alone cannot publish proofs if the status is ambiguous.
    let failed = receive_replica(
        ready(Ok(tokio_stream::iter(framed(&input)))),
        &plan,
        &mut output,
        None,
        async |_| Err(Status::data_loss("conflicting completion")),
    )
    .await;
    assert!(matches!(failed, Err(e) if e.code() == Code::DataLoss));
    assert!(cache.streaming(&request).whole_read());
    // A cancelled read received every logical byte but still awaits trailers.
    let pending = tokio_stream::iter(framed(&input)).chain(tokio_stream::pending());
    assert!(
        tokio::time::timeout(
            Duration::from_millis(25),
            collect(pending, &plan, &mut output)
        )
        .await
        .is_err()
    );
    assert!(cache.streaming(&request).whole_read());
    let frames = input.chunks(997).map(frame).collect::<Vec<_>>();
    collect(tokio_stream::iter(frames), &plan, &mut output)
        .await
        .unwrap();
    assert_eq!(output, input[FRAME - 3..FRAME + 5]);
    assert_eq!(output.capacity(), 8);
    let warm = cache.streaming(&request);
    assert_eq!((warm.offset, warm.length), (0, 2 * FRAME));
    assert!(!warm.whole_read());
    collect(
        tokio_stream::iter(framed(&input[..2 * FRAME])),
        &warm,
        &mut output,
    )
    .await
    .unwrap();
    let tail = cache.streaming(&ReadRange {
        start: (2 * FRAME + 5) as u64,
        end: input.len() as u64,
        ..request
    });
    assert_eq!((tail.offset, tail.length), (2 * FRAME, 19));
    collect(
        tokio_stream::iter(framed(&input[2 * FRAME..])),
        &tail,
        &mut output,
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn action_check_retains_no_payload_and_rejects_same_length_corruption() {
    let mut data = vec![31; FRAME * 17 + 5];
    let plan = Plan::verify_only(Sha256::digest(&data).into(), data.len() as u64, false);
    let mut bytes = Vec::new();
    collect(tokio_stream::iter(framed(&data)), &plan, &mut bytes)
        .await
        .unwrap();
    assert_eq!(bytes.capacity(), 0);
    data[FRAME + 1] ^= 4;
    let err = collect(tokio_stream::iter(framed(&data)), &plan, &mut bytes)
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::DataLoss);
    assert_eq!(bytes.capacity(), 0);
}
