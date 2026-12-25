use super::*;
use std::{future::Future as _, task::Poll};
use tokio_stream::wrappers::ReceiverStream;
use tonic::Code;

fn digest(byte: u8, size: i64) -> Digest {
    Digest {
        hash: format!("{byte:02x}").repeat(32),
        size_bytes: size,
    }
}

fn header(size: i64, chunk_digests: Vec<Digest>) -> RegisterChunkMappingRequest {
    RegisterChunkMappingRequest {
        blob_digest: Some(digest(13, size)),
        digest_function: api::digest_function::Value::Sha256 as i32,
        chunk_digests,
        ..Default::default()
    }
}

async fn refused(requests: impl IntoIterator<Item = RegisterChunkMappingRequest>, expected: Code) {
    let result = receive(tokio_stream::iter(requests.into_iter().map(Ok))).await;
    assert_eq!(
        result.err().expect("mapping should be refused").code(),
        expected
    );
}

#[tokio::test]
async fn registration_uses_only_first_header_and_retains_digest_order_and_repeats() {
    let result = receive(tokio_stream::iter([
        Ok(header(11, vec![digest(8, 3)])),
        Ok(RegisterChunkMappingRequest::default()),
        Ok(RegisterChunkMappingRequest {
            instance_name: "ignore elsewhere".into(),
            blob_digest: Some(Digest::default()),
            chunking_function: i32::MAX,
            digest_function: -1,
            chunk_digests: vec![digest(20, 5), digest(8, 3)],
        }),
    ]))
    .await
    .unwrap();
    assert_eq!(result.digest, digest(13, 11));
    assert_eq!(result.key, [13; 32]);
    assert_eq!(result.size, 11);
    assert_eq!(result.chunks, [([8; 32], 3), ([20; 32], 5), ([8; 32], 3)]);
}

#[tokio::test]
async fn registration_checks_header_and_size_errors_before_storage() {
    refused([], Code::InvalidArgument).await;
    refused(
        [RegisterChunkMappingRequest::default()],
        Code::InvalidArgument,
    )
    .await;

    let valid = header(1, vec![digest(8, 1)]);
    for bad in [
        RegisterChunkMappingRequest {
            digest_function: 0,
            ..valid.clone()
        },
        RegisterChunkMappingRequest {
            chunking_function: 1,
            ..valid.clone()
        },
        RegisterChunkMappingRequest {
            instance_name: "other".into(),
            ..valid.clone()
        },
        header(OBJECT_LIMIT as i64 + 1, vec![]),
        header(1, vec![digest(8, 2)]),
        header(2, vec![digest(8, 1)]),
        header(1, vec![digest(8, -1)]),
        header(0, vec![Digest::default()]),
    ] {
        refused([bad], Code::InvalidArgument).await;
    }
}

#[tokio::test]
async fn registration_budgets_empty_frames_and_all_occurrences() {
    let empty = RegisterChunkMappingRequest::default();
    let mut frames = vec![header(0, vec![])];
    frames.resize(FRAMES, empty.clone());
    assert!(
        receive(tokio_stream::iter(frames.iter().cloned().map(Ok)))
            .await
            .unwrap()
            .chunks
            .is_empty()
    );
    frames.push(empty);
    refused(frames, Code::ResourceExhausted).await;

    let chunk = digest(4, 0);
    refused(
        [header(0, vec![chunk.clone(); FRAME_ITEMS + 1])],
        Code::ResourceExhausted,
    )
    .await;
    let entries = vec![chunk.clone(); FRAME_ITEMS];
    let mut frames = vec![header(0, entries.clone())];
    frames.resize(
        OCCURRENCES / FRAME_ITEMS,
        RegisterChunkMappingRequest {
            chunk_digests: entries,
            ..Default::default()
        },
    );
    assert_eq!(
        receive(tokio_stream::iter(frames.iter().cloned().map(Ok)))
            .await
            .unwrap()
            .chunks
            .len(),
        OCCURRENCES
    );
    frames.push(RegisterChunkMappingRequest {
        chunk_digests: vec![chunk],
        ..Default::default()
    });
    refused(frames, Code::ResourceExhausted).await;
}

#[tokio::test]
async fn complete_declared_length_still_requires_clean_eof() {
    let first = header(7, vec![digest(8, 7)]);
    let (tx, rx) = tokio::sync::mpsc::channel(2);
    tx.send(Ok(first.clone())).await.unwrap();
    let mut input = Box::pin(receive(ReceiverStream::new(rx)));
    std::future::poll_fn(|cx| {
        assert!(input.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
    drop(tx);
    assert_eq!(input.await.unwrap().size, 7);

    let result = receive(tokio_stream::iter([
        Ok(first),
        Err(Status::aborted("request cancelled before end of stream")),
    ]))
    .await;
    assert_eq!(result.err().unwrap().code(), Code::Aborted);
}
