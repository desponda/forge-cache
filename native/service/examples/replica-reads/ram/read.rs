use super::{
    Result, check, millis,
    wire::{
        build::bazel::remote::execution::v2::{
            self as api, content_addressable_storage_client::ContentAddressableStorageClient,
        },
        google::bytestream::{ReadRequest, byte_stream_client::ByteStreamClient},
    },
    workload::{Blob, LANES},
};
use std::{
    net::SocketAddrV4,
    time::{Duration, Instant},
};
use tokio::time::timeout;
use tonic::{
    Code, Request, Status,
    transport::{Channel, Endpoint},
};

const CALL: Duration = Duration::from_secs(5);
const FRAME: usize = 64 << 10;

pub(super) type Reader = ByteStreamClient<Channel>;

async fn connect(address: SocketAddrV4) -> Result<Channel> {
    let endpoint = Endpoint::from_shared(format!("http://{address}"))?.connect_timeout(CALL);
    Ok(timeout(CALL, endpoint.connect()).await??)
}

pub(super) async fn readers(address: SocketAddrV4) -> Result<[Reader; LANES]> {
    let (a, b, c, d) = tokio::try_join!(
        connect(address),
        connect(address),
        connect(address),
        connect(address),
    )?;
    // Keep the ordinary decoder bound and classify oversized frames that
    // pass it as integrity failures.
    Ok([a, b, c, d].map(ByteStreamClient::new))
}

pub(super) async fn seed(address: SocketAddrV4, corpus: &[Blob]) -> Result<()> {
    let mut client = ContentAddressableStorageClient::new(connect(address).await?)
        .max_encoding_message_size(3 << 20)
        .max_decoding_message_size(FRAME);
    for items in corpus.chunks(8) {
        let mut request = Request::new(api::BatchUpdateBlobsRequest {
            requests: items
                .iter()
                .map(|item| api::batch_update_blobs_request::Request {
                    digest: Some(item.digest.clone()),
                    data: item.data.clone(),
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        });
        request.set_timeout(CALL);
        let reply = timeout(CALL, client.batch_update_blobs(request))
            .await??
            .into_inner();
        check!(
            reply.responses.len() == items.len(),
            "wrong owner seed reply count"
        );
        for (item, response) in items.iter().zip(reply.responses) {
            check!(
                response.digest.as_ref() == Some(&item.digest)
                    && response
                        .status
                        .is_none_or(|status| status.code == Code::Ok as i32),
                "owner did not acknowledge the exact seed digest"
            );
        }
    }
    Ok(())
}

fn valid_frame(expected: &[u8], offset: usize, data: &[u8]) -> bool {
    !data.is_empty()
        && data.len() <= FRAME
        && expected.get(offset..offset.saturating_add(data.len())) == Some(data)
}

fn failure_name(code: Code) -> &'static str {
    match code {
        Code::Ok => "rpc-OK",
        Code::Cancelled => "rpc-CANCELLED",
        Code::Unknown => "rpc-UNKNOWN",
        Code::InvalidArgument => "rpc-INVALID_ARGUMENT",
        Code::DeadlineExceeded => "rpc-DEADLINE_EXCEEDED",
        Code::NotFound => "rpc-NOT_FOUND",
        Code::AlreadyExists => "rpc-ALREADY_EXISTS",
        Code::PermissionDenied => "rpc-PERMISSION_DENIED",
        Code::ResourceExhausted => "rpc-RESOURCE_EXHAUSTED",
        Code::FailedPrecondition => "rpc-FAILED_PRECONDITION",
        Code::Aborted => "rpc-ABORTED",
        Code::OutOfRange => "rpc-OUT_OF_RANGE",
        Code::Unimplemented => "rpc-UNIMPLEMENTED",
        Code::Internal => "rpc-INTERNAL",
        Code::Unavailable => "rpc-UNAVAILABLE",
        Code::DataLoss => "rpc-DATA_LOSS",
        Code::Unauthenticated => "rpc-UNAUTHENTICATED",
    }
}

pub(super) struct Outcome {
    pub failure: Option<&'static str>,
    pub ms: f64,
}

pub(super) async fn read(client: &mut Reader, item: &Blob) -> Outcome {
    let start = Instant::now();
    let result = timeout(CALL, async {
        let mut request = Request::new(ReadRequest {
            resource_name: item.resource.clone(),
            ..Default::default()
        });
        request.set_timeout(CALL);
        let mut stream = client.read(request).await?.into_inner();
        let mut offset = 0;
        while let Some(frame) = stream.message().await? {
            if !valid_frame(&item.data, offset, &frame.data) {
                return Ok::<_, Status>(false);
            }
            offset += frame.data.len();
        }
        Ok(offset == item.data.len())
    })
    .await;
    let failure = match result {
        Ok(Ok(true)) => None,
        Ok(Ok(false)) => Some("integrity"),
        Ok(Err(status)) => Some(failure_name(status.code())),
        Err(_) => Some(failure_name(Code::DeadlineExceeded)),
    };
    Outcome {
        failure,
        ms: millis(start.elapsed()),
    }
}

pub(super) async fn replay(
    readers: &mut [Reader; LANES],
    corpus: &[Blob],
    bursts: &[Vec<usize>],
) -> (Vec<Outcome>, Duration) {
    let start = Instant::now();
    let mut outcomes = Vec::new();
    let [a, b, c, d] = readers;
    for burst in bursts {
        let begin = outcomes.len();
        match burst.as_slice() {
            [key] => outcomes.push(read(a, &corpus[*key]).await),
            [first, second, third, fourth] => {
                let (a, b, c, d) = tokio::join!(
                    read(a, &corpus[*first]),
                    read(b, &corpus[*second]),
                    read(c, &corpus[*third]),
                    read(d, &corpus[*fourth]),
                );
                outcomes.extend([a, b, c, d]);
            }
            _ => unreachable!("fixed v1 schedule uses one or four reads per burst"),
        }
        if outcomes[begin..]
            .iter()
            .any(|outcome| outcome.failure.is_some())
        {
            break;
        }
    }
    (outcomes, start.elapsed())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn replica_frames_and_legacy_status_labels_are_exact() {
        let bytes = vec![0x73; FRAME + 1];
        assert!(valid_frame(&bytes, 0, &bytes[..FRAME]));
        assert!(valid_frame(&bytes, FRAME, &bytes[FRAME..]));
        assert!(!valid_frame(&bytes, 0, &bytes));
        assert!(!valid_frame(&bytes, 1, &[]));
        assert!(!valid_frame(&bytes, FRAME + 1, &bytes[FRAME..]));
        assert!(!valid_frame(&bytes, 0, b"wrong"));
        assert_eq!(
            failure_name(Code::DeadlineExceeded),
            "rpc-DEADLINE_EXCEEDED"
        );
        assert_eq!(
            failure_name(Code::ResourceExhausted),
            "rpc-RESOURCE_EXHAUSTED"
        );
    }
}
