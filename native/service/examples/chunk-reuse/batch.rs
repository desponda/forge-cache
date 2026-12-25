//! Bounded identity BatchReadBlobs arm for the chunk-reuse experiment.
use super::{
    Assembly, CALL, Channel, Mapping, Message, PathAndQuery, Result, SHA256, SizedCodec, Transfer,
    WireCall, grpc, one_response, request, require, timeout,
    wire::build::bazel::remote::execution::v2::{
        BatchReadBlobsRequest, BatchReadBlobsResponse, Digest,
    },
};
use prost::bytes::Bytes;
use std::collections::HashMap;

const PATH: &str = "/build.bazel.remote.execution.v2.ContentAddressableStorage/BatchReadBlobs";
const PAYLOAD_LIMIT: usize = (3 << 20) - 1;
const MAX_ITEMS: usize = 64;
const REPLY_LIMIT: usize = PAYLOAD_LIMIT + (64 << 10);

fn batch_len(jobs: &[Transfer], limit: usize) -> Result<usize> {
    let mut bytes = 0;
    let count = jobs
        .iter()
        .take(MAX_ITEMS)
        .take_while(|job| {
            if job.chunk.size > limit - bytes {
                return false;
            }
            bytes += job.chunk.size;
            true
        })
        .count();
    require(count > 0, "chunk exceeds BatchReadBlobs byte budget")?;
    Ok(count)
}

fn ordered_reply(jobs: &[Transfer], reply: BatchReadBlobsResponse) -> Result<Vec<Bytes>> {
    require(
        reply.responses.len() == jobs.len(),
        "wrong batch reply cardinality",
    )?;
    let positions: HashMap<_, _> = jobs
        .iter()
        .enumerate()
        .map(|(i, job)| ((job.chunk.hash.as_str(), job.chunk.size as i64), i))
        .collect();
    let mut bodies = vec![None; jobs.len()];
    for item in reply.responses {
        let id = item.digest.ok_or("batch reply has no digest")?;
        let &index = positions
            .get(&(id.hash.as_str(), id.size_bytes))
            .ok_or("unexpected batch digest")?;
        require(bodies[index].is_none(), "duplicate batch digest")?;
        require(
            item.status.is_none_or(|status| status.code == 0) && item.compressor == 0,
            "batch reply is refused or compressed",
        )?;
        require(
            item.data.len() == jobs[index].chunk.size,
            "incorrect batch payload length",
        )?;
        bodies[index] = Some(item.data);
    }
    bodies
        .into_iter()
        .collect::<Option<_>>()
        .ok_or_else(|| "missing batch digest".into())
}

async fn read(channel: &Channel, jobs: &[Transfer]) -> Result<(Vec<Bytes>, WireCall)> {
    timeout(CALL, async {
        let input = BatchReadBlobsRequest {
            digests: jobs
                .iter()
                .map(|job| Digest {
                    hash: job.chunk.hash.clone(),
                    size_bytes: job.chunk.size as i64,
                })
                .collect(),
            digest_function: SHA256,
            ..Default::default()
        };
        let request_bytes = input.encoded_len();
        let reply = grpc(channel, REPLY_LIMIT)
            .await?
            .server_streaming(
                request(input),
                PathAndQuery::from_static(PATH),
                SizedCodec::<_, BatchReadBlobsResponse>::default(),
            )
            .await?;
        let (reply, response_bytes) = one_response(reply).await?;
        let bodies = ordered_reply(jobs, reply)?;
        let payload = bodies.iter().map(Bytes::len).sum();
        Ok((
            bodies,
            WireCall {
                request: request_bytes,
                response: response_bytes,
                payloads: vec![payload],
            },
        ))
    })
    .await?
}

pub(super) fn payload_limit(advertised: i64) -> Result<usize> {
    require(advertised >= 0, "invalid advertised batch limit")?;
    Ok(if advertised == 0 {
        PAYLOAD_LIMIT
    } else {
        advertised.min(PAYLOAD_LIMIT as i64) as usize
    })
}

pub(super) async fn assemble(
    channel: &Channel,
    mapping: &Mapping,
    previous: Option<&Assembly>,
    advertised: i64,
) -> Result<Assembly> {
    let limit = payload_limit(advertised)?;
    let (mut output, jobs) = Assembly::plan(mapping, previous)?;

    // Check every group before issuing an RPC. Each group retains at most
    // the bounded reply while its verified chunks are placed in the output.
    let mut groups = Vec::new();
    let mut offset = 0;
    while offset < jobs.len() {
        let count = batch_len(&jobs[offset..], limit)?;
        groups.push(count);
        offset += count;
    }
    let mut jobs = jobs.into_iter();
    for count in groups {
        let batch: Vec<_> = jobs.by_ref().take(count).collect();
        let (bodies, traffic) = read(channel, &batch).await?;
        output.traffic.record(
            batch[0].offsets[0],
            batch.iter().map(|job| &job.chunk),
            traffic,
        )?;
        for (job, bytes) in batch.into_iter().zip(bodies) {
            output.place(job, &bytes)?;
        }
    }
    Ok(output)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        Chunk, digest,
        wire::build::bazel::remote::execution::v2::batch_read_blobs_response::Response,
    };

    fn job(bytes: &[u8]) -> Transfer {
        Transfer {
            chunk: Chunk::parse(digest(bytes)).unwrap(),
            offsets: vec![0],
        }
    }

    fn reply(bytes: &[u8]) -> Response {
        Response {
            digest: Some(digest(bytes)),
            data: Bytes::copy_from_slice(bytes),
            ..Response::default()
        }
    }

    #[test]
    fn grouping_caps_bytes_and_items() {
        let items = [job(b"aa"), job(b"b"), job(b"ccc")];
        assert_eq!(batch_len(&items, 3).unwrap(), 2);
        assert_eq!(batch_len(&items[2..], 3).unwrap(), 1);
        assert!(batch_len(&items[2..], 2).is_err());
        let many: Vec<_> = (0..MAX_ITEMS + 1).map(|_| job(b"x")).collect();
        assert_eq!(batch_len(&many, PAYLOAD_LIMIT).unwrap(), MAX_ITEMS);
    }

    #[test]
    fn reorders_exact_items_and_rejects_missing_wrong_duplicate_and_excess() {
        let items = [job(b"abc"), job(b"xyz")];
        let check = |responses| ordered_reply(&items, BatchReadBlobsResponse { responses });
        assert_eq!(
            check(vec![reply(b"xyz"), reply(b"abc")]).unwrap(),
            [Bytes::from_static(b"abc"), Bytes::from_static(b"xyz")],
        );
        assert!(check(vec![reply(b"xyz")]).is_err());
        assert!(check(vec![reply(b"abc"), reply(b"abc")]).is_err());
        assert!(check(vec![reply(b"abc"), reply(b"uvw")]).is_err());
        let mut wrong = reply(b"xyz");
        wrong.digest.as_mut().unwrap().size_bytes += 1;
        assert!(check(vec![reply(b"abc"), wrong]).is_err());
        let mut oversized = reply(b"xyz");
        oversized.data = Bytes::from_static(b"xyzz");
        assert!(check(vec![reply(b"abc"), oversized]).is_err());
        let mut refused = reply(b"xyz");
        refused.compressor = 1;
        assert!(check(vec![reply(b"abc"), refused]).is_err());
    }
    #[test]
    fn same_size_payload_with_the_right_digest_still_requires_verification() {
        let mut mapping = Mapping::default();
        mapping
            .push(
                crate::GetChunkMappingResponse {
                    chunk_digests: vec![digest(b"abc")],
                    ..Default::default()
                },
                0,
                3,
            )
            .unwrap();
        let (mut assembly, mut jobs) = Assembly::plan(&mapping, None).unwrap();
        let mut tampered = reply(b"abc");
        tampered.data = Bytes::from_static(b"xyz");
        let bytes = ordered_reply(
            &jobs,
            BatchReadBlobsResponse {
                responses: vec![tampered],
            },
        )
        .unwrap();
        assert!(assembly.place(jobs.pop().unwrap(), &bytes[0]).is_err());
        assert_eq!(assembly.received_payload_bytes, 0);
    }
}
