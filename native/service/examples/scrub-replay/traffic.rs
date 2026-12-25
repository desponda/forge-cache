use super::{
    Result,
    api::{
        BatchReadBlobsRequest, BatchUpdateBlobsRequest, batch_update_blobs_request,
        content_addressable_storage_client::ContentAddressableStorageClient,
    },
    fixture::Blob,
    require,
};
use serde_json::{Value, json};
use std::{
    cell::Cell,
    collections::BTreeMap,
    future::Future,
    time::{Duration, Instant},
};
use tokio::time::{sleep, timeout};
use tonic::{
    Code, Request,
    transport::{Channel, Endpoint},
};

pub(super) const LANES: usize = 4;
pub(super) const THINK_MS: u64 = 2;
const MAX_PER_LANE: usize = 8000;
const CHECK: Duration = Duration::from_secs(10);
const FOREGROUND: Duration = Duration::from_secs(1);
pub(super) type Client = ContentAddressableStorageClient<Channel>;

pub(super) fn client(port: u16) -> Client {
    Client::new(
        Endpoint::from_shared(format!("http://127.0.0.1:{port}"))
            .expect("loopback endpoint")
            .connect_timeout(CHECK)
            .connect_lazy(),
    )
    .max_decoding_message_size(1 << 20)
}

fn timed<T>(data: T, limit: Duration) -> Request<T> {
    let mut request = Request::new(data);
    request.set_timeout(limit);
    request
}

pub(super) async fn upload(client: &mut Client, items: &[&Blob]) -> Result<()> {
    for batch in items.chunks(8) {
        let request = timed(
            BatchUpdateBlobsRequest {
                digest_function: 1,
                requests: batch
                    .iter()
                    .map(|blob| batch_update_blobs_request::Request {
                        digest: Some(blob.digest.clone()),
                        data: blob.bytes.clone(),
                        ..Default::default()
                    })
                    .collect(),
                ..Default::default()
            },
            CHECK,
        );
        let reply = timeout(CHECK, client.batch_update_blobs(request))
            .await??
            .into_inner();
        require(
            reply.responses.len() == batch.len()
                && reply.responses.iter().zip(batch).all(|(row, blob)| {
                    row.digest.as_ref() == Some(&blob.digest)
                        && row.status.as_ref().is_none_or(|s| s.code == 0)
                }),
            "seed upload did not return exact ordered acknowledgements",
        )?;
    }
    Ok(())
}

async fn read(
    client: &mut Client,
    items: &[&Blob],
    limit: Duration,
) -> Result<std::result::Result<Vec<i32>, Code>> {
    let request = timed(
        BatchReadBlobsRequest {
            digest_function: 1,
            digests: items.iter().map(|blob| blob.digest.clone()).collect(),
            ..Default::default()
        },
        limit,
    );
    let reply = match timeout(limit, client.batch_read_blobs(request)).await {
        Ok(Ok(reply)) => reply.into_inner(),
        Ok(Err(status)) => return Ok(Err(status.code())),
        Err(_) => return Ok(Err(Code::DeadlineExceeded)),
    };
    require(
        reply.responses.len() == items.len(),
        "wrong scrub reader reply count",
    )?;
    let mut codes = Vec::with_capacity(items.len());
    for (row, blob) in reply.responses.iter().zip(items) {
        let code = row.status.as_ref().map_or(0, |s| s.code);
        let expected = if code == 0 {
            blob.bytes.as_slice()
        } else {
            &[]
        };
        if row.digest.as_ref() != Some(&blob.digest)
            || row.compressor != 0
            || row.data.as_ref() != expected
            || !(0..=16).contains(&code)
        {
            return Err(format!("incorrect scrub reader response for {}", blob.digest.hash).into());
        }
        codes.push(code);
    }
    Ok(Ok(codes))
}

pub(super) async fn audit(
    client: &mut Client,
    items: &[&Blob],
    present: impl Fn(&Blob) -> bool,
) -> Result<()> {
    for batch in items.chunks(16) {
        let reply = read(client, batch, CHECK)
            .await?
            .map_err(|code| format!("scrub audit RPC failed: {code:?}"))?;
        require(
            reply.into_iter().zip(batch).all(|(code, blob)| {
                code == if present(blob) {
                    0
                } else {
                    Code::NotFound as i32
                }
            }),
            "unexpected replica presence during scrub audit",
        )?;
    }
    Ok(())
}

#[derive(Clone, Copy)]
enum ReadError {
    Rpc(Code),
    Item(i32),
}

impl ReadError {
    fn label(self) -> String {
        match self {
            Self::Rpc(code) => format!("rpc_{}", code as i32),
            Self::Item(code) => format!("item_{code}"),
        }
    }
}

async fn read_one(client: &mut Client, blob: &Blob) -> Result<Option<ReadError>> {
    Ok(match read(client, &[blob], FOREGROUND).await? {
        Ok(codes) if codes[0] == 0 => None,
        Ok(codes) => Some(ReadError::Item(codes[0])),
        Err(code) => {
            require(code != Code::Ok, "received successful status as RPC error")?;
            Some(ReadError::Rpc(code))
        }
    })
}

#[derive(Clone, Copy)]
struct Attempt {
    begin: Instant,
    end: Instant,
    error: Option<ReadError>,
}

async fn warm(mut client: Client, blob: &Blob) -> Result<()> {
    require(
        read_one(&mut client, blob).await?.is_none(),
        "foreground warmup read failed",
    )
}

async fn lane(
    mut client: Client,
    blobs: &[Blob],
    offset: usize,
    finish: &Cell<bool>,
) -> Result<Vec<Attempt>> {
    let mut samples = Vec::new();
    while !finish.get() {
        require(
            samples.len() < MAX_PER_LANE,
            "foreground attempt cap reached",
        )?;
        let blob = &blobs[(offset + samples.len()) % blobs.len()];
        let begin = Instant::now();
        let error = read_one(&mut client, blob).await?;
        samples.push(Attempt {
            begin,
            end: Instant::now(),
            error,
        });
        if !finish.get() {
            sleep(Duration::from_millis(THINK_MS)).await;
        }
    }
    Ok(samples)
}

pub(super) struct Records([Vec<Attempt>; LANES]);

pub(super) async fn with_readers<T>(
    client: &Client,
    blobs: &[Blob],
    work: impl Future<Output = Result<T>>,
) -> Result<(T, Records)> {
    tokio::try_join!(
        warm(client.clone(), &blobs[0]),
        warm(client.clone(), &blobs[17]),
        warm(client.clone(), &blobs[34]),
        warm(client.clone(), &blobs[51]),
    )?;
    let finish = Cell::new(false);
    let work = async {
        let result = work.await;
        finish.set(true);
        result
    };
    let (a, b, c, d, result) = tokio::join!(
        biased;
        lane(client.clone(), blobs, 0, &finish),
        lane(client.clone(), blobs, 17, &finish),
        lane(client.clone(), blobs, 34, &finish),
        lane(client.clone(), blobs, 51, &finish),
        work,
    );
    Ok((result?, Records([a?, b?, c?, d?])))
}

impl Records {
    pub(super) fn overlap(&self, commands: &[(Instant, Instant)]) -> [usize; LANES] {
        self.0.each_ref().map(|samples| {
            samples
                .iter()
                .filter(|sample| {
                    sample.error.is_none()
                        && commands
                            .iter()
                            .any(|&(begin, end)| begin <= sample.begin && sample.end <= end)
                })
                .count()
        })
    }

    pub(super) fn summarize(&self, begin: Instant, end: Instant) -> Result<Value> {
        let elapsed = end
            .checked_duration_since(begin)
            .ok_or("reversed foreground window")?
            .as_nanos() as u64;
        require(elapsed > 0, "empty foreground window")?;
        let mut successes = Vec::new();
        let mut codes = BTreeMap::<String, usize>::new();
        let per_lane = self.0.each_ref().map(|samples| {
            let (mut hit, mut failed, mut crossing) = (0, 0, 0);
            for attempt in samples {
                if attempt.end < begin || attempt.begin >= end {
                    continue;
                }
                if attempt.begin < begin || attempt.end > end {
                    crossing += 1;
                } else if let Some(error) = attempt.error {
                    *codes.entry(error.label()).or_default() += 1;
                    failed += 1;
                } else {
                    successes.push((attempt.end - attempt.begin).as_nanos() as u64);
                    hit += 1;
                }
            }
            json!({"successes": hit, "errors": failed, "crossing": crossing})
        });
        successes.sort_unstable();
        let n = successes.len();
        let rank = |p| (n != 0).then(|| successes[usize::div_ceil(n * p, 100) - 1]);
        Ok(json!({
            "elapsedNs": elapsed, "successes": n, "errors": codes.values().sum::<usize>(),
            "errorsByCode": codes, "successesPerSecond": n as f64 * 1e9 / elapsed as f64,
            "latency": {"p50_ns": rank(50), "p95_ns": rank(95), "p99_ns": rank(99)},
            "insufficientLatencySamples": n < 100, "perLane": per_lane,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn counts_only_inner_successes_for_percentiles_and_command_overlap() {
        let origin = Instant::now();
        let at = |ns| origin + Duration::from_nanos(ns);
        let sample = |a, b, error| Attempt {
            begin: at(a),
            end: at(b),
            error,
        };
        let cases = Records([
            vec![
                sample(0, 11, None),
                sample(11, 14, None),
                sample(14, 19, None),
                sample(19, 20, Some(ReadError::Item(5))),
                sample(20, 22, Some(ReadError::Rpc(Code::Unavailable))),
            ],
            vec![sample(17, 24, None)],
            Vec::new(),
            Vec::new(),
        ]);
        let summary = cases.summarize(at(10), at(21)).unwrap();
        assert_eq!(
            summary["latency"],
            json!({"p50_ns": 3, "p95_ns": 5, "p99_ns": 5})
        );
        assert_eq!(summary["errorsByCode"], json!({"item_5": 1}));
        assert_eq!(
            summary["perLane"][0],
            json!({"successes": 2, "errors": 1, "crossing": 2})
        );
        assert_eq!(cases.overlap(&[(at(12), at(21))]), [1, 0, 0, 0]);
        assert_eq!(
            cases.summarize(at(1), at(2)).unwrap()["latency"]["p50_ns"],
            Value::Null
        );
    }
}
