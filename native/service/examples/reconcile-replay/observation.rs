use super::{Clock, Entry, PAGE_ROWS, require};
use crate::{
    Result,
    rpc::Blob,
    wire::build::bazel::remote::execution::v2::{
        BatchReadBlobsRequest, content_addressable_storage_client::ContentAddressableStorageClient,
    },
};
use http_body_util::{BodyExt, Empty, Limited};
use hyper::{Request as HttpRequest, body::Bytes, client::conn::http1};
use hyper_util::rt::TokioIo;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    net::SocketAddrV4,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    net::TcpStream,
    sync::watch,
    task::JoinSet,
    time::{sleep, timeout},
};
use tonic::{
    Request,
    transport::{Channel, Endpoint},
};

pub(super) const READ_DELAY: u64 = 4;
const MAX_SAMPLES: usize = 8000;
const RPC: Duration = Duration::from_secs(5);
const BATCH_LIMIT: usize = 1 << 20;
const HTTP_LIMIT: usize = 65536;

#[derive(Clone, Copy, Debug)]
pub(super) struct Window {
    pub(super) issued: f64,
    pub(super) ended: f64,
}

impl Window {
    fn from(value: &Value) -> Option<Self> {
        Some(Self {
            issued: value["issuedMs"].as_f64()?,
            ended: value["endedMs"].as_f64()?,
        })
    }

    fn elapsed(self) -> f64 {
        self.ended - self.issued
    }

    fn covers(self, other: Self) -> bool {
        other.issued >= self.issued && other.ended <= self.ended
    }
}

#[derive(Clone, Copy)]
struct Outcome {
    code: i32,
    scope: &'static str,
}

#[derive(Clone, Copy)]
struct Sample {
    window: Window,
    outcome: Outcome,
}

async fn hot_read(
    client: &mut ContentAddressableStorageClient<Channel>,
    target: &Blob,
    clock: Clock,
) -> Result<Outcome> {
    let budget = clock.remaining().min(RPC);
    require(
        !budget.is_zero(),
        "foreground read started after the deadline",
    )?;
    let mut request = Request::new(BatchReadBlobsRequest {
        digests: vec![target.digest.clone()],
        digest_function: 1,
        ..Default::default()
    });
    request.set_timeout(budget);
    let reply = match timeout(budget, client.batch_read_blobs(request)).await {
        Ok(Ok(reply)) => reply.into_inner(),
        Ok(Err(status)) => {
            return Ok(Outcome {
                code: status.code() as i32,
                scope: "rpc",
            });
        }
        Err(_) => {
            return Ok(Outcome {
                code: tonic::Code::DeadlineExceeded as i32,
                scope: "rpc",
            });
        }
    };
    let [item] = reply.responses.as_slice() else {
        return Err("wrong singleton foreground result count".into());
    };
    require(
        item.digest.as_ref() == Some(&target.digest) && item.compressor == 0,
        "foreground digest or compressor differs",
    )?;
    let code = item.status.as_ref().map_or(0, |status| status.code);
    let data = if code == 0 {
        target.bytes.as_slice()
    } else {
        &[]
    };
    require(
        item.data.as_ref() == data,
        "foreground reply returned incorrect bytes",
    )?;
    Ok(Outcome {
        code,
        scope: "item",
    })
}

type Samples = Arc<Mutex<Vec<Sample>>>;

pub(super) struct Readers {
    lanes: Vec<Samples>,
    tasks: JoinSet<Result<()>>,
    offer: watch::Sender<bool>,
    fault: watch::Sender<Option<String>>,
}

impl Readers {
    pub(super) fn new() -> Self {
        Self {
            lanes: Vec::new(),
            tasks: JoinSet::new(),
            offer: watch::channel(true).0,
            fault: watch::channel(None).0,
        }
    }

    pub(super) fn errors(&self) -> watch::Receiver<Option<String>> {
        self.fault.subscribe()
    }

    pub(super) async fn start(
        &mut self,
        address: SocketAddrV4,
        target: Arc<Blob>,
        lane: usize,
        clock: Clock,
    ) -> Result<()> {
        require(
            lane == self.lanes.len() && lane < 2,
            "unexpected foreground lane",
        )?;
        let endpoint = Endpoint::from_shared(format!("http://{address}"))?.connect_timeout(RPC);
        // Connecting twice creates independently paced HTTP/2 connections.
        let channel = timeout(clock.remaining().min(RPC), endpoint.connect()).await??;
        let mut client = ContentAddressableStorageClient::new(channel)
            .max_encoding_message_size(BATCH_LIMIT)
            .max_decoding_message_size(BATCH_LIMIT);
        let samples = Arc::new(Mutex::new(Vec::new()));
        self.lanes.push(Arc::clone(&samples));
        require(
            hot_read(&mut client, &target, clock).await?.code == 0,
            "foreground warmup failed",
        )?;
        let mut offer = self.offer.subscribe();
        let faults = self.fault.clone();
        self.tasks.spawn(async move {
            let outcome: Result<()> = async {
                while *offer.borrow() {
                    require(
                        samples.lock().expect("reader samples").len() < MAX_SAMPLES,
                        "foreground sample limit exceeded",
                    )?;
                    let issued = clock.now();
                    let outcome = hot_read(&mut client, &target, clock).await?;
                    let ended = clock.now();
                    samples.lock().expect("reader samples").push(Sample {
                        window: Window { issued, ended },
                        outcome,
                    });
                    tokio::select! {
                        biased;
                        _ = offer.changed() => {},
                        _ = sleep(Duration::from_millis(READ_DELAY)) => {},
                    }
                }
                Ok(())
            }
            .await;
            if let Err(error) = &outcome {
                faults.send_replace(Some(format!("foreground lane {lane}: {error}")));
            }
            outcome
        });
        Ok(())
    }

    pub(super) async fn finish(&mut self) -> Result<()> {
        self.offer.send_replace(false);
        while let Some(result) = self.tasks.join_next().await {
            result??;
        }
        Ok(())
    }

    pub(super) async fn cancel(&mut self) {
        self.offer.send_replace(false);
        self.tasks.abort_all();
        while self.tasks.join_next().await.is_some() {}
    }

    pub(super) fn verify_progress(&self, report: &Value) -> Result<()> {
        require(self.lanes.len() == 2, "missing foreground lane")?;
        let baseline = Window::from(&report["baseline"]).ok_or("missing baseline interval")?;
        for lane in &self.lanes {
            let samples = lane.lock().expect("reader samples");
            require(
                samples.iter().all(|sample| sample.outcome.code == 0),
                "foreground request failed",
            )?;
            let saw_success = |windows: &[Window]| {
                samples.iter().any(|sample| {
                    sample.outcome.code == 0
                        && windows.iter().any(|window| window.covers(sample.window))
                })
            };
            require(
                saw_success(&[baseline]),
                "foreground reader made no timed baseline progress",
            )?;
            let passes = report["passes"].as_array().ok_or("missing repair sweeps")?;
            require(
                passes.len() == 2 && passes.iter().all(|pass| saw_success(&page_windows(pass))),
                "foreground reader made no timed progress in a reconcile pass",
            )?;
        }
        Ok(())
    }

    pub(super) fn add_report(&self, report: &mut Value) {
        let samples: Vec<_> = self
            .lanes
            .iter()
            .map(|lane| lane.lock().expect("reader samples").clone())
            .collect();
        report["readers"] = json!(samples.iter().enumerate().map(|(lane, samples)| json!({"lane": lane, "samples":
            samples.iter().map(|sample| json!({"issuedMs": sample.window.issued, "endedMs": sample.window.ended,
                "code": sample.outcome.code, "scope": sample.outcome.scope})).collect::<Vec<_>>()
        })).collect::<Vec<_>>());
        if let Some(window) = Window::from(&report["baseline"]) {
            report["baseline"]["stats"] = summarize(&[window], &samples);
        }
        for pass in report["passes"].as_array_mut().expect("pass list") {
            let windows = page_windows(pass);
            let mut stats = summarize(&windows, &samples);
            for key in [
                "scanned",
                "verified",
                "repaired",
                "logicalBytes",
                "restoredBytes",
            ] {
                stats[key] = json!(
                    pass["pages"]
                        .as_array()
                        .expect("page list")
                        .iter()
                        .map(|page| page[key].as_u64().unwrap_or_default())
                        .sum::<u64>()
                );
            }
            let elapsed = stats["durationMs"].as_f64().unwrap_or_default();
            for (key, count) in [
                ("verifiedBytesPerSecond", "logicalBytes"),
                ("repairedCopiesPerSecond", "repaired"),
                ("restoredBytesPerSecond", "restoredBytes"),
            ] {
                stats[key] = rate(stats[count].as_u64().unwrap_or_default(), elapsed);
            }
            stats["pageLatencyMs"] = latency(windows.into_iter());
            pass["stats"] = stats;
        }
    }
}

pub(super) async fn reader_error(receiver: &mut watch::Receiver<Option<String>>) -> String {
    loop {
        if let Some(error) = receiver.borrow_and_update().clone() {
            return error;
        }
        if receiver.changed().await.is_err() {
            return "foreground error channel closed".into();
        }
    }
}

fn page_windows(pass: &Value) -> Vec<Window> {
    pass["pages"]
        .as_array()
        .expect("page list")
        .iter()
        .filter_map(Window::from)
        .collect()
}

fn rate(count: u64, elapsed: f64) -> Value {
    if elapsed > 0.0 {
        json!(count as f64 * 1e3 / elapsed)
    } else {
        Value::Null
    }
}

fn latency(windows: impl Iterator<Item = Window>) -> Value {
    let mut times: Vec<_> = windows.map(Window::elapsed).collect();
    times.sort_unstable_by(f64::total_cmp);
    let rank = |p: usize| {
        (times.len() * p)
            .div_ceil(100)
            .checked_sub(1)
            .map(|i| times[i])
    };
    json!({"p50": rank(50), "p95": rank(95), "p99": rank(99), "max": times.last()})
}

fn summarize(windows: &[Window], lanes: &[Vec<Sample>]) -> Value {
    let elapsed = windows.iter().map(|window| window.elapsed()).sum::<f64>();
    let reads: Vec<_> = lanes.iter().enumerate().map(|(lane, samples)| {
        let inside: Vec<_> = samples.iter()
            .filter(|sample| windows.iter().any(|window| window.covers(sample.window))).collect();
        let mut errors = BTreeMap::new();
        let mut successes = 0;
        for sample in &inside {
            if sample.outcome.code == 0 { successes += 1; }
            else { *errors.entry(format!("{}_{}", sample.outcome.scope, sample.outcome.code)).or_insert(0) += 1; }
        }
        json!({"lane": lane, "attempted": inside.len(), "succeeded": successes, "errors": errors,
            "successfulReadsPerSecond": rate(successes, elapsed),
            "latencyMs": latency(inside.iter().map(|sample| sample.window))})
    }).collect();
    json!({"durationMs": elapsed, "reads": reads})
}

async fn page(address: SocketAddrV4, path: &str, clock: Clock) -> Result<Value> {
    timeout(clock.remaining().min(Duration::from_secs(3)), async {
        let stream = TcpStream::connect(address).await?;
        let (mut sender, connection) = http1::handshake(TokioIo::new(stream)).await?;
        let read = async {
            let reply = sender
                .send_request(
                    HttpRequest::get(path)
                        .header("host", address.to_string())
                        .header("connection", "close")
                        .body(Empty::<Bytes>::new())?,
                )
                .await?;
            require(
                reply.status().as_u16() == 200,
                "inventory HTTP status was not 200",
            )?;
            let data = Limited::new(reply.into_body(), HTTP_LIMIT)
                .collect()
                .await?
                .to_bytes();
            Ok::<_, Box<dyn std::error::Error + Send + Sync>>(serde_json::from_slice::<Value>(
                &data,
            )?)
        };
        let (_, value) = tokio::try_join!(
            async {
                connection
                    .await
                    .map_err(Box::<dyn std::error::Error + Send + Sync>::from)
            },
            read
        )?;
        Ok(value)
    })
    .await?
}

pub(super) async fn inventory<'a>(
    address: SocketAddrV4,
    expected: impl Iterator<Item = &'a Entry>,
    clock: Clock,
) -> Result<usize> {
    let expected: BTreeMap<_, _> = expected
        .map(|row| (row.key().to_owned(), row.blob.bytes.len() as u64))
        .collect();
    let mut found = BTreeMap::new();
    let mut snapshot = None;
    let mut cursors = BTreeSet::new();
    let mut path = "/api/inventory".to_owned();
    for _ in 0..expected.len().div_ceil(PAGE_ROWS).max(1) {
        let page = page(address, &path, clock).await?;
        let identity = page["snapshot"]
            .as_str()
            .ok_or("missing inventory snapshot identity")?;
        require(
            snapshot.get_or_insert_with(|| identity.to_owned()).as_str() == identity,
            "inventory snapshot changed",
        )?;
        require(
            page["totals"]["objects"] == json!(expected.len()),
            "inventory object count differs",
        )?;
        let items = page["items"]
            .as_array()
            .ok_or("inventory lacks item rows")?;
        require(items.len() <= PAGE_ROWS, "oversized inventory page")?;
        for row in items {
            let key = row["hash"].as_str().ok_or("inventory digest missing")?;
            let size = row["sizeBytes"].as_u64().ok_or("inventory size missing")?;
            require(
                row["kind"] == "cas" && expected.get(key) == Some(&size),
                "unexpected inventory digest or size",
            )?;
            require(
                found.insert(key.to_owned(), size).is_none(),
                "duplicate inventory digest",
            )?;
        }
        match page
            .get("nextCursor")
            .ok_or("missing inventory continuation")?
        {
            Value::Null => {
                require(
                    found == expected,
                    "inventory rows differ from expected replicas",
                )?;
                return Ok(found.len());
            }
            Value::String(key)
                if !key.is_empty()
                    && key.len() <= 128
                    && key
                        .bytes()
                        .all(|byte| byte.is_ascii_hexdigit() || byte == b'-')
                    && cursors.insert(key.clone()) =>
            {
                path = format!("/api/inventory?cursor={key}")
            }
            _ => return Err("invalid or repeated inventory cursor".into()),
        }
    }
    Err("inventory exceeded its page budget".into())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_fully_contained_calls_count_and_error_scope_survives() {
        let windows = [
            Window {
                issued: 5.0,
                ended: 8.0,
            },
            Window {
                issued: 10.0,
                ended: 14.0,
            },
        ];
        let sample = |issued, ended, code, scope| Sample {
            window: Window { issued, ended },
            outcome: Outcome { code, scope },
        };
        let rows = vec![
            sample(4.0, 6.0, 0, "item"),
            sample(6.0, 7.0, 0, "item"),
            sample(7.0, 11.0, 0, "item"),
            sample(11.0, 12.0, 4, "rpc"),
            sample(12.0, 14.0, 5, "item"),
        ];
        let row = summarize(&windows, &[rows]);
        assert_eq!(row["durationMs"], 7.0);
        assert_eq!(row["reads"][0]["attempted"], 3);
        assert_eq!(row["reads"][0]["succeeded"], 1);
        assert_eq!(row["reads"][0]["errors"], json!({"rpc_4": 1, "item_5": 1}));
        assert_eq!(row["reads"][0]["latencyMs"]["p99"], 2.0);
    }
}
