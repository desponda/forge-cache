//! Rust replay of `scripts/native-mirror-load.mjs` v1.
//! Driver entry point: `replica-reads mirror FORGE_SERVICE`.
use super::{
    Blob, Result, check, distribution,
    local::{Server, TrialDir},
    run_capped,
};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    env,
    fs::DirBuilder,
    net::SocketAddrV4,
    os::unix::fs::DirBuilderExt,
    path::Path,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    time::timeout,
};

#[path = "mirror/wire.rs"]
mod wire;
use wire::Client;

const BLOB_BYTES: usize = 64 << 10;
const WARMUP: usize = 24;
const ATTEMPTS: usize = 384;
const CLIENTS: [usize; 2] = [1, 4];
const DISPATCH_WINDOW: Duration = Duration::from_secs(30);
const SCRAPE_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_SCRAPE: u64 = 16 << 10;
// Four startups, one seed, eight dispatch windows plus last-RPC deadlines,
// eight sets of parallel scrapes, and bounded shutdown.
const TRIAL_TIMEOUT: Duration = Duration::from_secs(390);

type Counters = [Option<u64>; 3];

struct Owner {
    server: Server,
    port: u16,
    inventory: SocketAddrV4,
}

async fn start(
    root: &Arc<TrialDir>,
    binary: &Path,
    name: &str,
    ports: Option<[u16; 3]>,
) -> Result<(Server, SocketAddrV4, Option<SocketAddrV4>)> {
    let dir = root.0.join(name);
    DirBuilder::new().mode(0o700).create(&dir)?;
    let mut child = Server::command(binary, &dir);
    if let Some(path) = env::var_os("PATH") {
        child.env("PATH", path);
    }
    if ports.is_some() {
        child.arg("cluster");
    } else {
        child.env("FORGE_INVENTORY_PORT", "0");
    }
    child.arg(&dir).arg("0");
    if let Some([a, b, c]) = ports {
        child.arg(format!("{a},{b},{c}"));
    }
    Server::start(child, root, ports.is_none().then_some(" inventory=")).await
}

async fn owner(root: &Arc<TrialDir>, binary: &Path, index: usize) -> Result<Owner> {
    let (server, address, inventory) = start(root, binary, &format!("owner-{index}"), None).await?;
    Ok(Owner {
        server,
        port: address.port(),
        inventory: inventory.ok_or("owner did not announce an inventory listener")?,
    })
}

fn parse_hits(reply: &str) -> Result<u64> {
    const PREFIX: &str = "forge_cache_batch_read_blobs_items_total{outcome=\"hit\"} ";
    let (headers, body) = reply
        .split_once("\r\n\r\n")
        .ok_or("invalid metrics HTTP response")?;
    let mut lines = headers.lines();
    let mut status = lines
        .next()
        .ok_or("missing metrics HTTP status")?
        .split_whitespace();
    check!(
        matches!(status.next(), Some("HTTP/1.0" | "HTTP/1.1")) && status.next() == Some("200"),
        "metrics HTTP response was not successful"
    );
    let mut lengths = lines.filter_map(|line| {
        let (key, value) = line.split_once(':')?;
        key.eq_ignore_ascii_case("content-length")
            .then(|| value.trim().parse::<usize>())
    });
    check!(
        lengths.next().transpose()? == Some(body.len()) && lengths.next().is_none(),
        "wrong metrics body length"
    );
    let mut hits = body.lines().filter_map(|line| line.strip_prefix(PREFIX));
    let count = hits.next().ok_or("missing owner hit counter")?;
    check!(
        !count.is_empty() && count.bytes().all(|b| b.is_ascii_digit()) && hits.next().is_none(),
        "invalid or duplicate owner hit counter"
    );
    Ok(count.parse()?)
}

async fn hits(owner: Option<&Owner>) -> Result<Option<u64>> {
    let Some(owner) = owner else { return Ok(None) };
    timeout(SCRAPE_TIMEOUT, async {
        let address = owner.inventory;
        let mut socket = TcpStream::connect(address).await?;
        socket
            .write_all(format!("GET /metrics HTTP/1.0\r\nHost: {address}\r\n\r\n").as_bytes())
            .await?;
        let mut response = Vec::new();
        socket
            .take(MAX_SCRAPE + 1)
            .read_to_end(&mut response)
            .await?;
        check!(
            response.len() as u64 <= MAX_SCRAPE,
            "owner metrics exceeded its response limit"
        );
        Ok(Some(parse_hits(std::str::from_utf8(&response)?)?))
    })
    .await
    .map_err(|_| "owner metrics deadline expired")?
}

async fn counters(owners: &[Option<Owner>; 3]) -> Result<Counters> {
    let (a, b, c) = tokio::try_join!(
        hits(owners[0].as_ref()),
        hits(owners[1].as_ref()),
        hits(owners[2].as_ref())
    )?;
    Ok([a, b, c])
}

fn deltas(before: Counters, after: Counters) -> Result<Counters> {
    let mut values = [None; 3];
    for (i, (before, after)) in before.into_iter().zip(after).enumerate() {
        values[i] = match (before, after) {
            (None, None) => None,
            (Some(before), Some(after)) => Some(
                after
                    .checked_sub(before)
                    .ok_or("owner hit counter decreased")?,
            ),
            _ => return Err("owner metrics roster changed during measurement".into()),
        };
    }
    Ok(values)
}

#[derive(Default)]
struct Observations {
    samples: Vec<u64>,
    failures: BTreeMap<String, usize>,
}

impl Observations {
    fn add(&mut self, other: Self) {
        self.samples.extend(other.samples);
        for (code, count) in other.failures {
            *self.failures.entry(code).or_default() += count;
        }
    }

    fn attempted(&self) -> usize {
        self.samples.len() + self.failures.values().sum::<usize>()
    }
}

async fn lane(
    mut client: Client,
    blob: &Blob,
    count: usize,
    start: Instant,
) -> Result<Observations> {
    let mut observations = Observations::default();
    for _ in 0..count {
        let sent = Instant::now();
        // v1 checks elapsed time before dispatch and still lets the last
        // request finish within its own five-second deadline.
        check!(
            sent.duration_since(start) < DISPATCH_WINDOW,
            "load exceeded 30 seconds"
        );
        match wire::read_one(&mut client, blob).await? {
            None => observations
                .samples
                .push(u64::try_from(sent.elapsed().as_nanos())?),
            Some(code) => *observations.failures.entry(code).or_default() += 1,
        }
    }
    Ok(observations)
}

async fn load(
    client: &Client,
    blob: &Blob,
    count: usize,
    concurrency: usize,
) -> Result<(Observations, u64)> {
    let start = Instant::now();
    let lane = || lane(client.clone(), blob, count / concurrency, start);
    let mut results = Observations::default();
    let elapsed = match concurrency {
        1 => {
            let one = lane().await?;
            let elapsed = start.elapsed();
            results.add(one);
            elapsed
        }
        4 => {
            // Four closed-loop lanes share one channel and one task, with at
            // most one outstanding RPC per lane and no automatic replay.
            let (a, b, c, d) = tokio::try_join!(lane(), lane(), lane(), lane())?;
            let elapsed = start.elapsed();
            for lane in [a, b, c, d] {
                results.add(lane);
            }
            elapsed
        }
        _ => return Err("unexpected mirror concurrency".into()),
    };
    Ok((results, u64::try_from(elapsed.as_nanos())?))
}

fn case_report(
    concurrency: usize,
    warm: Observations,
    measured: Observations,
    elapsed_ns: u64,
    owner_hits: Counters,
) -> Result<Value> {
    check!(
        warm.attempted() == WARMUP && measured.attempted() == ATTEMPTS && elapsed_ns != 0,
        "incomplete mirror load phase"
    );
    let succeeded = measured.samples.len();
    if succeeded == ATTEMPTS && warm.samples.len() == WARMUP {
        let sum = owner_hits
            .into_iter()
            .flatten()
            .try_fold(0u64, |sum, value| {
                sum.checked_add(value).ok_or("owner hit counter overflow")
            })?;
        check!(
            sum == ATTEMPTS as u64,
            "owner hit deltas did not match measured successes: {sum}"
        );
    }
    let [p50, p95, p99] = distribution(measured.samples);
    Ok(json!({
        "offline": owner_hits[0].is_none(), "concurrency": concurrency,
        "elapsed_ns": elapsed_ns, "succeeded": succeeded, "errors": ATTEMPTS - succeeded,
        "errors_by_code": measured.failures, "warmup_errors": warm.failures, "owner_hits": owner_hits,
        "successes_per_second": succeeded as f64 * 1e9 / elapsed_ns as f64,
        "p50_ns": p50, "p95_ns": p95, "p99_ns": p99, "insufficient": succeeded < 100,
    }))
}

async fn case(
    client: &Client,
    blob: &Blob,
    owners: &[Option<Owner>; 3],
    concurrency: usize,
) -> Result<Value> {
    let (warm, _) = load(client, blob, WARMUP, concurrency).await?;
    let before = counters(owners).await?;
    let (measured, elapsed) = load(client, blob, ATTEMPTS, concurrency).await?;
    let after = counters(owners).await?;
    case_report(concurrency, warm, measured, elapsed, deltas(before, after)?)
}

fn running(router: &mut Server, owners: &mut [Option<Owner>; 3]) -> Result<()> {
    router.running()?;
    for owner in owners.iter_mut().flatten() {
        owner.server.running()?;
    }
    Ok(())
}

async fn exercise(binary: &Path) -> Result<Value> {
    let root = Arc::new(TrialDir::new()?);
    let mut owners = [
        Some(owner(&root, binary, 0).await?),
        Some(owner(&root, binary, 1).await?),
        Some(owner(&root, binary, 2).await?),
    ];
    let ports = owners
        .each_ref()
        .map(|owner| owner.as_ref().expect("three started owners").port);
    let (mut router, address, _) = start(&root, binary, "actions", Some(ports)).await?;
    let client = wire::client(address)?;
    let blob = Blob::new(vec![37; BLOB_BYTES]);
    wire::seed(client.clone(), &blob).await?;
    let mut cases = Vec::with_capacity(4);
    for concurrency in CLIENTS {
        cases.push(case(&client, &blob, &owners, concurrency).await?);
    }
    running(&mut router, &mut owners)?;
    owners[0]
        .take()
        .expect("owner zero still present")
        .server
        .stop()
        .await?;
    for concurrency in CLIENTS {
        cases.push(case(&client, &blob, &owners, concurrency).await?);
    }
    running(&mut router, &mut owners)?;

    drop(client);
    let [_, second, third] = owners;
    tokio::try_join!(
        router.stop(),
        second.expect("owner one still present").server.stop(),
        third.expect("owner two still present").server.stop()
    )?;
    Ok(
        json!({ "version": 1, "blob_bytes": BLOB_BYTES, "warmup": WARMUP, "attempts": ATTEMPTS, "cases": cases }),
    )
}

pub(super) async fn run(binary: &Path) -> Result<Value> {
    run_capped(
        Instant::now() + TRIAL_TIMEOUT,
        "mirror load",
        exercise(binary),
    )
    .await
}

#[cfg(test)]
#[path = "mirror/tests.rs"]
mod tests;
