//! Fixed-corpus direct-owner BatchReadBlobs and BatchUpdateBlobs comparison.
//! Build this release client once and use it for both owner binaries. Start
//! each trial with a disposable standard owner, then run
//! `guest-load singleton PORT 1024 1` or `guest-load singleton PORT 1024 4`.
//! RPC percentiles exclude request construction and result verification.
//! Phase wall time includes both and excludes connections, seeding, warming,
//! and the final exact readback. Bytes count the one-way logical payload.
use super::{
    BLOB_BYTES, Blob, CONNECT_TIMEOUT, Client, Deadline, Mode, Result, percentile_ms, run_batch,
};
use serde_json::json;
use std::time::{Duration, Instant};
use tokio::{task::JoinSet, time::timeout};
use tonic::transport::Endpoint;

const USAGE: &str = "guest-load singleton PORT CALLS LANES (128..=4096 CALLS per phase, multiple of 4; LANES 1 or 4)";
const FIRST: u64 = 0x6f77_6e65_7200_0000;
const FIXTURES: usize = 4;
const PHASE_LIMIT: Duration = Duration::from_secs(90);

fn options(args: &[&str]) -> Result<(u16, usize, usize)> {
    let [port, calls, lanes] = args else {
        return Err(USAGE.into());
    };
    let (port, calls, lanes) = (port.parse()?, calls.parse::<usize>()?, lanes.parse()?);
    if port == 0
        || !(128..=4096).contains(&calls)
        || !calls.is_multiple_of(FIXTURES)
        || !matches!(lanes, 1 | FIXTURES)
    {
        return Err(USAGE.into());
    }
    Ok((port, calls, lanes))
}

fn fixture(call: usize) -> usize {
    call % FIXTURES
}

async fn phase(
    clients: &[Client],
    corpus: &[Blob; FIXTURES],
    calls: usize,
    mode: Mode,
) -> Result<serde_json::Value> {
    let lanes = clients.len();
    let states: Vec<_> = clients
        .iter()
        .map(|client| (client.clone(), corpus.clone()))
        .collect();
    let name = if mode == Mode::Verify {
        "warm-read"
    } else {
        "duplicate-write"
    };
    let mut tasks = JoinSet::new();
    let start = Instant::now();
    let deadline = Deadline::now() + PHASE_LIMIT;
    for (lane, (mut client, mut fixtures)) in states.into_iter().enumerate() {
        tasks.spawn(async move {
            let mut samples = Vec::with_capacity(calls / lanes);
            for call in (lane..calls).step_by(lanes) {
                let blob = &mut fixtures[fixture(call)];
                let result = if mode == Mode::Verify {
                    run_batch(
                        &mut client,
                        mode,
                        std::slice::from_mut(blob),
                        deadline,
                        None,
                    )
                    .await
                } else {
                    // run_batch moves the payload into the request. Keep the
                    // precomputed digest and bytes for the next replay.
                    let mut replay = blob.clone();
                    run_batch(
                        &mut client,
                        mode,
                        std::slice::from_mut(&mut replay),
                        deadline,
                        None,
                    )
                    .await
                };
                let (elapsed, _) =
                    result.map_err(|error| format!("{name} lane {lane} call {call}: {error}"))?;
                samples.push(elapsed);
            }
            Ok::<_, String>(samples)
        });
    }
    let mut samples = Vec::with_capacity(calls);
    while let Some(lane) = tasks.join_next().await {
        samples.extend(lane??);
    }
    let wall = start.elapsed().as_secs_f64();
    if samples.len() != calls {
        return Err(format!(
            "{name}: expected {calls} successful RPCs, got {}",
            samples.len()
        )
        .into());
    }
    samples.sort_unstable();
    let bytes = calls * BLOB_BYTES;
    Ok(json!({
        "phase": name,
        "calls": calls,
        "logicalBytes": bytes,
        "elapsedSeconds": wall,
        "callsPerSecond": calls as f64 / wall,
        "logicalBytesPerSecond": bytes as f64 / wall,
        "rpcP50Ms": percentile_ms(&samples, 50),
        "rpcP95Ms": percentile_ms(&samples, 95),
        "rpcP99Ms": percentile_ms(&samples, 99),
    }))
}

pub(super) async fn run(args: &[&str]) -> Result<()> {
    let (port, calls, lanes) = options(args)?;
    let corpus = std::array::from_fn(|slot| Blob::at(FIRST + slot as u64));
    let endpoint =
        Endpoint::from_shared(format!("http://127.0.0.1:{port}"))?.connect_timeout(CONNECT_TIMEOUT);
    let mut clients = Vec::with_capacity(lanes);
    for _ in 0..lanes {
        let channel = timeout(CONNECT_TIMEOUT, endpoint.connect()).await??;
        clients.push(Client::new(channel));
    }

    let deadline = Deadline::now() + PHASE_LIMIT;
    let mut seed = corpus.clone();
    run_batch(&mut clients[0], Mode::Seed, &mut seed, deadline, None).await?;
    for client in &mut clients {
        let mut warm = corpus.clone();
        for blob in &mut warm {
            run_batch(
                client,
                Mode::Verify,
                std::slice::from_mut(blob),
                deadline,
                None,
            )
            .await?;
        }
    }
    let read = phase(&clients, &corpus, calls, Mode::Verify).await?;
    let write = phase(&clients, &corpus, calls, Mode::Seed).await?;
    let deadline = Deadline::now() + PHASE_LIMIT;
    let mut check = corpus;
    run_batch(&mut clients[0], Mode::Verify, &mut check, deadline, None).await?;
    println!(
        "{}",
        json!({
            "workload": "guest-load-singleton-v1",
            "port": port,
            "lanes": lanes,
            "objectBytes": BLOB_BYTES,
            "fixtureCount": FIXTURES,
            "first": FIRST,
            "phases": [read, write],
            "postWriteVerifiedBytes": FIXTURES * BLOB_BYTES,
        })
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn both_lane_counts_replay_the_same_fixture_frequencies() {
        for lanes in [1, 4] {
            let mut hits = [0; 4];
            for lane in 0..lanes {
                for call in (lane..128).step_by(lanes) {
                    hits[fixture(call)] += 1;
                }
            }
            assert_eq!(hits, [32; 4]);
        }
    }

    #[test]
    fn rejects_unbounded_or_uneven_replays() {
        for args in [
            ["0", "128", "1"],
            ["1", "124", "4"],
            ["1", "4097", "4"],
            ["1", "129", "4"],
            ["1", "128", "2"],
        ] {
            assert!(options(&args).is_err());
        }
        assert_eq!(options(&["1", "128", "4"]).unwrap(), (1, 128, 4));
    }
}
