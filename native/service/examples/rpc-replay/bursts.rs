use crate::{
    CLIENT, Result,
    rpc::{self, Blob, Cas},
    support::{Service, TestRoot},
};
use serde_json::{Value, json};
use std::{
    io,
    net::SocketAddrV4,
    os::unix::process::ExitStatusExt,
    path::Path,
    process::Command,
    time::{Duration, Instant},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    time::timeout,
};

const SIZE: [usize; 2] = [4096, 1 << 20];
const SEED: u32 = 42;
const START: Duration = Duration::from_secs(10);
const METRICS_LIMIT: u64 = 64 << 10;
const COUNTERS: [&str; 3] = [
    "forge_cache_batch_read_blobs_calls_total{outcome=\"ok\"} ",
    "forge_cache_batch_read_blobs_items_total{outcome=\"hit\"} ",
    "forge_cache_batch_read_blobs_verified_bytes_total ",
];

fn counters(body: &str) -> Result<[u64; 3]> {
    let mut values = [0; 3];
    for (prefix, value) in COUNTERS.into_iter().zip(&mut values) {
        let mut matches = body.lines().filter_map(|line| line.strip_prefix(prefix));
        *value = matches
            .next()
            .ok_or_else(|| format!("missing counter {prefix}"))?
            .parse()?;
        if matches.next().is_some() || *value > 9_007_199_254_740_991 {
            return Err(format!("duplicate or out of range counter {prefix}").into());
        }
    }
    Ok(values)
}

fn metrics_response(bytes: &[u8]) -> Result<[u64; 3]> {
    let (header, body) = std::str::from_utf8(bytes)?
        .split_once("\r\n\r\n")
        .ok_or("malformed metrics response")?;
    let mut headers = header.lines();
    let status: Vec<_> = headers
        .next()
        .ok_or("missing metrics status")?
        .split_ascii_whitespace()
        .take(2)
        .collect();
    if !matches!(status.as_slice(), ["HTTP/1.0" | "HTTP/1.1", "200"]) {
        return Err("owner metrics did not return HTTP 200".into());
    }
    let mut lengths = headers.filter_map(|line| {
        let (name, length) = line.split_once(':')?;
        name.eq_ignore_ascii_case("content-length")
            .then(|| length.trim().parse::<usize>())
    });
    if lengths.next().transpose()? != Some(body.len()) || lengths.next().is_some() {
        return Err("incomplete or ambiguous metrics body".into());
    }
    counters(body)
}

async fn metrics(address: SocketAddrV4) -> Result<[u64; 3]> {
    timeout(Duration::from_secs(5), async {
        let mut stream = TcpStream::connect(address).await?;
        stream
            .write_all(
                format!("GET /metrics HTTP/1.0\r\nHost: {address}\r\nConnection: close\r\n\r\n")
                    .as_bytes(),
            )
            .await?;
        let mut bytes = Vec::new();
        stream
            .take(METRICS_LIMIT + 1)
            .read_to_end(&mut bytes)
            .await?;
        if bytes.len() as u64 > METRICS_LIMIT {
            return Err("metrics exceeded capture limit".into());
        }
        metrics_response(&bytes)
    })
    .await?
}

fn tally(before: [u64; 3], after: [u64; 3], size: usize, same: bool) -> Result<[u64; 3]> {
    let mut delta = [0; 3];
    for ((change, previous), current) in delta.iter_mut().zip(before).zip(after) {
        *change = current
            .checked_sub(previous)
            .ok_or("owner metric regressed")?;
    }
    let [calls, hits, bytes] = delta;
    if !(32..=128).contains(&calls)
        || (!same && calls != 128)
        || hits != calls
        || bytes != calls * size as u64
    {
        return Err(format!("unexpected owner calls/hits/bytes: {delta:?}").into());
    }
    Ok(delta)
}

fn indices(burst: usize, same: bool) -> [usize; 4] {
    std::array::from_fn(|lane| (burst + if same { 0 } else { lane }) % 4)
}

async fn singleton(mut cas: Cas, item: &Blob) -> Result<f64> {
    rpc::call(&mut cas, std::slice::from_ref(item), false, true).await
}

async fn burst(cas: &Cas, set: &[Blob; 4], index: usize, same: bool) -> Result<[f64; 4]> {
    let [a, b, c, d] = indices(index, same);
    let (a, b, c, d) = tokio::try_join!(
        singleton(cas.clone(), &set[a]),
        singleton(cas.clone(), &set[b]),
        singleton(cas.clone(), &set[c]),
        singleton(cas.clone(), &set[d]),
    )?;
    Ok([a, b, c, d])
}

async fn measure(
    cas: &Cas,
    address: SocketAddrV4,
    set: &[Blob; 4],
    size: usize,
    same: bool,
) -> Result<Value> {
    for index in 0..4 {
        burst(cas, set, index, same).await?;
    }
    let mut times = Vec::with_capacity(128);
    let before = metrics(address).await?;
    let start = Instant::now();
    for index in 0..32 {
        times.extend(burst(cas, set, index, same).await?);
    }
    let elapsed = rpc::milliseconds(start.elapsed());
    let [calls, hits, bytes] = tally(before, metrics(address).await?, size, same)?;
    times.sort_unstable_by(f64::total_cmp);
    Ok(json!({
        "mode": if same { "same" } else { "distinct" }, "size": size, "n": times.len(), "elapsed": elapsed,
        "p50": rpc::percentile(&times, 50), "p95": rpc::percentile(&times, 95),
        "p99": rpc::percentile(&times, 99), "calls": calls, "hits": hits, "bytes": bytes,
    }))
}

async fn stop(mut service: Service) -> Result<()> {
    // Let the dropped channels' transport workers run during server drain.
    let exit = tokio::task::spawn_blocking(move || {
        match service.wait(Duration::ZERO) {
            Err(error) if error.kind() == io::ErrorKind::TimedOut => {}
            Err(error) => return Err(error),
            Ok(exit) => {
                return Err(io::Error::other(format!(
                    "service exited before shutdown: {exit:?}"
                )));
            }
        }
        service.terminate(Duration::from_secs(3))
    })
    .await??;
    if !exit.status.success() && exit.status.signal() != Some(15) {
        return Err(format!("unexpected service shutdown: {exit:?}").into());
    }
    Ok(())
}

pub async fn run(binary: &Path) -> Result<Value> {
    let binary = binary.canonicalize()?;
    if !binary.is_file() {
        return Err("expected a regular forge-service executable".into());
    }
    let root = TestRoot::new()?;
    let store = root.store("owner")?;
    let share = std::env::var("FORGE_SHARE_READS").unwrap_or_else(|_| "0".to_owned());
    let mut owner_cmd = Command::new(&binary);
    owner_cmd
        .current_dir(&store)
        .arg(&store)
        .arg("0")
        .env("FORGE_INVENTORY_PORT", "0");
    let owner = root.start(owner_cmd, START)?;
    let address = owner
        .ready
        .inventory
        .ok_or("owner did not announce an inventory listener")?;
    if address == owner.ready.address {
        return Err("owner inventory overlaps its RPC endpoint".into());
    }
    let mut frontend_cmd = Command::new(&binary);
    frontend_cmd.current_dir(&store).env_clear().args([
        "frontend",
        &owner.ready.address.port().to_string(),
        "0",
    ]);
    if let Some(path) = std::env::var_os("PATH") {
        frontend_cmd.env("PATH", path);
    }
    if let Some(value) = std::env::var_os("FORGE_SHARE_READS") {
        frontend_cmd.env("FORGE_SHARE_READS", value);
    }
    let frontend = root.start(frontend_cmd, START)?;
    if frontend.ready.inventory.is_some() {
        return Err("frontend announced an unexpected inventory listener".into());
    }
    let mut direct = rpc::connect(owner.ready.address.port())?;
    let cas = rpc::connect(frontend.ready.address.port())?;

    let mut state = SEED;
    let fixtures = SIZE.map(|size| std::array::from_fn::<_, 4, _>(|_| rpc::blob(&mut state, size)));
    for item in fixtures.iter().flatten() {
        rpc::call(&mut direct, std::slice::from_ref(item), true, true).await?;
    }

    let mut cells = Vec::with_capacity(4);
    for (i, set) in fixtures.iter().enumerate() {
        for same in [i == 0, i != 0] {
            cells.push(measure(&cas, address, set, SIZE[i], same).await?);
        }
    }
    drop(cas);
    drop(direct);
    stop(frontend).await?;
    stop(owner).await?;
    // Historical burst reports contain timings and owner metrics. CPU samples
    // from the separate owner + frontend harness are outside this schema.
    Ok(json!({
        "shareReads": share, "workload": "frontend-bursts-v1", "node": CLIENT,
        "seed": SEED, "timeUnit": "ms", "cells": cells,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(flavor = "current_thread")]
    async fn shutdown_keeps_the_client_runtime_running_during_drain() -> Result<()> {
        let root = TestRoot::new()?;
        let dir = root.store("shutdown")?;
        let mut command = Command::new("/bin/sh");
        command
            .arg("-c")
            .arg(
                r#"
                trap '
                    touch "$1/draining" || exit 1
                    i=0
                    while [ "$i" -lt 100 ]; do
                        [ ! -f "$1/client-closed" ] || exit 0
                        i=$((i+1))
                        sleep .02
                    done
                    exit 1
                ' TERM
                printf '127.0.0.1:12345\n'
                while :; do sleep .02; done
                "#,
            )
            .arg("shutdown-fixture")
            .arg(&dir);
        // The mock announces readiness but opens no socket. It only exits
        // successfully after a runtime task responds to its drain marker.
        let child = root.start(command, START)?;
        let client = tokio::spawn(async move {
            timeout(Duration::from_secs(3), async {
                while !dir.join("draining").exists() {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                std::fs::write(dir.join("client-closed"), b"")
            })
            .await
            .map_err(io::Error::other)?
        });
        stop(child).await?;
        client.await??;
        Ok(())
    }

    #[test]
    fn burst_payload_stream_continues_across_sizes() {
        let mut state = SEED;
        for (size, first, last) in [
            (
                4096,
                "ec20a2442c98c007b8c12e1901ecd2963afa3898384b039bb46e27ed37ad0028",
                "fdc458e8216caa9b8d6cfc69a6102b92d93764487bde74f5415a7a79746a15e1",
            ),
            (
                1 << 20,
                "c8cf3b11f1bafe78252bf7ea401dbd11812d28167696416f7b0701743857a510",
                "563b0d54ea0b7f947845153c2add84e1a45a1c309b605d7a18ad6af09483e82c",
            ),
        ] {
            let hashes =
                std::array::from_fn::<_, 4, _>(|_| rpc::blob(&mut state, size).digest.hash);
            assert_eq!(hashes[0], first);
            assert_eq!(hashes[3], last);
        }
    }

    #[test]
    fn burst_geometry_and_owner_delta_match_the_reference() {
        assert_eq!(indices(3, true), [3; 4]);
        assert_eq!(indices(3, false), [3, 0, 1, 2]);
        let before = [10, 9, 10_000];
        let after = |calls: u64, hits: u64, bytes: u64| [10 + calls, 9 + hits, 10_000 + bytes];
        assert_eq!(
            tally(before, after(32, 32, 32 * 4096), 4096, true).unwrap(),
            [32, 32, 32 * 4096]
        );
        for bad in [
            after(31, 31, 31 * 4096),
            after(129, 129, 129 * 4096),
            after(128, 127, 128 * 4096),
            after(128, 128, 128 * 4096 - 1),
            [9, 9, 10_000],
        ] {
            assert!(tally(before, bad, 4096, true).is_err());
        }
        assert!(tally(before, after(127, 127, 127 * 4096), 4096, false).is_err());
        assert!(tally(before, after(128, 128, 128 * 4096), 4096, false).is_ok());
    }

    #[test]
    fn metrics_require_a_complete_success_with_unique_integer_samples() {
        let body = format!(
            "{}123\n{}119\n{}123456\n",
            COUNTERS[0], COUNTERS[1], COUNTERS[2]
        );
        let response =
            |status, len| format!("HTTP/1.1 {status}\r\nContent-Length: {len}\r\n\r\n{body}");
        assert_eq!(
            metrics_response(response("200 OK", body.len()).as_bytes()).unwrap(),
            [123, 119, 123456]
        );
        assert!(metrics_response(response("303 Redirect", body.len()).as_bytes()).is_err());
        assert!(metrics_response(response("200 OK", body.len() + 1).as_bytes()).is_err());
        assert!(counters(&format!("{body}{}1\n", COUNTERS[1])).is_err());
        assert!(counters(&body.replace("119", "-1")).is_err());
        assert!(counters(&body.replace("119", "9007199254740992")).is_err());
    }
}
