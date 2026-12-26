//! Verify cold fills and resident reads through a fresh, disposable frontend.
use crate::{
    continuity::Canary,
    dashboard,
    evidence::{Artifact, Result},
    process::{self, Process},
    runner::{Scratch, command},
};
use std::{
    fs::File,
    io::Read,
    net::{Ipv4Addr, SocketAddrV4},
    path::Path,
    time::{Duration, Instant},
};

const RAM_BYTES: usize = 1 << 20;
const MAX_ARTIFACT: usize = 64 << 10;
const WARM_ROUNDS: u64 = 8;
const STARTUP: Duration = Duration::from_secs(5);
const METRICS_TIMEOUT: Duration = Duration::from_secs(2);
const READY_LIMIT: u64 = 64;

/// The caller supplies one artifact from each independently verified owner group.
pub(super) fn prove(
    root: &Path,
    service: &Path,
    router: SocketAddrV4,
    files: [&Artifact; 3],
) -> Result<()> {
    if *router.ip() != Ipv4Addr::LOCALHOST || router.port() == 0 {
        return Err("recovery frontend requires a router on 127.0.0.1 with a nonzero port".into());
    }
    let bytes = artifact_bytes(files)?;
    let scratch = Scratch::new(root)?;
    let stdout = scratch.path().join("frontend.stdout");
    let stderr = scratch.path().join("frontend.stderr");
    let mut launch = command(service, root);
    launch
        .args(["frontend", &router.port().to_string(), "0"])
        .env("FORGE_FRONTEND_RAM_BYTES", RAM_BYTES.to_string())
        .env("FORGE_FRONTEND_RAM_ADMISSION", "first-hit")
        .env("FORGE_FRONTEND_METRICS_PORT", "0");
    let mut child = Process::start(launch, "recovery frontend", &stdout, Some(&stderr))?;
    let result = check(&mut child, &stdout, router, files, bytes);
    let result = match (result, child.stop()) {
        (result, Ok(())) | (Ok(()), result) => result,
        (Err(error), Err(cleanup)) => Err(format!("{error}; {cleanup}")),
    };
    result.map_err(|error| process::with_log(process::with_log(error, &stdout), &stderr))?;
    println!(
        "Recovery frontend verified 3 cold fills and 24 RAM hits, retaining 3 artifacts ({bytes} bytes) with zero failures."
    );
    Ok(())
}

fn artifact_bytes(files: [&Artifact; 3]) -> Result<u64> {
    let mut bytes = 0;
    for (i, file) in files.iter().enumerate() {
        if !(1..=MAX_ARTIFACT).contains(&file.bytes)
            || file.sha256.len() != 64
            || !file
                .sha256
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            || files[..i].iter().any(|prior| prior.sha256 == file.sha256)
        {
            return Err(
                "expected three distinct nonempty fixture artifacts of at most 64 KiB".into(),
            );
        }
        bytes += file.bytes as u64;
    }
    Ok(bytes)
}

fn check(
    child: &mut Process,
    stdout: &Path,
    router: SocketAddrV4,
    files: [&Artifact; 3],
    bytes: u64,
) -> Result<()> {
    let (rpc, metrics) = ready(child, stdout, router)?;
    Metrics::read(metrics)?.expect("initial", Metrics::default())?;
    // Each distinct artifact opens a fresh connection to this frontend. A
    // Canary keeps that connection and verifies the entire terminal stream.
    let [a, b, c] = files;
    let clients = [
        Canary::open(rpc, a)?,
        Canary::open(rpc, b)?,
        Canary::open(rpc, c)?,
    ];
    for client in &clients {
        child.require_running()?;
        client
            .check()
            .map_err(|error| format!("cold frontend read: {error}"))?;
    }
    let cold = Metrics {
        bytes,
        keys: 3,
        misses: 3,
        fills: 3,
        ..Metrics::default()
    };
    Metrics::read(metrics)?.expect("after cold reads", cold)?;

    for _ in 0..WARM_ROUNDS {
        for client in &clients {
            child.require_running()?;
            client
                .check()
                .map_err(|error| format!("warm frontend read: {error}"))?;
        }
    }
    Metrics::read(metrics)?.expect(
        "after warm reads",
        Metrics {
            hits: 3 * WARM_ROUNDS,
            ..cold
        },
    )?;
    child.require_running()
}

fn ready(
    child: &mut Process,
    stdout: &Path,
    router: SocketAddrV4,
) -> Result<(SocketAddrV4, SocketAddrV4)> {
    let deadline = Instant::now() + STARTUP;
    loop {
        child.require_running()?;
        let mut bytes = Vec::new();
        File::open(stdout)
            .and_then(|file| file.take(READY_LIMIT + 1).read_to_end(&mut bytes))
            .map_err(|error| format!("read frontend announcement: {error}"))?;
        if bytes.len() as u64 > READY_LIMIT {
            return Err("frontend announcement exceeds 64 bytes".into());
        }
        if bytes.contains(&b'\n') {
            return announcement(&bytes, router);
        }
        if Instant::now() >= deadline {
            return Err("frontend startup timed out".into());
        }
        process::pause(deadline);
    }
}

fn announcement(bytes: &[u8], router: SocketAddrV4) -> Result<(SocketAddrV4, SocketAddrV4)> {
    let (rpc, metrics) = bytes
        .strip_suffix(b"\n")
        .and_then(|line| std::str::from_utf8(line).ok())
        .and_then(|line| line.split_once(" metrics="))
        .ok_or("expected one frontend RPC and metrics announcement")?;
    let parse = |text: &str| {
        text.parse::<SocketAddrV4>()
            .ok()
            .filter(|address| {
                *address.ip() == Ipv4Addr::LOCALHOST
                    && address.port() != 0
                    && *address != router
                    && address.to_string() == text
            })
            .ok_or_else(|| format!("invalid frontend endpoint {text:?}"))
    };
    let (rpc, metrics) = (parse(rpc)?, parse(metrics)?);
    if rpc == metrics {
        return Err("frontend RPC and metrics share an endpoint".into());
    }
    Ok((rpc, metrics))
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Metrics {
    bytes: u64,
    keys: u64,
    hits: u64,
    misses: u64,
    fills: u64,
    failures: u64,
    evictions: u64,
    joins: u64,
}

impl Metrics {
    fn read(address: SocketAddrV4) -> Result<Self> {
        let (status, body) = dashboard::get(address, "/metrics", METRICS_TIMEOUT)?;
        if status != 200 {
            return Err(format!("frontend metrics returned HTTP {status}"));
        }
        Self::parse(std::str::from_utf8(&body).map_err(|_| "frontend metrics are not UTF-8")?)
    }

    fn parse(body: &str) -> Result<Self> {
        const NAMES: [&str; 8] = [
            "resident_bytes",
            "resident_keys",
            "hits_total",
            "misses_total",
            "verified_fills_total",
            "failures_total",
            "evictions_total",
            "coalesced_joins_total",
        ];
        let mut samples = [None; NAMES.len()];
        for line in body
            .lines()
            .filter(|line| !line.is_empty() && !line.starts_with('#'))
        {
            let (name, value) = line
                .strip_prefix("forge_cache_frontend_ram_")
                .and_then(|line| line.split_once(' '))
                .ok_or("malformed frontend RAM sample")?;
            let position = NAMES
                .iter()
                .position(|&known| known == name)
                .ok_or_else(|| format!("unexpected frontend RAM metric {name}"))?;
            let count = value
                .parse::<u64>()
                .ok()
                .filter(|count| count.to_string() == value)
                .ok_or_else(|| format!("invalid frontend RAM count for {name}"))?;
            if samples[position].replace(count).is_some() {
                return Err(format!("duplicate frontend RAM metric {name}"));
            }
        }
        let [
            Some(bytes),
            Some(keys),
            Some(hits),
            Some(misses),
            Some(fills),
            Some(failures),
            Some(evictions),
            Some(joins),
        ] = samples
        else {
            return Err("incomplete frontend RAM metrics".into());
        };
        Ok(Self {
            bytes,
            keys,
            hits,
            misses,
            fills,
            failures,
            evictions,
            joins,
        })
    }

    fn expect(self, phase: &str, expected: Self) -> Result<()> {
        if self != expected {
            return Err(format!(
                "frontend metrics {phase}: expected {expected:?}, found {self:?}"
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "hot/tests.rs"]
mod tests;
