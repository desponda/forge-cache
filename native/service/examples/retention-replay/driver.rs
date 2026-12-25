use crate::{
    Case, Mode, Result,
    evidence::{self, ACTION, BLOCK, CHURN_WRITES, NAMES, WRITES, require},
};
use prost::Message;
use serde_json::{Map, Value, json};
use std::{
    path::Path,
    time::{Duration, Instant},
};
use tokio::{
    signal::unix::{SignalKind, signal},
    task::JoinSet,
    time::timeout,
};

#[path = "driver/owner.rs"]
mod owner;
#[path = "driver/wire.rs"]
mod wire;

use owner::Owner;
use wire::{Blob, Client, Corpus};

const CASE_LIMIT: Duration = Duration::from_secs(180);

pub(super) fn run(
    mode: Mode,
    binary: &Path,
    trials: usize,
    mut emit: impl FnMut(Value) -> Result<()>,
) -> Result<()> {
    require(binary.is_file(), "forge-service must be a regular file")?;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    runtime.block_on(async {
        let mut interrupt = signal(SignalKind::interrupt())?;
        let mut terminate = signal(SignalKind::terminate())?;
        let corpus = Corpus::new(if mode == Mode::Churn { 72 } else { 136 });
        require(
            corpus.action.encoded_len() == ACTION,
            "fixture action size changed",
        )?;
        for index in 0..trials * mode.rows() {
            let trial = index / mode.rows() + 1;
            let case = mode.case(index);
            let record = tokio::select! {
                biased;
                _ = interrupt.recv() => return Err("interrupted by SIGINT".into()),
                _ = terminate.recv() => return Err("interrupted by SIGTERM".into()),
                result = timeout(CASE_LIMIT, replay(binary, &corpus, mode, case, trial)) =>
                    result.map_err(|_| format!("{mode:?} trial {trial} exceeded {CASE_LIMIT:?}"))??,
            };
            emit(record)?;
        }
        Ok(())
    })
}

struct Lane {
    samples: Vec<(usize, u64)>,
    progress: usize,
}

#[derive(Clone, Copy, Default)]
struct Window {
    replies: usize,
    finished: bool,
    reads: usize,
}

struct Write {
    ok: bool,
    ns: u64,
}

fn nanos(duration: Duration) -> u64 {
    u64::try_from(duration.as_nanos()).expect("trial duration is bounded")
}

async fn read_lane(
    client: Client,
    blob: &Blob,
    window: &std::cell::Cell<Window>,
    mode: Mode,
) -> Result<Lane> {
    let mut lane = Lane {
        samples: Vec::new(),
        progress: 0,
    };
    while !window.get().finished {
        let start = Instant::now();
        client.pinned(blob).await?;
        let mut stamp = window.get();
        if stamp.finished {
            break;
        }
        require(
            lane.samples.len() < if mode == Mode::Churn { 16384 } else { 4096 },
            "reader sample budget exceeded",
        )?;
        require(
            stamp.reads < 16384,
            "aggregate reader sample budget exceeded",
        )?;
        lane.samples.push((stamp.reads, nanos(start.elapsed())));
        stamp.reads += 1;
        window.set(stamp);
        if stamp.replies != 0
            && stamp.replies
                < if mode == Mode::Churn {
                    CHURN_WRITES
                } else {
                    WRITES
                }
        {
            lane.progress += 1;
        }
    }
    Ok(lane)
}

async fn upload(
    client: &Client,
    blob: &Blob,
    window: &std::cell::Cell<Window>,
    require_ok: bool,
) -> Result<Write> {
    let start = Instant::now();
    // A wire success is counted before decoding its individual CAS outcome.
    let response = client.update(blob).await?;
    let reply = start.elapsed();
    let mut stamp = window.get();
    stamp.replies += 1;
    window.set(stamp);
    let ok = wire::write_outcome(response, blob, require_ok)?;
    // Churn includes the checked singleton result in its sample. The
    // concurrent pressure profiles stop at transport completion.
    let ns = nanos(if require_ok { start.elapsed() } else { reply });
    Ok(Write { ok, ns })
}

async fn write_all(
    client: &Client,
    blobs: &[Blob],
    window: &std::cell::Cell<Window>,
    mode: Mode,
) -> Result<Vec<Write>> {
    let mut results = Vec::with_capacity(blobs.len());
    if mode == Mode::Churn {
        for blob in blobs {
            results.push(upload(client, blob, window, true).await?);
        }
    } else {
        for wave in blobs.as_chunks::<4>().0 {
            let (a, b, c, d) = tokio::try_join!(
                upload(client, &wave[0], window, false),
                upload(client, &wave[1], window, false),
                upload(client, &wave[2], window, false),
                upload(client, &wave[3], window, false),
            )?;
            results.extend([a, b, c, d]);
        }
    }
    Ok(results)
}

async fn measure(
    client: &Client,
    corpus: &Corpus,
    mode: Mode,
    readers: usize,
) -> Result<(u64, Vec<Write>, Vec<Lane>)> {
    let pinned = &corpus.blobs[0];
    let mut warmup = JoinSet::new();
    for _ in 0..readers {
        let client = client.clone();
        let pinned = pinned.clone();
        warmup.spawn(async move { client.pinned(&pinned).await });
    }
    while let Some(result) = warmup.join_next().await {
        result??;
    }

    let window = std::cell::Cell::new(Window::default());
    let start = Instant::now();
    let writer = async {
        let results = write_all(client, &corpus.blobs[8..], &window, mode).await?;
        let elapsed = nanos(start.elapsed());
        let mut state = window.get();
        state.finished = true;
        window.set(state);
        Ok::<_, Box<dyn std::error::Error + Send + Sync>>((elapsed, results))
    };
    // Fixed joined lanes preserve a single HTTP/2 channel and avoid detached
    // RPC tasks. A read already in flight must still verify its exact reply.
    let reader_window = &window;
    let read = |lane| async move {
        if lane < readers {
            read_lane(client.clone(), pinned, reader_window, mode)
                .await
                .map(Some)
        } else {
            Ok(None)
        }
    };
    let ((elapsed, results), a, b, c, d) =
        tokio::try_join!(writer, read(0), read(1), read(2), read(3))?;
    require(
        window.get().replies == results.len() && elapsed > 0,
        "incomplete measurement",
    )?;
    let lanes: Vec<_> = [a, b, c, d].into_iter().flatten().collect();
    Ok((elapsed, results, lanes))
}

async fn audit(
    client: &Client,
    corpus: &Corpus,
    mode: Mode,
    results: &[bool],
    pressure: bool,
) -> Result<Vec<usize>> {
    let blobs = &corpus.blobs;
    let hits = if mode == Mode::Churn {
        client
            .exact_presence(&[&blobs[0], &blobs[69], &blobs[70], &blobs[71]], &[])
            .await?;
        client
            .exact_presence(&blobs[65..69].iter().collect::<Vec<_>>(), &[])
            .await?;
        for chunk in blobs[1..65].chunks(4) {
            client
                .exact_presence(&[], &chunk.iter().collect::<Vec<_>>())
                .await?;
        }
        Vec::new()
    } else {
        let mut hits = Vec::new();
        for (group, chunk) in blobs.as_chunks::<4>().0.iter().enumerate() {
            for (index, found) in client
                .read(&chunk.iter().collect::<Vec<_>>())
                .await?
                .into_iter()
                .enumerate()
            {
                if found {
                    hits.push(group * 4 + index);
                }
            }
        }
        require(
            hits.iter().all(|&id| id < 8 || results[id - 8]),
            "refused key became readable",
        )?;
        let eligible: Vec<_> = (1..blobs.len())
            .filter(|&id| id < 8 || results[id - 8])
            .collect();
        let retain = if pressure {
            &eligible[eligible.len() - 7..]
        } else {
            &eligible[..]
        };
        let wave = |id| if id < 8 { id } else { 8 + (id - 8) / 4 };
        require(
            hits.iter()
                .copied()
                .map(wave)
                .eq(std::iter::once(0).chain(retain.iter().copied().map(wave))),
            "exact reads disagree with expected FIFO survivor waves",
        )?;
        hits
    };
    client.verify_action(corpus).await?;
    Ok(hits)
}

fn counters(body: &str) -> Result<Map<String, Value>> {
    // A new retention outcome must not vanish when projecting named
    // samples into evidence. Each of the expected names occurs once.
    require(
        body.lines()
            .filter(|line| line.starts_with("forge_cache_retention_"))
            .count()
            == NAMES.len(),
        "unexpected retention counter set",
    )?;
    NAMES
        .into_iter()
        .map(|key| {
            let prefix = if matches!(key, "inspections" | "candidates" | "rotations") {
                format!("forge_cache_retention_{key}_total ")
            } else {
                format!("forge_cache_retention_items_total{{outcome=\"{key}\"}} ")
            };
            let mut found = body.lines().filter_map(|line| line.strip_prefix(&prefix));
            let value = found
                .next()
                .ok_or_else(|| format!("missing retention counter {key}"))?;
            require(
                found.next().is_none()
                    && !value.is_empty()
                    && value.bytes().all(|b| b.is_ascii_digit()),
                "malformed or repeated retention counter",
            )?;
            Ok((key.to_owned(), json!(value.parse::<u64>()?)))
        })
        .collect()
}

#[test]
fn retention_samples_cannot_disappear_before_evidence_validation() {
    let sample = NAMES
        .map(|name| match name {
            "inspections" | "candidates" | "rotations" => {
                format!("forge_cache_retention_{name}_total 0\n")
            }
            _ => format!("forge_cache_retention_items_total{{outcome=\"{name}\"}} 0\n"),
        })
        .concat();
    assert_eq!(counters(&sample).unwrap().len(), NAMES.len());
    for extra in [
        "forge_cache_retention_items_total{outcome=\"io_error\"} 1",
        "forge_cache_retention_retries_total 3",
        "forge_cache_retention_items_total{outcome=\"invalid\"} 0",
    ] {
        assert!(counters(&format!("{sample}{extra}")).is_err(), "{extra}");
    }
}

fn upload_counters(body: &str) -> Vec<&str> {
    body.lines()
        .filter(|line| line.starts_with("forge_cache_upload_"))
        .collect()
}

// Match the driver's historical coarse online counter checks. The checker
// separately derives the exact number of tail uses, gaps and inspections.
fn live_counts(
    metrics: &Map<String, Value>,
    mode: Mode,
    case: Case,
    succeeded: usize,
    total: usize,
) -> Result<()> {
    let count = |key: &str| metrics[key].as_u64().unwrap_or(u64::MAX);
    let replaced = if case.pressure { succeeded as u64 } else { 0 };
    require(
        count("stored") == if case.pressure { 8 } else { 136 }
            && count("tail").checked_add(count("gap")) == Some(replaced)
            && count("full") == (total - succeeded) as u64
            && count("invalid") == 0,
        "unexpected admission counters",
    )?;
    let inspections = count("inspections");
    let rotations = count("rotations");
    let candidates = count("candidates");
    require(
        candidates.checked_add(rotations) == Some(inspections),
        "wrong inspection accounting",
    )?;
    if mode == Mode::Churn {
        require(
            inspections == 74 && rotations <= 10 && (case.second_chance || rotations == 0),
            "unexpected churn inspection bound",
        )
    } else {
        require(
            rotations == 0 && (replaced..=4 * total as u64).contains(&candidates),
            "unexpected pressure inspection bound",
        )
    }
}

async fn replay(
    binary: &Path,
    corpus: &Corpus,
    mode: Mode,
    case: Case,
    trial: usize,
) -> Result<Value> {
    let store = owner::StoreDir::new()?;
    let service = Owner::start(binary, &store, mode, case).await?;
    let client = Client::connect(service.address).await?;
    for blob in &corpus.blobs[..8] {
        wire::write_outcome(client.update(blob).await?, blob, true)?;
    }
    client.put_action(corpus).await?;
    let before = if mode == Mode::Mixed {
        let metrics = service.metrics().await?;
        live_counts(&counters(&metrics)?, mode, case, 0, 0)?;
        Some(metrics)
    } else {
        None
    };
    let (elapsed, writes, lanes) = measure(&client, corpus, mode, case.readers).await?;
    let result: Vec<_> = writes.iter().map(|write| write.ok).collect();
    let succeeded = result.iter().filter(|&&ok| ok).count();
    require(
        case.pressure || succeeded == WRITES,
        "append refused an upload",
    )?;
    let peak = if mode == Mode::Pressure {
        None
    } else {
        service.peak_rss()?
    };
    let metrics_body = service.metrics().await?;
    let metrics = counters(&metrics_body)?;
    live_counts(&metrics, mode, case, succeeded, writes.len())?;
    let hits = audit(&client, corpus, mode, &result, case.pressure).await?;
    drop(client);
    service.stop().await?;

    let service = Owner::start(binary, &store, mode, case).await?;
    let client = Client::connect(service.address).await?;
    let reopened = audit(&client, corpus, mode, &result, case.pressure).await?;
    require(reopened == hits, "exact survivor set changed after reopen")?;
    drop(client);
    service.stop().await?;

    let mut report = json!({"version": 1, "trial": trial, "capacity_bytes": evidence::capacity(case.pressure),
        "elapsed_ns": elapsed, "metrics": metrics, "verified_reopen": true});
    let write_times: Vec<_> = writes.iter().map(|write| write.ns).collect();
    if mode == Mode::Churn {
        let mut read_samples: Vec<_> = lanes
            .iter()
            .flat_map(|lane| lane.samples.iter().copied())
            .collect();
        read_samples.sort_unstable_by_key(|&(ordinal, _)| ordinal);
        let read_times: Vec<_> = read_samples.into_iter().map(|(_, ns)| ns).collect();
        report["policy"] = json!(case.policy());
        report["readers"] = json!(case.readers);
        report["block_bytes"] = json!(BLOCK);
        report["blob_bytes"] = json!(2 * BLOCK);
        report["action_bytes"] = json!(ACTION);
        report["peak_rss_kib"] = json!(peak);
        report["write"] = evidence::timing(&write_times, elapsed);
        report["read"] = evidence::timing(&read_times, elapsed);
        report["progress"] = json!(lanes.iter().map(|lane| lane.progress).collect::<Vec<_>>());
    } else {
        report["mode"] = json!(case.pressure_label());
        report["writers"] = json!(4);
        report["succeeded"] = json!(succeeded);
        report["rejected"] = json!(WRITES - succeeded);
        report["successes_per_second"] = json!(succeeded as f64 * 1e9 / elapsed as f64);
        report["results"] = json!(
            writes
                .iter()
                .map(|write| json!({"ok": write.ok, "ns": write.ns}))
                .collect::<Vec<_>>()
        );
        report["survivor_indices"] = json!(hits);
        report
            .as_object_mut()
            .ok_or("invalid report object")?
            .extend(evidence::ranks(&write_times, false));
        if let Some(before) = &before {
            report["readers"] = json!(case.readers);
            report["lanes"] = json!(
                lanes
                    .iter()
                    .map(|lane| json!({"samples_ns": lane.samples.iter().map(|&(_, ns)| ns).collect::<Vec<_>>(), "progress": lane.progress}))
                    .collect::<Vec<_>>()
            );
            report["peak_rss_kib"] = json!(peak);
            report["upload_before"] = json!(upload_counters(before));
            report["upload"] = json!(upload_counters(&metrics_body));
        }
    }
    Ok(report)
}
