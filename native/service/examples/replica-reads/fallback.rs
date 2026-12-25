use super::{
    Blob, Result, check, describe, distribution,
    fixture::{Fixture, Node, Profile, stop_all},
    nanos, remaining, run_capped,
    wire_client::{CANCELLED, EXHAUSTED, NOT_FOUND, OK, ReadResult},
};
use serde_json::{Value, json};
use std::{
    net::SocketAddrV4,
    path::Path,
    time::{Duration, Instant},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    time::{sleep, timeout},
};

const CASE: Duration = Duration::from_secs(65);
const POLL: Duration = Duration::from_millis(20);
const METRICS_LIMIT: usize = 8192;
const TRANSFERS: usize = 4;

fn hot() -> Blob {
    Blob::new(
        (0usize..160001)
            .map(|i| (i * 11 + (i >> 12)) as u8)
            .collect::<Vec<_>>(),
    )
}

fn sole() -> Blob {
    Blob::new(b"valid bytes on the deferred owner only".as_slice())
}

fn order(pair: usize) -> [bool; 2] {
    let fallback_first = pair % 2 == 1;
    [fallback_first, !fallback_first]
}

#[derive(Debug)]
struct Counters {
    attempts: [u64; 3],
    selected: [u64; 3],
    deadlines: [u64; 3],
}

fn parse_metrics(body: &str) -> Result<Counters> {
    fn counter(body: &str, name: &str) -> Result<[u64; 3]> {
        let mut values = [0; 3];
        for (peer, value) in values.iter_mut().enumerate() {
            let prefix = format!("forge_mirror_{name}_total{{group=\"0\",peer=\"{peer}\"}} ");
            let mut series = body.lines().filter_map(|line| line.strip_prefix(&prefix));
            let line = series
                .next()
                .ok_or_else(|| format!("missing mirror metric {name} for peer {peer}"))?;
            check!(
                series.next().is_none()
                    && !line.is_empty()
                    && line.bytes().all(|b| b.is_ascii_digit()),
                "malformed mirror metric {name} for peer {peer}"
            );
            *value = line.parse()?;
        }
        Ok(values)
    }
    Ok(Counters {
        attempts: counter(body, "read_attempts")?,
        selected: counter(body, "read_selected_items")?,
        deadlines: counter(body, "deadline_failures")?,
    })
}

async fn metrics(router: &Node) -> Result<Counters> {
    let address = router.metrics.ok_or("missing router inventory endpoint")?;
    timeout(Duration::from_secs(1), scrape(address))
        .await
        .map_err(|_| "router metrics deadline")?
}

async fn scrape(address: SocketAddrV4) -> Result<Counters> {
    let mut socket = TcpStream::connect(address).await?;
    socket
        .write_all(format!("GET /metrics HTTP/1.0\r\nHost: {address}\r\n\r\n").as_bytes())
        .await?;
    let mut response = Vec::new();
    const MAX_RESPONSE: usize = METRICS_LIMIT + 4096;
    socket
        .take((MAX_RESPONSE + 1) as u64)
        .read_to_end(&mut response)
        .await?;
    check!(
        response.len() <= MAX_RESPONSE,
        "router metrics response exceeded its limit"
    );
    let (headers, body) = std::str::from_utf8(&response)?
        .split_once("\r\n\r\n")
        .ok_or("invalid metrics HTTP response")?;
    let mut headers = headers.lines();
    let status = headers.next().ok_or("missing metrics HTTP status")?;
    check!(
        matches!(status.split_whitespace().nth(1), Some("200")),
        "metrics HTTP response: {status}"
    );
    let content_len = headers
        .filter_map(|line| line.split_once(':'))
        .find_map(|(key, value)| {
            key.eq_ignore_ascii_case("content-length")
                .then(|| value.trim().parse::<usize>())
        })
        .transpose()?;
    check!(
        body.len() < METRICS_LIMIT && content_len == Some(body.len()),
        "wrong or oversized metrics response body"
    );
    parse_metrics(body)
}

fn delta(after: [u64; 3], before: [u64; 3]) -> Result<[u64; 3]> {
    let mut result = [0; 3];
    for (i, slot) in result.iter_mut().enumerate() {
        *slot = after[i]
            .checked_sub(before[i])
            .ok_or("mirror counter decreased")?;
    }
    Ok(result)
}

fn total(values: [u64; 3]) -> Result<u64> {
    values.into_iter().try_fold(0u64, |sum, value| {
        sum.checked_add(value)
            .ok_or("mirror counter overflow")
            .map_err(Into::into)
    })
}

async fn wait_for_attempts(
    router: &Node,
    before: [u64; 3],
    budget: Duration,
    matches: impl Fn([u64; 3]) -> Result<bool>,
    failure: &str,
) -> Result<()> {
    let until = Instant::now() + budget;
    timeout(remaining(until)?, async {
        loop {
            if matches(delta(metrics(router).await?.attempts, before)?)? {
                return Ok(());
            }
            sleep(POLL).await;
        }
    })
    .await
    .map_err(|_| failure)?
}

fn port_group(owners: &[Node]) -> Result<[[u16; 3]; 1]> {
    let [first, second, third] = owners else {
        return Err("expected three fallback owners".into());
    };
    Ok([[first.port, second.port, third.port]])
}

async fn warm(router: &Node, blob: &Blob) -> Result<()> {
    for _ in 0..3 {
        router
            .client
            .stream(blob, 0, blob.data.len())
            .verified()
            .await?;
    }
    check!(
        metrics(router).await?.attempts == [1, 1, 1],
        "warm reads did not rotate across all three owners"
    );
    Ok(())
}

struct Trial {
    enabled: bool,
    result: ReadResult,
    attempts: [u64; 3],
    selected: [u64; 3],
    deadlines: [u64; 3],
}

impl Trial {
    fn raw(&self) -> Value {
        json!({
            "enabled": self.enabled, "code": self.result.code, "firstMs": self.result.first_ms,
            "bytes": self.result.bytes, "ms": self.result.ms,
            "attempts": self.attempts, "selected": self.selected, "ownerDeadlines": self.deadlines,
        })
    }

    fn check(&self) -> Result<()> {
        check!(
            self.attempts == [1, 1, 0] && self.selected == [0, 1, 0],
            "wrong replica attempts or selection: {}",
            self.raw()
        );
        let first = self.result.first_ms.ok_or("no first verified bytes")?;
        if self.enabled {
            check!(
                first < 1500.0,
                "first verified byte exceeded 1.5 s with fallback: {first} ms"
            );
            check!(
                self.deadlines == [0; 3],
                "early deferral affected peer deadlines"
            );
        } else {
            check!(
                first >= 4500.0,
                "baseline never waited for the stalled owner: {first} ms"
            );
            check!(
                self.deadlines == [1, 0, 0],
                "baseline did not record the primary deadline"
            );
        }
        Ok(())
    }
}

async fn trial(
    fixture: &Fixture<'_>,
    owners: &[Node],
    blob: &Blob,
    enabled: bool,
) -> Result<Trial> {
    let directory = format!("router-{}", u8::from(enabled));
    let router = fixture
        .start(
            &directory,
            0,
            &port_group(owners)?,
            Profile::Fallback(enabled),
        )
        .await?;
    let operation = async {
        warm(&router, blob).await?;
        let before = metrics(&router).await?;
        let paused = owners[0].pause().await?;
        let result = router.client.stream(blob, 65521, 68888).verified().await?;
        let after = metrics(&router).await?;
        paused.resume()?;
        Ok(Trial {
            enabled,
            result,
            attempts: delta(after.attempts, before.attempts)?,
            selected: delta(after.selected, before.selected)?,
            deadlines: delta(after.deadlines, before.deadlines)?,
        })
    }
    .await;
    router.stop().await?;
    operation
}

async fn fallback_last(
    fixture: &Fixture<'_>,
    owners: &[Node],
    hot: &Blob,
    sole: &Blob,
) -> Result<Value> {
    let router = fixture
        .start(
            "router-sole",
            0,
            &port_group(owners)?,
            Profile::Fallback(true),
        )
        .await?;
    let operation = async {
        warm(&router, hot).await?;
        let before = metrics(&router).await?.attempts;
        let paused = owners[0].pause().await?;
        let read = router.client.stream(sole, 0, sole.data.len());
        wait_for_attempts(
            &router,
            before,
            Duration::from_secs(2),
            |attempts| Ok(attempts[0] == 2),
            "router did not retry the deferred primary after both fallback misses",
        )
        .await?;
        check!(
            delta(metrics(&router).await?.attempts, before)? == [2, 1, 1],
            "wrong attempts for sole-copy read"
        );
        paused.resume()?;
        let result = read.verified().await?;
        for owner in &owners[1..] {
            let observed = owner
                .client
                .read(
                    std::slice::from_ref(sole),
                    Duration::from_secs(8),
                    fixture.until,
                )
                .await?;
            check!(
                observed[0].code == NOT_FOUND && observed[0].source == "item",
                "sole-copy readback unexpectedly present on an alternate"
            );
        }
        Ok(json!({"attempts": [2, 1, 1], "bytes": result.bytes}))
    }
    .await;
    router.stop().await?;
    operation
}

async fn cancellation(fixture: &Fixture<'_>, owners: &[Node], blob: &Blob) -> Result<Value> {
    let router = fixture
        .start(
            "router-cancel",
            0,
            &port_group(owners)?,
            Profile::Fallback(true),
        )
        .await?;
    let operation = async {
        warm(&router, blob).await?;
        let before = metrics(&router).await?.attempts;
        let mut paused = Vec::new();
        for owner in owners {
            paused.push(owner.pause().await?);
        }
        let mut reads: [_; TRANSFERS] =
            std::array::from_fn(|_| router.client.stream(blob, 0, blob.data.len()));
        wait_for_attempts(
            &router,
            before,
            Duration::from_millis(1750),
            |attempts| Ok(total(attempts)? >= 8),
            "four reads did not switch from their primary attempts",
        )
        .await?;
        let refused = router
            .client
            .stream(blob, 0, blob.data.len())
            .done()
            .await?;
        check!(
            refused.code == EXHAUSTED && refused.bytes == 0,
            "fifth read was not refused without data: {refused:?}"
        );
        check!(
            total(delta(metrics(&router).await?.attempts, before)?)? == 8,
            "fifth read or suspended alternates caused extra owner calls"
        );
        for read in &mut reads {
            read.cancel();
        }
        for read in reads {
            let result = read.done().await?;
            check!(
                result.code == CANCELLED && result.bytes == 0,
                "stalled read did not cancel cleanly: {result:?}"
            );
        }
        for pause in paused {
            pause.resume()?;
        }
        let returned: [_; TRANSFERS] =
            std::array::from_fn(|_| router.client.stream(blob, 0, blob.data.len()));
        for read in returned {
            read.verified().await?;
        }
        Ok(json!({
            "admitted": TRANSFERS, "ownerAttemptsBeforeCancellation": 8,
            "refused": 1, "cancelled": TRANSFERS, "recovered": TRANSFERS,
        }))
    }
    .await;
    router.stop().await?;
    operation
}

async fn exercise(
    fixture: &Fixture<'_>,
    owners: &mut Vec<Node>,
    report: &mut Value,
    pairs: usize,
) -> Result<()> {
    let hot = hot();
    let sole = sole();
    for member in 0..3 {
        let owner = fixture
            .start(&format!("owner-{member}"), 0, &[], Profile::Fallback(false))
            .await?;
        let items = [hot.clone(), sole.clone()];
        let items = if member == 0 { &items[..] } else { &items[..1] };
        let result = owner.client.write(items, fixture.until).await?;
        check!(
            result
                .iter()
                .all(|row| row.code == OK && row.source == "item"),
            "owner seed refused"
        );
        owners.push(owner);
    }
    for pair in 0..pairs {
        report["pairs"].as_array_mut().unwrap().push(json!([]));
        for enabled in order(pair) {
            let trial = trial(fixture, owners, &hot, enabled).await?;
            report["pairs"][pair]
                .as_array_mut()
                .unwrap()
                .push(trial.raw());
            trial.check()?;
        }
    }
    report["fallbackLast"] = fallback_last(fixture, owners, &hot, &sole).await?;
    report["cancellation"] = cancellation(fixture, owners, &hot).await?;
    Ok(())
}

fn latency(report: &Value) -> Value {
    let mut result = json!({});
    for (key, enabled) in [("baseline", false), ("fallback", true)] {
        let rows: Vec<_> = report["pairs"]
            .as_array()
            .unwrap()
            .iter()
            .flat_map(|pair| pair.as_array().unwrap())
            .filter(|row| row["enabled"] == enabled)
            .collect();
        let measure = |field| {
            let [p50, p95, p99] = distribution(
                rows.iter()
                    .map(|row| nanos(row[field].as_f64().unwrap()))
                    .collect(),
            );
            json!({"p50_ns": p50, "p95_ns": p95, "p99_ns": p99})
        };
        result[key] = json!({"samples": rows.len(), "firstByte": measure("firstMs"), "completion": measure("ms")});
    }
    result
}

pub(super) async fn run(binary: &Path, requested: &Path, pairs: usize) -> (Value, Result<()>) {
    let mut report = describe("forge-degraded-read-v1", requested);
    report["pairs"] = json!([]);
    let until = Instant::now() + CASE;
    let mut owners = Vec::new();
    let work = run_capped(until, "Read workload", async {
        let fixture = Fixture::new(binary, until)?;
        exercise(&fixture, &mut owners, &mut report, pairs).await
    })
    .await;
    if let Err(error) = &work {
        report["error"] = json!(error.to_string());
    }
    let cleanup = stop_all(owners).await;
    if let Err(error) = &cleanup {
        report["cleanupError"] = json!(error.to_string());
    }
    report["latency"] = latency(&report);
    (report, cleanup.and(work))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn preserves_paired_order_and_fixture_bytes() {
        assert_eq!(order(0), [false, true]);
        assert_eq!(order(1), [true, false]);
        assert_eq!(order(2), [false, true]);
        assert_eq!(
            hot().id.hash,
            "7c5a07229061fab602db80e9c66da4bc21d88635c7f8dc025b68bd67c5d50d14"
        );
        assert_eq!(
            sole().id.hash,
            "a51582847025ba81f7d9c5d49099aa9119822584be728fb7c232916166ae7ba0"
        );
    }

    #[test]
    fn trial_thresholds_and_exact_counters_fail_closed() {
        let mut trial = Trial {
            enabled: false,
            result: ReadResult {
                code: OK,
                first_ms: Some(4500.0),
                bytes: 68888,
                ms: 4510.0,
            },
            attempts: [1, 1, 0],
            selected: [0, 1, 0],
            deadlines: [1, 0, 0],
        };
        trial.check().unwrap();
        trial.result.first_ms = Some(4499.0);
        assert!(trial.check().is_err());
        trial.enabled = true;
        trial.deadlines = [0; 3];
        trial.result.first_ms = Some(1499.0);
        trial.check().unwrap();
        trial.result.first_ms = Some(1500.0);
        assert!(trial.check().is_err());
        trial.result.first_ms = Some(206.0);
        trial.attempts[2] = 1;
        assert!(trial.check().is_err());
        assert!(delta([0, 1, 2], [1, 1, 2]).is_err());
    }

    #[test]
    fn empty_and_partial_latency_rows_keep_the_legacy_shape() {
        let report = json!({"pairs": [[{"enabled": false, "firstMs": 4501.0, "ms": 4510.0}]]});
        let chart = latency(&report);
        assert_eq!(chart["baseline"]["firstByte"]["p50_ns"], 4_501_000_000u64);
        assert_eq!(chart["fallback"]["samples"], 0);
        assert!(chart["fallback"]["completion"]["p99_ns"].is_null());
    }

    #[test]
    fn metrics_require_each_peer_once_and_keep_counter_classes_distinct() {
        let names = ["read_attempts", "read_selected_items", "deadline_failures"];
        let mut body = String::new();
        for (i, name) in names.into_iter().enumerate() {
            for peer in 0..3 {
                body.push_str(&format!(
                    "forge_mirror_{name}_total{{group=\"0\",peer=\"{peer}\"}} {}\n",
                    3 * i + peer
                ));
            }
        }
        let counters = parse_metrics(&body).unwrap();
        assert_eq!(counters.attempts, [0, 1, 2]);
        assert_eq!(counters.selected, [3, 4, 5]);
        assert_eq!(counters.deadlines, [6, 7, 8]);
        assert!(parse_metrics(&body.repeat(2)).is_err());
        assert!(parse_metrics(body.split_once('\n').unwrap().1).is_err());
        assert!(parse_metrics(&body.replace("peer=\"2\"} 8", "peer=\"2\"} -8")).is_err());
    }
}
