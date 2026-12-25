use super::fixture::{ACTION_BYTES, ACTIONS, BLOCK, BYTE_LIMIT, CYCLES, OBJECT_LIMIT, PART_LIMIT};
use crate::{Result, support::Service};
use http_body_util::{BodyExt, Empty, Limited};
use hyper::{Request, body::Bytes, client::conn::http1};
use hyper_util::rt::TokioIo;
use serde_json::{Value, json};
use std::{fs, net::SocketAddrV4, os::unix::fs::MetadataExt, path::Path, time::Duration};
use tokio::{net::TcpStream, time::timeout};

const HTTP_LIMIT: usize = 64 << 10;
const OBSERVATION_WINDOW: usize = 8;
const PAGE: usize = 32;

#[derive(Clone, Copy)]
struct FileStats {
    apparent: u64,
    allocated: u64,
}

impl FileStats {
    fn read(path: &Path) -> Result<Self> {
        let meta = fs::metadata(path)?;
        if !meta.is_file() {
            return Err(format!("expected regular store file {}", path.display()).into());
        }
        Ok(Self {
            apparent: meta.len(),
            allocated: meta
                .blocks()
                .checked_mul(512)
                .ok_or("file allocation overflow")?,
        })
    }

    fn json(self) -> Value {
        json!({
            "apparentBytes": self.apparent.to_string(),
            "allocatedBytes": self.allocated.to_string(),
        })
    }
}

#[derive(Clone, Copy)]
pub(super) struct Files {
    segment: FileStats,
    index: FileStats,
    total: u64,
}

impl Files {
    pub(super) fn read(dir: &Path) -> Result<Self> {
        let segment = FileStats::read(&dir.join("payload.v1.seg"))?;
        let index = FileStats::read(&dir.join("index.v1.redb"))?;
        let total = segment
            .allocated
            .checked_add(index.allocated)
            .ok_or("total allocation overflow")?;
        Ok(Self {
            segment,
            index,
            total,
        })
    }

    pub(super) fn json(self) -> Value {
        json!({"segment": self.segment.json(), "index": self.index.json()})
    }

    pub(super) fn end(self) -> u64 {
        self.segment.apparent
    }

    pub(super) fn index_bytes(self) -> u64 {
        self.index.allocated
    }

    pub(super) fn total_bytes(self) -> u64 {
        self.total
    }
}

fn quota(limit: u64, used: u64) -> Value {
    json!({
        "limit": limit.to_string(),
        "used": used.to_string(),
        "remaining": (limit - used).to_string(),
    })
}

fn accounting(objects: u64) -> Value {
    let payload = objects * BLOCK;
    json!({
        "admission": {
            "bytes": quota(BYTE_LIMIT, payload + ACTION_BYTES),
            "objects": quota(OBJECT_LIMIT, objects + ACTIONS),
            "parts": quota(PART_LIMIT, objects + ACTIONS),
            "segmentWritable": true,
        },
        "counts": {
            "casObjects": objects.to_string(),
            "actions": ACTIONS.to_string(),
            "uniqueChunks": objects.to_string(),
            "casParts": objects.to_string(),
        },
        "charges": {
            "indexedChunkBytes": payload.to_string(),
            "committedEndBytes": payload.to_string(),
            "gapBytes": "0",
            "tailBytes": "0",
            "actionResultBytes": ACTION_BYTES.to_string(),
        },
    })
}

fn check(actual: &Value, expected: &Value, label: &str) -> Result<()> {
    if actual == expected {
        Ok(())
    } else {
        Err(format!("{label}: expected {expected}, got {actual}").into())
    }
}

fn live_report(capacity: &Value, files: Files, objects: u64) -> Result<Value> {
    let mut report = accounting(objects);
    for field in ["admission", "counts", "charges"] {
        check(&capacity[field], &report[field], field)?;
    }
    let stored = &capacity["observedStorage"];
    for (name, file) in [("segment", files.segment), ("index", files.index)] {
        check(
            &capacity["observedFileLengths"][format!("{name}Bytes")],
            &json!(file.apparent.to_string()),
            &format!("{name} apparent bytes"),
        )?;
        check(
            &stored[name]["allocatedBytes"],
            &json!(file.allocated.to_string()),
            &format!("{name} allocated bytes"),
        )?;
    }
    check(
        &stored["totalAllocatedBytes"],
        &json!(files.total.to_string()),
        "total allocated bytes",
    )?;
    report["files"] = files.json();
    report["observedStorage"] = stored.clone();
    Ok(report)
}

pub(super) struct Inventory(SocketAddrV4);

impl Inventory {
    pub(super) fn new(owner: &Service) -> Result<Self> {
        let address = owner.ready.inventory.ok_or("missing inventory listener")?;
        if address == owner.ready.address {
            return Err("inventory and owner listeners overlap".into());
        }
        Ok(Self(address))
    }

    async fn get(&self, path: &str) -> Result<Bytes> {
        timeout(Duration::from_secs(5), async {
            let socket = TcpStream::connect(self.0).await?;
            let (mut sender, connection) = http1::handshake(TokioIo::new(socket)).await?;
            let read = async {
                let reply = sender
                    .send_request(
                        Request::get(path)
                            .header("host", self.0.to_string())
                            .header("connection", "close")
                            .body(Empty::<Bytes>::new())?,
                    )
                    .await?;
                if reply.status().as_u16() != 200 {
                    return Err(format!("{path}: HTTP {}", reply.status()).into());
                }
                Ok::<_, Box<dyn std::error::Error>>(
                    Limited::new(reply.into_body(), HTTP_LIMIT)
                        .collect()
                        .await
                        .map_err(std::io::Error::other)?
                        .to_bytes(),
                )
            };
            let (_, body) = tokio::try_join!(
                async { connection.await.map_err(Box::<dyn std::error::Error>::from) },
                read
            )?;
            Ok(body)
        })
        .await
        .map_err(|_| format!("{path}: dashboard deadline"))?
    }

    pub(super) async fn sample(&self, dir: &Path, objects: u64) -> Result<(Files, Value)> {
        let capacity = serde_json::from_slice(&self.get("/api/capacity").await?)?;
        let files = Files::read(dir)?;
        Ok((files, live_report(&capacity, files, objects)?))
    }

    pub(super) async fn pin(&self, old: &str) -> Result<Pin> {
        let page: Value = serde_json::from_slice(&self.get("/api/inventory").await?)?;
        Pin::new(page, old)
    }

    pub(super) async fn complete(&self, pin: Pin) -> Result<()> {
        let path = format!("/api/inventory?cursor={}", pin.cursor);
        let page = serde_json::from_slice(&self.get(&path).await?)?;
        pin.check_last(&page)
    }

    pub(super) async fn verify_retention(&self) -> Result<()> {
        let bytes = self.get("/metrics").await?;
        retention(std::str::from_utf8(&bytes)?)
    }
}

fn retention(metrics: &str) -> Result<()> {
    for (outcome, count) in [("tail", CYCLES), ("gap", 0), ("full", 0)] {
        let prefix = format!("forge_cache_retention_items_total{{outcome=\"{outcome}\"}} ");
        let mut matches = metrics
            .lines()
            .filter_map(|line| line.strip_prefix(&prefix));
        let expected = count.to_string();
        if matches.next() != Some(expected.as_str()) || matches.next().is_some() {
            return Err(format!("wrong retention count for {outcome}, expected {count}").into());
        }
    }
    Ok(())
}

pub(super) struct Pin {
    snapshot: Value,
    capacity: Value,
    cursor: String,
}

impl Pin {
    fn new(page: Value, old: &str) -> Result<Self> {
        let cursor = page["nextCursor"]
            .as_str()
            .filter(|token| {
                !token.is_empty()
                    && token.len() <= 128
                    && token
                        .bytes()
                        .all(|byte| byte.is_ascii_hexdigit() || byte == b'-')
            })
            .ok_or("missing or invalid inventory cursor")?
            .to_owned();
        let items = page["items"]
            .as_array()
            .ok_or("missing first inventory page")?;
        if items.len() != PAGE
            || !items
                .iter()
                .any(|item| item["kind"] == "cas" && item["hash"] == old)
        {
            return Err("first inventory page lacks the old CAS object or has a wrong size".into());
        }
        if !page["snapshot"].as_str().is_some_and(|id| !id.is_empty())
            || !page["capacity"].is_object()
        {
            return Err("missing snapshot identity or pinned capacity".into());
        }
        Ok(Self {
            snapshot: page["snapshot"].clone(),
            capacity: page["capacity"].clone(),
            cursor,
        })
    }

    fn check_last(self, page: &Value) -> Result<()> {
        check(&page["snapshot"], &self.snapshot, "pinned snapshot")?;
        check(&page["capacity"], &self.capacity, "pinned capacity")?;
        let count = page["items"]
            .as_array()
            .ok_or("missing final inventory page")?
            .len();
        if count != 2 + ACTIONS as usize - PAGE || page.get("nextCursor") != Some(&Value::Null) {
            return Err("unexpected final pinned page size or cursor".into());
        }
        Ok(())
    }
}

pub(super) fn delta(after: u64, before: u64) -> String {
    (i128::from(after) - i128::from(before)).to_string()
}

pub(super) fn allocation_summary(
    churn: &[Files],
    stopped: Files,
    reopened: Files,
    before_evict: Files,
    after_evict: Files,
    bytes: fn(Files) -> u64,
) -> Value {
    let values: Vec<_> = churn.iter().copied().map(bytes).collect();
    let first = values.len() - 1 - OBSERVATION_WINDOW;
    let window = &values[first..];
    let peak = *values.iter().max().expect("seeded and replacement samples");
    let previous_peak = *values[..=first].iter().max().expect("seeded sample");
    let final_bytes = *values.last().expect("final sample");
    let flat = values
        .iter()
        .rev()
        .take_while(|&&n| n == final_bytes)
        .count();
    let trend = if window.iter().all(|&n| n == window[0]) {
        "plateau"
    } else if peak > previous_peak {
        "new-high-water"
    } else {
        "varied-without-new-high-water"
    };
    json!({
        "seeded": values[0].to_string(),
        "maxSampledDuringChurn": peak.to_string(),
        "firstTurnAtMaximum": values.iter().position(|&n| n == peak).unwrap(),
        "finalWindow": {
            "firstTurn": first,
            "lastTurn": values.len() - 1,
            "trend": trend,
            "changeBytes": delta(final_bytes, window[0]),
            "flatTailSamples": flat,
        },
        "finalLive": final_bytes.to_string(),
        "afterClose": bytes(stopped).to_string(),
        "afterReopen": bytes(reopened).to_string(),
        "offlineEvictDelta": delta(bytes(after_evict), bytes(before_evict)),
    })
}

pub(super) fn timings(values: &mut [f64; CYCLES]) -> Value {
    values.sort_by(f64::total_cmp);
    json!({
        "count": values.len(),
        "min": values[0],
        "median": (values[(CYCLES - 1) / 2] + values[CYCLES / 2]) / 2.0,
        "max": values[CYCLES - 1],
    })
}

#[cfg(test)]
#[path = "observations_tests.rs"]
mod tests;
