//! Observe a real inventory pin through bounded live action churn and reopen.
use super::{
    Fixture, Result,
    rpc::{Blob, Client, digest},
};
use crate::{
    support::Service,
    wire::build::bazel::remote::execution::v2::{ActionResult, Digest, ExecutedActionMetadata},
};
use http_body_util::{BodyExt, Empty, Limited};
use hyper::{Request, body::Bytes, client::conn::http1};
use hyper_util::rt::TokioIo;
use prost::Message;
use serde_json::{Value, json};
use std::{fs, net::SocketAddrV4, os::unix::fs::MetadataExt, path::Path, time::Duration};
use tokio::{
    net::TcpStream,
    time::{Instant, sleep, timeout, timeout_at},
};

const TURNS: u8 = 24;
const CAPACITY: usize = 256 << 10;
const HTTP_TIMEOUT: Duration = Duration::from_secs(5);
const LEASE_MIN: Duration = Duration::from_millis(29_800);
const LEASE_MAX: Duration = Duration::from_secs(34);
const PIN_METRIC: &str = "forge_cache_inventory_idle_pins ";

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn capacity_uses_file_allocation_and_live_charges_independently() {
        let mut report = json!({
            "observedFileLengths":{"indexBytes":"10000"},
            "observedStorage":{"index":{"allocatedBytes":"8192"}},
            "charges":{"actionResultBytes":"200"},
            "admission":{"bytes":{"used":"4296","limit":"262144"}}
        });
        let sample = accounting(&report, 10_000, 16, 200, 4096).unwrap();
        assert_eq!(sample["indexBytes"], "10000");
        assert_eq!(sample["indexAllocatedBytes"], "8192");
        assert_eq!(sample["actionBytes"], "200");
        assert!(accounting(&report, 8192, 16, 200, 4096).is_err());
        assert!(accounting(&report, 10_000, 15, 200, 4096).is_err());
        assert!(accounting(&report, 10_000, 16, 201, 4096).is_err());
        report["admission"]["bytes"]["used"] = json!("4297");
        assert!(accounting(&report, 10_000, 16, 200, 4096).is_err());
    }

    #[test]
    fn pin_gauge_and_cursor_reject_invalid_results() {
        assert_eq!(
            idle_pin("other 5\nforge_cache_inventory_idle_pins 1\n").unwrap(),
            1
        );
        assert!(idle_pin("forge_cache_inventory_idle_pins 2\n").is_err());
        assert!(idle_pin("other 0\n").is_err());
        assert!(cursor(&json!({"nextCursor":"a?bad"})).is_err());
        assert!(cursor(&json!({"nextCursor":""})).is_err());
    }
}

struct Inventory(SocketAddrV4);

impl Inventory {
    fn new(owner: &Service) -> Result<Self> {
        Ok(Self(
            owner.ready.inventory.ok_or("missing inventory listener")?,
        ))
    }

    async fn get(&self, path: &str) -> Result<(u16, Bytes)> {
        timeout(HTTP_TIMEOUT, async {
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
                let status = reply.status().as_u16();
                let bytes = Limited::new(reply.into_body(), 64 << 10)
                    .collect()
                    .await
                    .map_err(std::io::Error::other)?
                    .to_bytes();
                Ok::<_, Box<dyn std::error::Error>>((status, bytes))
            };
            let (_, result) = tokio::try_join!(
                async { connection.await.map_err(Box::<dyn std::error::Error>::from) },
                read
            )?;
            Ok(result)
        })
        .await
        .map_err(|_| format!("inventory HTTP deadline for {path}"))?
    }

    async fn ok(&self, path: &str) -> Result<Bytes> {
        let (status, bytes) = self.get(path).await?;
        if status != 200 {
            return Err(format!("{path}: HTTP {status}").into());
        }
        Ok(bytes)
    }

    async fn json(&self, path: &str) -> Result<Value> {
        Ok(serde_json::from_slice(&self.ok(path).await?)?)
    }

    async fn pins(&self) -> Result<u8> {
        idle_pin(std::str::from_utf8(&self.ok("/metrics").await?)?)
    }

    async fn expect_pins(&self, expected: u8) -> Result<()> {
        let got = self.pins().await?;
        if got != expected {
            return Err(format!("expected {expected} idle inventory pins, got {got}").into());
        }
        Ok(())
    }

    async fn stale_cursor(&self, cursor: &str) -> Result<()> {
        let (status, _) = self.get(&cursor_path(cursor)).await?;
        if status != 410 {
            return Err(
                format!("expected HTTP 410 for stale inventory cursor, got {status}").into(),
            );
        }
        Ok(())
    }
}

fn cursor(page: &Value) -> Result<&str> {
    page["nextCursor"]
        .as_str()
        .filter(|cursor| {
            !cursor.is_empty()
                && cursor.len() <= 128
                && cursor
                    .bytes()
                    .all(|byte| byte.is_ascii_hexdigit() || byte == b'-')
        })
        .ok_or_else(|| "missing or invalid inventory continuation".into())
}

fn cursor_path(cursor: &str) -> String {
    format!("/api/inventory?cursor={cursor}")
}

fn idle_pin(metrics: &str) -> Result<u8> {
    let mut matches = metrics
        .lines()
        .filter_map(|line| line.strip_prefix(PIN_METRIC));
    match (matches.next(), matches.next()) {
        (Some("0"), None) => Ok(0),
        (Some("1"), None) => Ok(1),
        _ => Err("expected one inventory idle pin gauge with value zero or one".into()),
    }
}

fn accounting(
    report: &Value,
    len: u64,
    blocks: u64,
    action_bytes: usize,
    payload_bytes: usize,
) -> Result<Value> {
    let allocated = blocks.checked_mul(512).ok_or("index allocation overflow")?;
    let length = len.to_string();
    let index_allocated = allocated.to_string();
    let actions = action_bytes.to_string();
    let bytes_used = (action_bytes + payload_bytes).to_string();
    if [
        (&report["observedFileLengths"]["indexBytes"], &length),
        (
            &report["observedStorage"]["index"]["allocatedBytes"],
            &index_allocated,
        ),
        (&report["charges"]["actionResultBytes"], &actions),
        (&report["admission"]["bytes"]["used"], &bytes_used),
    ]
    .into_iter()
    .any(|(actual, expected)| actual.as_str() != Some(expected))
    {
        return Err(format!("capacity disagrees with index length {len}, allocated bytes {allocated}, action bytes {action_bytes} or payload bytes {payload_bytes}: {report}").into());
    }
    Ok(json!({
        "indexBytes": length,
        "indexAllocatedBytes": index_allocated,
        "actionBytes": actions,
        "quota": report["admission"]["bytes"],
    }))
}

async fn sample(
    http: &Inventory,
    index: &Path,
    action_bytes: usize,
    payload_bytes: usize,
) -> Result<Value> {
    let report = http.json("/api/capacity").await?;
    let stat = fs::metadata(index)?;
    accounting(
        &report,
        stat.len(),
        stat.blocks(),
        action_bytes,
        payload_bytes,
    )
}

fn start(fixture: &Fixture, dir: &Path) -> Result<Service> {
    let mut command = fixture.command();
    command
        .arg(dir)
        .arg("0")
        .env("FORGE_INVENTORY_PORT", "0")
        .env("FORGE_MAX_BYTES", CAPACITY.to_string())
        .env("FORGE_MAX_OBJECTS", "128")
        .env("FORGE_MAX_PARTS", "128");
    Ok(fixture.root.start(command, Duration::from_secs(10))?)
}

fn version(stable: &ActionResult, turn: u8) -> ActionResult {
    ActionResult {
        exit_code: i32::from(turn) + 1,
        execution_metadata: Some(ExecutedActionMetadata {
            auxiliary_metadata: vec![prost_types::Any {
                type_url: "type.example/PinFixture".into(),
                value: vec![turn + 1; 64 << 10],
            }],
            ..Default::default()
        }),
        ..stable.clone()
    }
}

async fn verify(
    client: &Client,
    marker: &Blob,
    first: (&Digest, &ActionResult),
    last: (&Digest, &ActionResult),
) -> Result<()> {
    client.verify(&[marker], &[]).await?;
    if client.action(first.0).await? != *first.1 || client.action(last.0).await? != *last.1 {
        return Err("inventory churn changed the stable action or lost the latest action".into());
    }
    Ok(())
}

fn same_revision(first: &Value, second: &Value) -> Result<()> {
    if first["snapshot"].is_null()
        || first["capacity"].is_null()
        || second["snapshot"] != first["snapshot"]
        || second["capacity"] != first["capacity"]
    {
        return Err("inventory continuation changed its revision or capacity sample".into());
    }
    Ok(())
}

pub(super) async fn exercise(fixture: &Fixture) -> Result<()> {
    let dir = fixture.root.store("inventory-pins")?;
    let marker = Blob::new(vec![1; 4096]);
    let keys: Vec<_> = (0..64)
        .map(|i| digest(format!("pin-fixture-{i}").as_bytes()))
        .collect();
    let changing = digest(b"pin-fixture-changing");
    let stable = ActionResult {
        stdout_digest: Some(marker.digest.clone()),
        ..Default::default()
    };
    let initial_action = version(&stable, 0);
    let action_bytes = keys.len() * stable.encoded_len() + initial_action.encoded_len();
    let index = dir.join("index.v1.redb");
    let owner = start(fixture, &dir)?;
    let client = Client::connect(&owner).await?;
    client.put(&[&marker]).await?;
    for key in &keys {
        client.update(key, &stable).await?;
    }
    client.update(&changing, &initial_action).await?;
    let http = Inventory::new(&owner)?;
    let initial = sample(&http, &index, action_bytes, marker.bytes.len()).await?;
    let opened = Instant::now();
    let first = http.json("/api/inventory").await?;
    http.expect_pins(1).await?;

    let mut pinned = Vec::with_capacity(TURNS.into());
    for turn in 1..=TURNS {
        client.update(&changing, &version(&stable, turn)).await?;
        pinned.push(sample(&http, &index, action_bytes, marker.bytes.len()).await?);
    }
    let second = http.json(&cursor_path(cursor(&first)?)).await?;
    same_revision(&first, &second)?;
    let expiring = cursor(&second)?;
    http.expect_pins(1).await?;
    verify(
        &client,
        &marker,
        (&keys[0], &stable),
        (&changing, &version(&stable, TURNS)),
    )
    .await?;

    // Poll only the gauge while waiting for the parked revision to expire.
    timeout_at(opened + LEASE_MAX, async {
        while http.pins().await? != 0 {
            sleep(Duration::from_millis(100)).await;
        }
        Ok::<_, Box<dyn std::error::Error>>(())
    })
    .await
    .map_err(|_| "idle inventory did not expire by 34 seconds")??;
    let elapsed = opened.elapsed();
    if !(LEASE_MIN..LEASE_MAX).contains(&elapsed) {
        return Err(format!("idle inventory release outside fixture limits: {elapsed:?}").into());
    }

    let after_idle = sample(&http, &index, action_bytes, marker.bytes.len()).await?;
    http.stale_cursor(expiring).await?;
    let mut unpinned = Vec::with_capacity(TURNS.into());
    for turn in TURNS + 1..=2 * TURNS {
        client.update(&changing, &version(&stable, turn)).await?;
        unpinned.push(sample(&http, &index, action_bytes, marker.bytes.len()).await?);
    }
    http.expect_pins(0).await?;
    let last = version(&stable, 2 * TURNS);
    verify(&client, &marker, (&keys[0], &stable), (&changing, &last)).await?;
    let fresh = http.json("/api/inventory").await?;
    let before_reopen = cursor(&fresh)?;
    http.expect_pins(1).await?;
    if fresh["snapshot"].is_null() || fresh["snapshot"] == first["snapshot"] {
        return Err("fresh inventory reused the expired snapshot".into());
    }
    println!(
        "{}",
        json!({
            "fixture":"inventory-pin-expiry-v1", "idleReleaseObservedMs":elapsed.as_secs_f64() * 1000.0,
            "initial": initial, "pinned":pinned, "afterIdle":after_idle, "unpinned":unpinned,
        })
    );
    drop(client);
    super::stop(owner).await?;

    let owner = start(fixture, &dir)?;
    let client = Client::connect(&owner).await?;
    let http = Inventory::new(&owner)?;
    http.expect_pins(0).await?;
    http.stale_cursor(before_reopen).await?;
    verify(&client, &marker, (&keys[0], &stable), (&changing, &last)).await?;
    let fresh = http.json("/api/inventory").await?;
    let resumed = cursor(&fresh)?;
    if resumed == before_reopen {
        return Err("reopened inventory reused the old cursor".into());
    }
    let next = http.json(&cursor_path(resumed)).await?;
    same_revision(&fresh, &next)?;
    println!(
        "{}",
        json!({
            "fixture":"inventory-pin-expiry-v1", "reopened":sample(&http, &index, action_bytes, marker.bytes.len()).await?,
            "staleCursorRejected":true,
        })
    );
    drop(client);
    super::stop(owner).await
}
