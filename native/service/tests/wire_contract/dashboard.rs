use super::*;
use http_body_util::{BodyExt, Empty, Limited};
use hyper::{HeaderMap, Method, Request as HttpRequest, body::Bytes, client::conn::http1};
use hyper_util::rt::TokioIo;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use tokio::net::TcpStream;

const HTTP: Duration = Duration::from_secs(5);
const BODY: usize = 64 << 10;
const METRICS: &str = "/metrics";
const INVENTORY: &str = "/api/inventory";

struct Reply {
    status: u16,
    headers: HeaderMap,
    text: String,
}

async fn http(address: SocketAddr, path: &str, method: Method, origin: Option<&str>) -> Reply {
    timeout(HTTP, async {
        let socket = TcpStream::connect(address).await.unwrap();
        let (mut client, driver) = http1::handshake(TokioIo::new(socket)).await.unwrap();
        let exchange = async {
            let mut request = HttpRequest::builder()
                .method(method)
                .uri(path)
                .header("host", address.to_string())
                .header("connection", "close");
            if let Some(origin) = origin {
                request = request.header("origin", origin);
            }
            let response = client
                .send_request(request.body(Empty::<Bytes>::new()).unwrap())
                .await
                .unwrap();
            let (parts, body) = response.into_parts();
            let text = Limited::new(body, BODY)
                .collect()
                .await
                .expect("dashboard body bound")
                .to_bytes();
            Reply {
                status: parts.status.as_u16(),
                headers: parts.headers,
                text: String::from_utf8(text.to_vec()).unwrap(),
            }
        };
        let (closed, reply) = tokio::join!(driver, exchange);
        closed.expect("dashboard HTTP connection closed cleanly");
        reply
    })
    .await
    .expect("dashboard HTTP deadline")
}

async fn get(address: SocketAddr, path: &str) -> Reply {
    http(address, path, Method::GET, None).await
}

fn value(reply: Reply) -> Value {
    assert_eq!(reply.status, 200, "{}", reply.text);
    assert_eq!(reply.headers["cache-control"], "no-store");
    serde_json::from_str(&reply.text).unwrap()
}

async fn ownership(address: SocketAddr, hash: &str) -> Reply {
    get(address, &format!("/api/ownership?hash={hash}")).await
}

pub(super) async fn dependents(address: SocketAddr, blob: &Blob) -> u64 {
    value(ownership(address, &blob.digest.hash).await)["dependentActions"]
        .as_u64()
        .unwrap()
}

pub(super) async fn metrics(address: SocketAddr, pins: Option<u64>) {
    let reply = get(address, METRICS).await;
    assert_eq!(reply.status, 200);
    assert_eq!(
        reply.headers["content-type"],
        "text/plain; version=0.0.4; charset=utf-8"
    );
    assert_eq!(reply.headers["cache-control"], "no-store");
    assert!(reply.text.ends_with('\n'));
    let mut rows = BTreeMap::new();
    for line in reply.text.lines().filter(|line| !line.starts_with('#')) {
        let (name, value) = line.split_once(' ').expect("metric row");
        assert!(!value.is_empty() && value.bytes().all(|byte| byte.is_ascii_digit()));
        assert!(
            rows.insert(name, value.parse::<u64>().unwrap()).is_none(),
            "duplicate metric {name}"
        );
    }

    let joined = rows
        .remove("forge_cache_bytestream_reads_total{role=\"joined\"}")
        .expect("joined metric");
    let (calls, failed, hits, misses, errors, bytes, reads) = if pins.is_some() {
        (2, 2, 5, 3, 1, BATCH_BYTES as u64 + 3 + 6, 10u64)
    } else {
        (0, 0, 0, 0, 0, 0, 0u64)
    };
    assert!(joined <= reads.min(3));
    for (name, expected) in [
        ("forge_cache_inventory_idle_pins", pins.unwrap_or(0)),
        (
            "forge_cache_bytestream_reads_total{role=\"origin\"}",
            reads - joined,
        ),
        (
            "forge_cache_batch_read_blobs_calls_total{outcome=\"ok\"}",
            calls,
        ),
        (
            "forge_cache_batch_read_blobs_calls_total{outcome=\"error\"}",
            failed,
        ),
        (
            "forge_cache_batch_read_blobs_items_total{outcome=\"hit\"}",
            hits,
        ),
        (
            "forge_cache_batch_read_blobs_items_total{outcome=\"miss\"}",
            misses,
        ),
        (
            "forge_cache_batch_read_blobs_items_total{outcome=\"error\"}",
            errors,
        ),
        ("forge_cache_batch_read_blobs_verified_bytes_total", bytes),
    ] {
        assert_eq!(rows.remove(name), Some(expected), "{name}");
    }
    let mut upload = |name| {
        rows.remove(name)
            .unwrap_or_else(|| panic!("missing {name}"))
    };
    let queued = upload("forge_cache_upload_queued_calls_total");
    let direct = upload("forge_cache_upload_direct_calls_total");
    assert_eq!(direct + queued, calls);
    assert_eq!(upload("forge_cache_upload_flushes_total"), calls);
    assert_eq!(upload("forge_cache_upload_failed_flushes_total"), 0);
    // This fixture submits calls serially. No mixed queue turn is possible.
    assert_eq!(upload("forge_cache_mixed_upload_flushes_total"), 0);
    assert_eq!(upload("forge_cache_mixed_upload_stream_calls_total"), 0);
    let waiting = upload("forge_cache_upload_queue_wait_nanoseconds_total");
    assert!(queued != 0 || waiting == 0);
    assert_eq!(
        upload("forge_cache_upload_service_nanoseconds_total") > 0,
        calls != 0
    );
    assert!(rows.is_empty(), "unexpected metrics: {rows:?}");
}

fn next(page: &Value) -> String {
    let cursor = page["nextCursor"].as_str().expect("next inventory cursor");
    assert!(
        cursor
            .bytes()
            .all(|ch| ch.is_ascii_hexdigit() || ch == b'-')
    );
    format!("{INVENTORY}?cursor={cursor}")
}

pub(super) async fn check(address: SocketAddr, client: &mut WireClient, data: &Data) {
    for path in [METRICS, INVENTORY] {
        assert_eq!(http(address, path, Method::POST, None).await.status, 405);
        assert_eq!(
            http(address, path, Method::GET, Some("https://example.invalid"))
                .await
                .status,
            403
        );
    }
    let home = get(address, "/").await;
    assert_eq!(home.status, 200);
    assert!(
        home.headers["content-security-policy"]
            .to_str()
            .unwrap()
            .contains("frame-ancestors 'none'")
    );
    for path in ["/app.js", "/app.css"] {
        assert_eq!(get(address, path).await.status, 200);
    }
    assert_eq!(get(address, "/api/inventory?wrong=1").await.status, 400);

    let added: Vec<_> = (0..30)
        .map(|index| Blob::new(format!("inventory-{index}").into_bytes()))
        .collect();
    batch_write(client, &added.iter().collect::<Vec<_>>()).await;
    let stale = value(get(address, INVENTORY).await);
    let first = value(get(address, INVENTORY).await);
    assert_ne!(first["snapshot"], stale["snapshot"]);
    assert_eq!(get(address, &next(&stale)).await.status, 410);
    assert_eq!(first["items"].as_array().unwrap().len(), 32);
    assert_eq!(first["totals"]["actions"], 1);
    assert_eq!(first["totals"]["objects"], 35);
    assert_eq!(first["totals"]["gapBytes"], 0);
    assert_eq!(
        first["totals"]["indexedBytes"],
        first["totals"]["segmentBytes"]
    );
    let indexed = first["totals"]["indexedBytes"].as_u64().unwrap();
    assert!(indexed < data.streamed.digest.size as u64);
    assert_eq!(ownership(address, "bad").await.status, 400);
    assert_eq!(
        ownership(address, &data.extra.digest.hash).await.status,
        404
    );
    assert_eq!(
        value(ownership(address, &data.a.digest.hash).await),
        json!({
            "parts": 1, "exclusiveChunks": 0, "exclusiveBytes": 0, "dependentActions": 0,
        })
    );
    batch_write(client, &[&data.extra]).await;
    assert_eq!(
        value(ownership(address, &data.extra.digest.hash).await),
        json!({
            "parts": 1, "exclusiveChunks": 1, "exclusiveBytes": 1, "dependentActions": 0,
        })
    );

    metrics(address, Some(1)).await;
    let suffix = next(&first);
    let last = value(get(address, &suffix).await);
    assert_eq!(last["snapshot"], first["snapshot"]);
    assert_eq!(last["totals"], first["totals"]);
    assert!(last.get("nextCursor").is_some_and(Value::is_null));
    metrics(address, Some(0)).await;
    let rows: Vec<_> = first["items"]
        .as_array()
        .unwrap()
        .iter()
        .chain(last["items"].as_array().unwrap())
        .collect();
    let mut observed = Vec::new();
    let mut actions = Vec::new();
    for row in rows {
        match row["kind"].as_str() {
            Some("cas") => observed.push(row["hash"].as_str().unwrap()),
            Some("action") => actions.push(row),
            other => panic!("unexpected inventory row kind: {other:?}"),
        }
    }
    let mut expected: Vec<_> = [&data.a, &data.b, &data.x, &data.y, &data.streamed]
        .into_iter()
        .chain(&added)
        .map(|blob| blob.digest.hash.as_str())
        .collect();
    observed.sort_unstable();
    expected.sort_unstable();
    assert_eq!(observed, expected);
    assert_eq!(actions.len(), 1);
    assert_eq!(actions[0]["hash"], data.action.digest.hash);
    assert_eq!(actions[0]["actionSizeBytes"], "7");
    assert_eq!(get(address, &suffix).await.status, 410);
    let fresh = value(get(address, INVENTORY).await);
    assert_eq!(fresh["totals"]["objects"], 36);
    assert_eq!(
        fresh["totals"]["indexedBytes"],
        indexed + data.extra.data.len() as u64
    );
    assert_eq!(fresh["totals"]["gapBytes"], 0);
    metrics(address, Some(1)).await;
}
