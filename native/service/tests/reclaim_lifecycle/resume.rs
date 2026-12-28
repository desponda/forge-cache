use super::{
    fixture::{
        Action, CHUNK, Reclaim, SEGMENT, SHARED, Topology, cohort, pause, payload, read, refuse,
        stop, success,
    },
    rpc::{Blob, Client},
    support::Service,
};
use http_body_util::{BodyExt, Empty, Limited};
use hyper::{Request, body::Bytes, client::conn::http1};
use hyper_util::rt::TokioIo;
use serde_json::{Value, json};
use std::{fs, os::unix::fs::MetadataExt, path::Path, time::Duration};
use tokio::{net::TcpStream, time::timeout};

const LOGICAL: usize = SHARED + CHUNK;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn second_page_sigkill_recovers_with_legacy_and_batch_cursors() {
    let _trial = super::LIFECYCLE.lock().await;
    let [prefix, retained, late] = cohort([1, 128, 3]);
    let prefix = &prefix[0];
    let retained: Vec<_> = retained.iter().collect();
    let late: Vec<_> = late.iter().collect();
    let moved = [&[prefix][..], &late].concat();
    let items = [&[prefix, late[1]][..], &retained, &[late[2], late[0]]].concat();
    let mut physical = vec![7; SHARED];
    for blob in &items {
        physical.extend_from_slice(&blob.bytes[SHARED..]);
    }
    let outputs = [prefix, late[0], retained[0]];
    let closure = [prefix, late[0], retained[0], late[1]];
    let action = Action::new(
        b"forge-reclaim-resume-v1/action",
        &outputs,
        Some(late[1]),
        3,
    );
    let f = Topology::grow(1, &items, &action, 4).await;
    // A regression to port-zero owner allocation must fail even when
    // the kernel happens not to recycle a port during this run.
    let range = fs::read_to_string("/proc/sys/net/ipv4/ip_local_port_range").unwrap();
    let mut bounds = range.split_ascii_whitespace();
    let mut endpoint = || bounds.next().unwrap().parse::<u16>().unwrap();
    let (first, last) = (endpoint(), endpoint());
    assert!(first <= last && bounds.next().is_none());
    assert!(f.ports.iter().all(|port| !(first..=last).contains(port)));
    let configs = f.configs();
    let mut cases = Vec::new();

    for (source, retry) in ["one-page", "batch"].into_iter().enumerate() {
        let path = &f.paths[source];
        assert_eq!(payload(path), physical);
        let before = files(path);
        let req = Reclaim {
            source,
            ..Reclaim::new(&f)
        };
        let start = Reclaim { victims: 1, ..req }.report("apply", 1, &[prefix], None, Some(prefix));
        let batch = Reclaim {
            cursor: &start,
            victims: 64,
            pages: Some(2),
            ..req
        };
        let first_page = Reclaim {
            pages: Some(1),
            ..batch
        };
        let boundary = retained.last().copied();
        let continuation = first_page.report("preview", 128, &[], Some(1), boundary);
        assert_eq!(&continuation[..64], &start[..64]);

        pause(
            &f,
            source,
            batch.command("apply"),
            &late[0].digest.hash,
            || {
                refuse(
                    f.run(first_page.command("preview")),
                    &["lock", "wouldblock", "temporarily unavailable"],
                );
            },
        );
        let after_kill = files(path);
        assert_eq!(payload(path), physical);
        let survivors = [&retained[..], &late[1..]].concat();
        let owners = f.owners(|i| (i == source).then_some("FORGE_INVENTORY_PORT"));
        let recovered = inventory(&owners[source], &survivors, CHUNK).await;
        read(
            &Client::connect(&owners[source]).await.unwrap(),
            &items,
            &survivors,
        )
        .await;
        for owner in &owners[3..] {
            read(&Client::connect(owner).await.unwrap(), &moved, &moved).await;
        }
        verify_action(&f, &action, &closure).await;
        for owner in owners {
            stop(owner);
        }

        if retry == "one-page" {
            let legacy = Reclaim {
                cursor: &start,
                ..req
            };
            let next = legacy.report("apply", 128, &[], None, boundary);
            assert_eq!(next, continuation);
            Reclaim {
                cursor: &next,
                ..legacy
            }
            .report("apply", 2, &late[1..], None, None);
        } else {
            batch.report("apply", 130, &late[1..], Some(2), None);
        }
        batch.report("apply", 128, &[], Some(1), None);
        let after_retry = files(path);
        assert_eq!(payload(path), physical);
        let reopened = f.owner(source, Some("FORGE_INVENTORY_PORT"));
        inventory(&reopened, &retained, 2 * CHUNK).await;
        stop(reopened);

        assert_eq!(
            success(f.run(f.maintenance("trim", source))),
            format!("reclaimed_bytes={}\n", 2 * CHUNK),
        );
        let after_trim = files(path);
        assert_eq!(
            after_trim["segment"]["lengthBytes"],
            physical.len() - 2 * CHUNK
        );
        assert_eq!(
            success(f.run(f.maintenance("compact", source))),
            format!("moved_bytes={} reclaimed_bytes={}\n", 2 * CHUNK, 2 * CHUNK),
        );
        let after_compact = files(path);
        assert_eq!(
            after_compact["segment"]["lengthBytes"],
            physical.len() - 4 * CHUNK
        );
        cases.push(json!({
            "retry": retry, "checkpointPage": 2, "checkpointDigest": late[0].digest.hash,
            "recovered": recovered,
            "space": {
                "before": before, "afterKill": after_kill, "afterRetry": after_retry,
                "afterTrim": after_trim, "afterCompact": after_compact,
            }
        }));
    }
    assert_eq!(cases[0]["recovered"], cases[1]["recovered"]);

    let owners = f.owners(|_| Some("FORGE_INVENTORY_PORT"));
    let mut final_inventories = Vec::new();
    let expected: [&[&Blob]; 6] = [&retained, &retained, &items, &moved, &moved, &moved];
    for (owner, hits) in owners.iter().zip(expected) {
        final_inventories.push(inventory(owner, hits, 0).await);
        read(&Client::connect(owner).await.unwrap(), &items, hits).await;
    }
    verify_action(&f, &action, &closure).await;
    assert_eq!(f.configs(), configs);
    for owner in owners {
        stop(owner);
    }
    println!(
        "{}",
        json!({
            "fixture": "reclaim-resume-v1", "platform": std::env::consts::OS, "arch": std::env::consts::ARCH,
            "filesystemType": rustix::fs::statfs(&f.root.0).unwrap().f_type,
            "cases": cases, "finalInventories": final_inventories,
            "actionResult": {
                "outputFiles": outputs.iter().enumerate().map(|(i, blob)| json!({
                    "path": format!("{i}.o"), "digest": digest_json(blob)
                })).collect::<Vec<_>>(),
                "stdoutDigest": digest_json(late[1]), "exitCode": 3,
            }
        })
    );
}

fn digest_json(blob: &Blob) -> Value {
    json!({"hash": blob.digest.hash, "sizeBytes": blob.digest.size_bytes.to_string()})
}

async fn verify_action(f: &Topology, action: &Action, outputs: &[&Blob]) {
    let router = f.router();
    let client = Client::connect(&router).await.unwrap();
    action.verify(&client).await;
    read(&client, outputs, outputs).await;
    drop(client);
    stop(router);
}

fn files(path: &Path) -> Value {
    let observe = |name| {
        let meta = fs::metadata(path.join(name)).unwrap();
        json!({"lengthBytes": meta.len(), "allocatedBytes": meta.blocks() * 512})
    };
    json!({"segment": observe(SEGMENT), "index": observe("index.v1.redb")})
}

async fn inventory(owner: &Service, expected: &[&Blob], tail: usize) -> Value {
    let indexed = SHARED + expected.len() * CHUNK;
    // The interrupted and retried cases each have an equal number of
    // reclaimed interior and trailing chunks in this physical write order.
    let end = indexed + tail;
    let totals = json!({
        "objects": expected.len(),
        "actions": 0,
        "chunks": expected.len() + 1,
        "segmentBytes": end,
        "indexedBytes": indexed,
        "gapBytes": end - indexed,
        "actionBytes": 0,
    });
    let mut rows = Vec::new();
    let mut snapshot = None;
    let mut uri = "/api/inventory".to_string();
    let mut done = false;
    for _ in 0..132usize.div_ceil(32) {
        let state = inventory_page(owner, &uri).await;
        assert!(
            state["snapshot"].as_str().is_some_and(|id| !id.is_empty()),
            "{state}"
        );
        assert_eq!(
            snapshot.get_or_insert_with(|| state["snapshot"].clone()),
            &state["snapshot"]
        );
        assert_eq!(state["totals"], totals);
        assert_eq!(
            state["capacity"]["counts"]["casParts"],
            (expected.len() * 2).to_string()
        );
        assert_eq!(state["capacity"]["charges"]["tailBytes"], tail.to_string());
        assert_eq!(
            state["capacity"]["observedFileLengths"]["segmentBytes"],
            (end + tail).to_string()
        );
        rows.extend(state["items"].as_array().unwrap().iter().cloned());
        if state["nextCursor"].is_null() {
            done = true;
            break;
        }
        let cursor = state["nextCursor"].as_str().unwrap();
        assert!(!cursor.is_empty() && cursor.bytes().all(|b| b.is_ascii_hexdigit() || b == b'-'));
        uri = format!("/api/inventory?cursor={cursor}");
    }
    assert!(done, "inventory did not finish within five pages");
    let mut hashes: Vec<_> = expected.iter().map(|blob| &blob.digest.hash).collect();
    hashes.sort_unstable();
    let expected_rows: Vec<_> = hashes.iter().map(|hash| {
        json!({"hash": hash, "kind": "cas", "sizeBytes": LOGICAL, "parts": 2, "actionSizeBytes": null})
    }).collect();
    assert_eq!(rows, expected_rows);
    json!({"totals": totals, "tailBytes": tail, "hashes": hashes})
}

async fn inventory_page(owner: &Service, uri: &str) -> Value {
    let address = owner.ready.inventory.expect("owner inventory listener");
    timeout(Duration::from_secs(5), async {
        let socket = TcpStream::connect(address).await.unwrap();
        let (mut sender, connection) = http1::handshake(TokioIo::new(socket)).await.unwrap();
        let reply = async {
            let request = Request::builder()
                .uri(uri)
                .header("host", address.to_string())
                .header("connection", "close")
                .body(Empty::<Bytes>::new())
                .unwrap();
            let response = sender.send_request(request).await.unwrap();
            assert_eq!(response.status(), 200, "{uri}");
            let bytes = Limited::new(response.into_body(), 64 << 10)
                .collect()
                .await
                .unwrap()
                .to_bytes();
            serde_json::from_slice(&bytes).unwrap()
        };
        let (closed, reply) = tokio::join!(connection, reply);
        closed.unwrap();
        reply
    })
    .await
    .expect("inventory request deadline")
}
