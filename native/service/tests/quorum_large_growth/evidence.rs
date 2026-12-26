//! Independent expected placement and operator observations for the append.
use super::{
    Blob, CAPTURE, Pin, RPC, Result, STANDARD_LIMIT, START, Service, checks, connect,
    fixture::record_pin,
    process, reference, service,
    wire::forge::migration::v1::{Entry, ListRequest, migration_client::MigrationClient},
};
use serde_json::{Value, json};
use std::path::Path;
use tonic::{Request, transport::Channel};

pub(super) fn corpus() -> Result<[Blob; 5]> {
    let files = [
        Blob::new(2, STANDARD_LIMIT + 37),
        Blob::new(11, 97),
        Blob::new(1, STANDARD_LIMIT + 59),
        Blob::new(12, 101),
        Blob::new(18, 103),
    ];
    let placement = reference::Placement::initial(1)?.append(1)?;
    assert_eq!(placement.bucket_counts(), [32_768, 32_768]);
    assert_eq!(
        files.each_ref().map(|blob| placement.route(&blob.key)),
        [1, 1, 1, 0, 0]
    );
    assert_eq!(
        files.each_ref().map(|blob| checks::digest(blob).hash),
        [
            "34136de4f8b3514c9b54665d1d2b27202859d66b13b96d9db90e186426a1ecb3",
            "0f937a9a7eac7bb4c14fe618262e0dae1ad285ac512ab097fd206cad6270231a",
            "88130920949b4a7bb1ce5a6936a6a92c552f9d24b7269c3a487ee333f0266a37",
            "40f6d7467fe89ea08ae1898e5b421d05a67669d40a5b322a9cc769aff4809e5e",
            "59997f72b45bb58218fb30cf531c4bd369575d4662aa81cf166f3f1a913c895d",
        ],
    );
    Ok(files)
}

pub(super) async fn pins(group: &[Service; 3]) -> [Pin; 3] {
    let mut pins = Vec::with_capacity(3);
    for owner in group {
        record_pin(connect(owner.ready.address).await, &mut pins).await;
    }
    pins.try_into().unwrap()
}

pub(super) fn placement(
    config: &Path,
    generation: u64,
    groups: &[[u16; 3]],
    pending: Option<[u16; 3]>,
    objects: usize,
) -> Result<(i64, Option<i64>)> {
    let data = process::run_with_limit(service("quorum-status").arg(config), START, CAPTURE)?;
    let report: Value = serde_json::from_slice(&data)?;
    assert_eq!(
        report["state"],
        if pending.is_some() {
            "copying"
        } else {
            "active"
        }
    );
    assert_eq!(report["generation"], generation);
    assert_eq!(report["groups"], json!(groups));
    assert_eq!(report["destination"], json!(pending));
    assert_eq!(report["weight"], json!(pending.map(|_| 1)));
    assert_eq!(report["acks"], 2);
    assert_eq!(report["objects"], objects);
    assert_eq!(report["actions"], 1);
    assert_eq!(report["repairs"], 0);
    assert_eq!(report["aborts"], 0);
    let revision = report["revision"]
        .as_i64()
        .filter(|&n| n > 0)
        .expect("CONFIG revision");
    let claim = if report["worker_revision"].is_null() {
        None
    } else {
        Some(
            report["worker_revision"]
                .as_i64()
                .expect("copy worker revision"),
        )
    };
    Ok((revision, claim))
}

pub(super) fn observe(
    config: &Path,
    revision: i64,
    groups: [([u16; 3], &[Pin; 3]); 2],
    prepared: bool,
    offline: Option<u16>,
) -> Result<()> {
    let expected_exit = Some(i32::from(offline.is_some()));
    let report = |verb: &str, schema: &str| -> Result<Value> {
        let capture = process::output(service(verb).arg(config), START, CAPTURE)?;
        assert_eq!(
            capture.status.code(),
            expected_exit,
            "{verb} at revision {revision}, offline {offline:?}: {capture:?}"
        );
        let data: Value = serde_json::from_slice(&capture.stdout)?;
        assert_eq!(data["schema"], schema);
        assert_eq!(data["state"], if prepared { "copying" } else { "active" });
        assert_eq!(data["generation"], if prepared { 1 } else { 2 });
        assert_eq!(data["revision"], revision);
        assert_eq!(data["acks"], 2);
        assert_eq!(
            data["groups"].as_array().unwrap().len(),
            if prepared { 1 } else { 2 }
        );
        if !prepared {
            assert_eq!(data.get("destination"), Some(&Value::Null));
        }
        Ok(data)
    };
    let health = report("quorum-health", "forge-quorum-health-v1")?;
    let capacity = report("quorum-capacity", "forge-quorum-capacity-v1")?;
    assert_eq!(health["repairs"], 0);
    assert_eq!(capacity["catalog"]["repairs"]["used"], "0");
    assert_eq!(
        capacity["catalog"]["receipts"]["used"],
        if prepared { "2" } else { "5" }
    );
    assert_eq!(capacity["catalog"]["actions"]["used"], "1");
    assert_eq!(capacity["complete"], offline.is_none());

    for (index, (ports, pins)) in groups.into_iter().enumerate() {
        let pending_group = prepared && index == 1;
        let (h, c) = if pending_group {
            (&health["destination"], &capacity["destination"])
        } else {
            (&health["groups"][index], &capacity["groups"][index])
        };
        for group in [h, c] {
            assert_eq!(group["group"], index);
            assert_eq!(group["ports"], json!(ports));
            assert_eq!(group["weight"], 1);
            assert_eq!(
                group["buckets"],
                if prepared && index == 0 {
                    65_536
                } else {
                    32_768
                }
            );
            assert_eq!(group["owners"].as_array().unwrap().len(), 3);
        }
        let degraded = offline.is_some_and(|port| ports.contains(&port));
        assert_eq!(h["responding_members"], if degraded { 2 } else { 3 });
        assert_eq!(
            h["status"],
            if degraded { "one_unavailable" } else { "full" }
        );
        for (slot, (port, pin)) in ports.into_iter().zip(pins).enumerate() {
            let h = &h["owners"][slot];
            let c = &c["owners"][slot];
            assert_eq!(h["port"], port);
            assert_eq!(c["port"], port);
            if !pending_group {
                assert_eq!(c["expected_member"], pin.to_str().unwrap());
            }

            let missing = offline == Some(port);
            let status = if missing { "transport_error" } else { "ok" };
            assert_eq!(h["status"], status, "health group {index}, port {port}");
            assert_eq!(c["status"], status, "capacity group {index}, port {port}");
            if missing {
                assert_eq!(c.get("capacity"), Some(&Value::Null));
            } else {
                let sample = &c["capacity"];
                assert_eq!(sample["segment_writable"], true);
                assert_eq!(sample["bytes"]["limit"], "67108864");
                assert_eq!(sample["parts"]["limit"], "4096");
                if pending_group {
                    assert_eq!(sample["objects"]["used"], "0");
                } else if index == 1 {
                    assert_eq!(sample["objects"]["used"], "3");
                }
            }
        }
        for field in ["quota_headroom", "filesystem_available_bytes"] {
            if degraded {
                assert_eq!(c.get(field), Some(&Value::Null));
            } else {
                assert!(
                    c[field].is_object(),
                    "missing {field} for group {index}: {c}"
                );
            }
        }
    }
    Ok(())
}

pub(super) fn coverage(output: &[u8], logical_bytes: usize) -> Result<()> {
    let line = std::str::from_utf8(output)?.trim();
    assert_eq!(
        line,
        format!(
            "state=active generation=2 covered=5 scanned=5 moving=3 logical_bytes={logical_bytes}"
        )
    );
    Ok(())
}

pub(super) async fn inventory(channel: Channel, pin: &Pin, blobs: &[&Blob]) {
    const INVENTORY: &str = "x-forge-large-inventory-v1";
    let mut req = Request::new(ListRequest::default());
    req.set_timeout(RPC);
    req.metadata_mut().insert(
        "x-forge-static-replica-v1",
        format!("large-v1.{}", pin.to_str().unwrap())
            .parse()
            .unwrap(),
    );
    req.metadata_mut().insert(INVENTORY, Pin::from_static("1"));
    let response = MigrationClient::new(channel)
        .max_decoding_message_size(8192)
        .list_cas(req)
        .await
        .expect("typed pinned inventory after shared append");
    assert_eq!(
        response.metadata().get(INVENTORY),
        Some(&Pin::from_static("1"))
    );
    let page = response.into_inner();
    assert!(!page.more);
    let mut expected: Vec<_> = blobs
        .iter()
        .map(|blob| Entry {
            digest: blob.key.to_vec(),
            size: blob.size as u64,
        })
        .collect();
    expected.sort_unstable_by(|a, b| a.digest.cmp(&b.digest));
    assert_eq!(page.entries, expected);
}
