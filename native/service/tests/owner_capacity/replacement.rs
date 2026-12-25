//! Real local owners with asymmetric inventories and one disconnected port.

use super::{
    EXIT, START, process,
    rpc::{Blob, Client},
    support::{Service, TestRoot},
};
use serde_json::{Value, json};
use std::{
    fs,
    path::Path,
    process::{Command, Output},
    time::Duration,
};

const MASKS: [u8; 8] = [0b010, 0b101, 0b001, 0b100, 0b101, 0b100, 0b001, 0b101];

struct Preflight<'a> {
    root: &'a TestRoot,
    actions: &'a Path,
    authority: u16,
    missing: u16,
}

impl Preflight<'_> {
    async fn run(&self, generation: u64, limit: usize, cursor: &str) -> Output {
        let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
        command
            .env_clear()
            .current_dir(self.root.path())
            .arg("replacement-preflight")
            .arg(self.actions)
            .args([
                &self.authority.to_string(),
                &generation.to_string(),
                &self.missing.to_string(),
                &limit.to_string(),
                cursor,
            ]);
        tokio::task::spawn_blocking(move || {
            process::output(&mut command, Duration::from_secs(8), 4096)
        })
        .await
        .unwrap()
        .unwrap()
    }
}

fn refusal(out: Output, detail: Option<&str>) {
    assert_eq!(out.status.code(), Some(1), "{out:?}");
    assert!(out.stdout.is_empty(), "{out:?}");
    if let Some(detail) = detail {
        assert!(
            String::from_utf8_lossy(&out.stderr).contains(detail),
            "{out:?}"
        );
    }
}

fn owner(root: &TestRoot, path: &Path, port: u16, reopen: bool) -> Service {
    let mut command = root.owner(path, port);
    command.env("FORGE_PREFILL_SOURCE", "1");
    if reopen {
        command.env("FORGE_REQUIRE_EXISTING_STORE", "1");
    }
    let service = root.start(command, START).unwrap();
    if port != 0 {
        assert_eq!(service.ready.address.port(), port);
    }
    service
}

fn stop(mut owner: Service) {
    assert!(owner.terminate(EXIT).unwrap().status.success());
}

fn volume(rows: &[(&Blob, u8)], include: impl Fn(u8) -> bool) -> Value {
    let (mut count, mut bytes) = (0, 0);
    for &(blob, mask) in rows {
        if include(mask) {
            count += 1;
            bytes += blob.bytes.len();
        }
    }
    json!({"rows": count, "logical_bytes": bytes})
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn replacement_preflight_pages_only_live_pinned_survivors() {
    let root = TestRoot::new().unwrap();
    let actions = root.store("replacement-authority").unwrap();
    let paths =
        std::array::from_fn::<_, 3, _>(|slot| root.store(&format!("owner-{slot}")).unwrap());
    let owners = paths.each_ref().map(|path| owner(&root, path, 0, false));
    let ports = owners.each_ref().map(|owner| owner.ready.address.port());
    let router = root
        .start(root.router(&actions, 0, &[ports]), START)
        .unwrap();
    let preflight = Preflight {
        root: &root,
        actions: &actions,
        authority: router.ready.address.port(),
        missing: ports[1],
    };
    let placement = fs::read(actions.join("placement.v1")).unwrap();
    let membership = fs::read(actions.join("members.v1")).unwrap();

    refusal(
        preflight.run(1, 128, "start").await,
        Some("has a listening endpoint"),
    );
    let mut blobs: Vec<_> = (0..294)
        .map(|i| Blob::new(format!("replacement-{i}-{}", "p".repeat(i % 37)).into_bytes()))
        .collect();
    blobs.sort_unstable_by(|a, b| a.digest.hash.cmp(&b.digest.hash));
    let ledger: Vec<_> = blobs.iter().zip(MASKS.into_iter().cycle()).collect();
    for (slot, owner) in owners.iter().enumerate() {
        let client = Client::connect(owner).await.unwrap();
        let seeded: Vec<_> = ledger
            .iter()
            .filter_map(|&(blob, mask)| (mask & (1 << slot) != 0).then_some(blob))
            .collect();
        for batch in seeded.chunks(32) {
            client.put(batch).await.unwrap();
        }
    }

    let [a, missing, b] = owners;
    stop(missing);
    refusal(
        preflight.run(2, 128, "start").await,
        Some("generation changed"),
    );
    refusal(preflight.run(1, 129, "start").await, Some("1..128"));
    let wrong_port = Preflight {
        authority: (1..)
            .find(|port| !ports.contains(port) && *port != preflight.authority)
            .unwrap(),
        ..preflight
    };
    refusal(
        wrong_port.run(1, 128, "start").await,
        Some("action authority differs"),
    );

    let expected: Vec<_> = ledger
        .iter()
        .copied()
        .filter(|&(_, mask)| mask & 0b101 != 0)
        .collect();
    assert!(expected.len() > 128 && expected.len() < ledger.len());
    let first = preflight.run(1, 128, "start").await;
    assert!(first.status.success(), "{first:?}");
    let first: Value = serde_json::from_slice(&first.stdout).unwrap();
    let token = first["next_cursor"].as_str().unwrap();
    let (check, hash) = token.split_once(':').unwrap();
    assert_eq!(hash, expected[127].0.digest.hash);
    let changed = format!("{check}:{}", "00".repeat(32));
    refusal(
        preflight.run(1, 47, &changed).await,
        Some("invalid replacement cursor"),
    );

    // Loss of a survivor is a failed observation. A same-port substitute
    // with the wrong pin must also fail, leaving the same cursor usable.
    stop(a);
    refusal(preflight.run(1, 47, token).await, None);
    let substitute = owner(&root, &root.store("substitute").unwrap(), ports[0], false);
    refusal(
        preflight.run(1, 47, token).await,
        Some("wrong storage member"),
    );
    stop(substitute);
    let a = owner(&root, &paths[0], ports[0], true);

    let mut cursor = String::from("start");
    let mut offset = 0;
    for page_number in 0..8 {
        let limit = if page_number == 0 { 128 } else { 47 };
        let report = if page_number == 0 {
            first.clone()
        } else {
            let out = preflight.run(1, limit, &cursor).await;
            assert!(out.status.success(), "{out:?}");
            serde_json::from_slice(&out.stdout).unwrap()
        };
        let end = (offset + limit).min(expected.len());
        let rows = &expected[offset..end];
        let next = report["next_cursor"].as_str().unwrap();
        let more = end < expected.len();
        if more {
            let (_, hash) = next.split_once(':').unwrap();
            assert_eq!(hash, rows.last().unwrap().0.digest.hash);
        } else {
            assert_eq!(next, "done");
        }
        assert_eq!(
            report,
            json!({
                "version":1, "inventory":"live_survivor_metadata", "generation":1, "group":0,
                "missing_port":ports[1], "missing_probe":"connection_refused",
                "scanned_rows":rows.len(), "historical_rows":0,
                "observed":volume(rows, |_| true),
                "on_both_survivors":volume(rows, |mask| mask == 0b101),
                "survivors":[
                    {"port":ports[0], "only":volume(rows, |mask| mask == 0b001)},
                    {"port":ports[2], "only":volume(rows, |mask| mask == 0b100)},
                ],
                "disagreement_rows":rows.iter().filter(|&&(_, mask)| mask != 0b101).count(),
                "truncated":more, "next_cursor":next, "snapshot":false, "payloads_verified":false,
            })
        );
        offset = end;
        if !more {
            break;
        }
        cursor = next.to_owned();
    }
    assert_eq!(offset, expected.len());
    assert_eq!(fs::read(actions.join("placement.v1")).unwrap(), placement);
    assert_eq!(fs::read(actions.join("members.v1")).unwrap(), membership);
    for (service, bit) in [(a, 0b001), (b, 0b100)] {
        let client = Client::connect(&service).await.unwrap();
        for batch in ledger.chunks(32) {
            let (hits, misses): (Vec<_>, Vec<_>) = batch
                .iter()
                .copied()
                .partition(|&(_, mask)| mask & bit != 0);
            let hits: Vec<_> = hits.into_iter().map(|(blob, _)| blob).collect();
            let misses: Vec<_> = misses.into_iter().map(|(blob, _)| blob).collect();
            client.verify(&hits, &misses).await.unwrap();
        }
        drop(client);
        stop(service);
    }
    stop(router);
}
