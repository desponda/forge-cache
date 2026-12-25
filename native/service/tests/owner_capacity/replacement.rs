//! Real local owners with asymmetric inventories and one disconnected port.

use super::{
    EXIT, START, process,
    rpc::{Blob, Client, digest},
    support::{Service, TestRoot},
    wire::build::bazel::remote::execution::v2::{ActionResult, OutputFile},
};
use forge_service::store::Store;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    fs,
    net::Ipv4Addr,
    path::Path,
    process::{Command, Output},
    time::Duration,
};
use tokio::net::TcpSocket;

const LEFT: u8 = 0b001;
const MISSING: u8 = 0b010;
const RIGHT: u8 = 0b100;
const SURVIVORS: u8 = LEFT | RIGHT;
const ALL: u8 = SURVIVORS | MISSING;
const MASKS: [u8; 8] = [MISSING, SURVIVORS, LEFT, RIGHT, ALL, RIGHT, LEFT, SURVIVORS];

pub(super) struct Preflight<'a> {
    root: &'a TestRoot,
    actions: &'a Path,
    authority: u16,
    missing: u16,
}

impl<'a> Preflight<'a> {
    pub(super) fn new(root: &'a TestRoot, actions: &'a Path, authority: u16, missing: u16) -> Self {
        Self {
            root,
            actions,
            authority,
            missing,
        }
    }

    pub(super) async fn run(&self, generation: u64, limit: usize, cursor: &str) -> Output {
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

pub(super) fn refusal(out: Output, detail: Option<&str>) {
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

fn reserve_offline_port(port: u16) -> TcpSocket {
    let socket = TcpSocket::new_v4().unwrap();
    // Bind across the owner's TIME_WAIT, then exclude other reuse-enabled
    // test listeners until this fixture restarts the owner at the same port.
    socket.set_reuseaddr(true).unwrap();
    socket.bind((Ipv4Addr::LOCALHOST, port).into()).unwrap();
    socket.set_reuseaddr(false).unwrap();
    socket
}

fn late_blob(after: &str, ahead: bool) -> Blob {
    let padding = if ahead { 1101 } else { 2011 };
    (0..512)
        .map(|i| Blob::new(format!("late-replacement-{i}-{}", "q".repeat(padding)).into_bytes()))
        .find(|blob| (blob.digest.hash.as_str() > after) == ahead && blob.digest.hash != after)
        .expect("deterministic late object on the selected side of the cursor")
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

fn page(out: Output) -> Value {
    assert!(out.status.success(), "{out:?}");
    serde_json::from_slice(&out.stdout).unwrap()
}

fn check_page(report: &Value, ports: [u16; 3], rows: &[(&Blob, u8)], more: bool) {
    let next = report["next_cursor"].as_str().unwrap();
    if more {
        let (_, hash) = next.split_once(':').unwrap();
        assert_eq!(hash, rows.last().unwrap().0.digest.hash);
    } else {
        assert_eq!(next, "done");
    }
    assert_eq!(
        report,
        &json!({
            "version":1, "inventory":"live_survivor_metadata", "generation":1, "group":0,
            "missing_port":ports[1], "missing_probe":"connection_refused",
            "scanned_rows":rows.len(), "historical_rows":0,
            "observed":volume(rows, |_| true),
            "on_both_survivors":volume(rows, |mask| mask & SURVIVORS == SURVIVORS),
            "survivors":[
                {"port":ports[0], "only":volume(rows, |mask| mask & SURVIVORS == LEFT)},
                {"port":ports[2], "only":volume(rows, |mask| mask & SURVIVORS == RIGHT)},
            ],
            "disagreement_rows":rows.iter().filter(|&&(_, mask)| mask & SURVIVORS != SURVIVORS).count(),
            "truncated":more, "next_cursor":next, "snapshot":false, "payloads_verified":false,
        })
    );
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
    let preflight = Preflight::new(&root, &actions, router.ready.address.port(), ports[1]);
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
    let mut ledger: Vec<_> = blobs.iter().zip(MASKS.into_iter().cycle()).collect();
    let routed = Client::connect(&router).await.unwrap();
    let acknowledged: Vec<_> = ledger
        .iter()
        .filter_map(|&(blob, mask)| (mask == ALL).then_some(blob))
        .collect();
    for batch in acknowledged.chunks(32) {
        routed.put(batch).await.unwrap();
    }
    let action_bytes = b"action recorded before replacement preflight";
    let action = digest(action_bytes);
    let result = ActionResult {
        output_files: vec![OutputFile {
            path: "artifact".into(),
            digest: Some(acknowledged[0].digest.clone()),
            ..Default::default()
        }],
        ..Default::default()
    };
    assert_eq!(routed.update(&action, &result).await.unwrap(), result);
    for (slot, owner) in owners.iter().enumerate() {
        let client = Client::connect(owner).await.unwrap();
        let seeded: Vec<_> = ledger
            .iter()
            .filter_map(|&(blob, mask)| (mask != ALL && mask & (1 << slot) != 0).then_some(blob))
            .collect();
        for batch in seeded.chunks(32) {
            client.put(batch).await.unwrap();
        }
    }

    let [a, missing, b] = owners;
    stop(missing);
    let missing_reservation = reserve_offline_port(ports[1]);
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

    let mut expected: Vec<_> = ledger
        .iter()
        .copied()
        .filter(|&(_, mask)| mask & SURVIVORS != 0)
        .collect();
    assert!(expected.len() > 128 && expected.len() < ledger.len());
    let first = page(preflight.run(1, 128, "start").await);
    check_page(&first, ports, &expected[..128], true);
    let token = first["next_cursor"].as_str().unwrap();
    let (check, hash) = token.split_once(':').unwrap();
    let changed = format!("{check}:{}", "00".repeat(32));
    refusal(
        preflight.run(1, 47, &changed).await,
        Some("invalid replacement cursor"),
    );

    // Move the inventory on both sides of the saved cursor while one owner
    // is missing. The resumed suffix must include only the newer forward key.
    let behind = late_blob(hash, false);
    let ahead = late_blob(hash, true);
    let available = Client::connect(&b).await.unwrap();
    available.put(&[&behind, &ahead]).await.unwrap();
    let ahead_at = expected.partition_point(|&(blob, _)| blob.digest.hash < ahead.digest.hash);
    assert!(ahead_at >= 128);
    expected.insert(ahead_at, (&ahead, RIGHT));
    ledger.extend([(&behind, RIGHT), (&ahead, RIGHT)]);
    assert!(expected[128..].iter().any(|&(_, mask)| mask == LEFT));

    // Loss of a survivor is a failed observation. A same-port substitute
    // with the wrong pin must also fail, leaving the same cursor usable.
    stop(a);
    let offline = reserve_offline_port(ports[0]);
    available.verify(&[&behind, &ahead], &[]).await.unwrap();
    refusal(preflight.run(1, 47, token).await, None);
    drop(available);
    drop(offline);
    let substitute = owner(&root, &root.store("substitute").unwrap(), ports[0], false);
    refusal(
        preflight.run(1, 47, token).await,
        Some("wrong storage member"),
    );
    stop(substitute);
    let a = owner(&root, &paths[0], ports[0], true);

    let mut cursor = token.to_owned();
    let pages = expected[128..].chunks(47);
    let count = pages.len();
    for (index, rows) in pages.enumerate() {
        let report = page(preflight.run(1, 47, &cursor).await);
        check_page(&report, ports, rows, index + 1 < count);
        cursor = report["next_cursor"].as_str().unwrap().to_owned();
    }
    assert_eq!(cursor, "done");
    let behind_at = expected.partition_point(|&(blob, _)| blob.digest.hash < behind.digest.hash);
    assert!(behind_at < 128);
    expected.insert(behind_at, (&behind, RIGHT));
    check_page(
        &page(preflight.run(1, 128, "start").await),
        ports,
        &expected[..128],
        true,
    );
    assert_eq!(routed.action(&action).await.unwrap(), result);

    drop(missing_reservation);
    let missing = owner(&root, &paths[1], ports[1], true);
    refusal(
        preflight.run(1, 47, token).await,
        Some("has a listening endpoint"),
    );
    assert_eq!(fs::read(actions.join("placement.v1")).unwrap(), placement);
    assert_eq!(fs::read(actions.join("members.v1")).unwrap(), membership);
    for (service, bit) in [(a, LEFT), (b, RIGHT), (missing, MISSING)] {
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
    drop(routed);
    stop(router);
    let store = Store::open_existing(&actions, 16 << 20, 1024, 4096).unwrap();
    let fingerprint: [u8; 32] = Sha256::digest(membership).into();
    assert_eq!(store.placement_receipt().unwrap(), Some((1, fingerprint)));
    assert_eq!(
        store
            .get_action(
                Sha256::digest(action_bytes).into(),
                action_bytes.len() as u64
            )
            .unwrap(),
        Some(prost::Message::encode_to_vec(&result))
    );
}
