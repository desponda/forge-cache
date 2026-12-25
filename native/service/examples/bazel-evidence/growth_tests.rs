use super::*;
use serde_json::json;
use sha2::{Digest, Sha256};
use std::fs;
use std::io::ErrorKind;
use std::os::unix::fs::{DirBuilderExt, symlink};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

const PORTS: [u16; 9] = [
    41000, 41001, 41002, 41003, 41004, 41005, 41006, 41007, 41008,
];
const ROUTER: u16 = 41020;
const INSPECT: &str = concat!(
    "generation=2\n",
    "group=0 ports=41000,41001,41002 weight=1 buckets=16384\n",
    "group=1 ports=41003,41004,41005 weight=1 buckets=16384\n",
    "group=2 ports=41006,41007,41008 weight=2 buckets=32768\n",
);
const ADMIN_EDIT: &str = "// shared version one\n// admin edited during outage\n";
const BIN_PREFIX: &str = "bazel-out/k8-fastbuild/bin";
const FIRST_PAGE: &str = "/api/inventory";

fn layout() -> Layout {
    Layout::new(PORTS, ROUTER).ok().unwrap()
}

fn reject<T>(result: Result<T>, diagnostic: &str) {
    match result {
        Ok(_) => panic!("expected refusal containing {diagnostic:?}"),
        Err(error) => assert!(
            error.contains(diagnostic),
            "{error:?} does not contain {diagnostic:?}"
        ),
    }
}

struct Fixture(PathBuf);

impl Fixture {
    fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let root = loop {
            let id = NEXT.fetch_add(1, Ordering::Relaxed);
            let candidate =
                std::env::temp_dir().join(format!("bazel-growth-{}-{id}", std::process::id()));
            match fs::DirBuilder::new().mode(0o700).create(&candidate) {
                Ok(()) => break candidate,
                Err(e) if e.kind() == ErrorKind::AlreadyExists => continue,
                Err(e) => panic!("cannot create {}: {e}", candidate.display()),
            }
        };
        let fixture = Self(root);
        evidence::create_fixture(&fixture.0).unwrap();
        fixture
    }

    fn build(&self, name: &str, edited: bool, misses: &[&str]) -> PathBuf {
        let workspace = self.0.join("fixture");
        if edited {
            fs::write(
                workspace.join("admin.js"),
                b"// admin edited during outage\n",
            )
            .unwrap();
        }
        let bin = self
            .0
            .join(name)
            .join("execroot/bundle_fixture")
            .join(BIN_PREFIX);
        fs::create_dir_all(&bin).unwrap();
        // Literal outputs and expected misses are independent of the phase validator.
        let admin = if edited {
            (ADMIN_EDIT, "52\n")
        } else {
            ("// shared version one\n// admin version one\n", "43\n")
        };
        for (app, body, size) in [
            ("admin", admin.0, admin.1),
            (
                "shop",
                "// shared version one\n// shop version one\n",
                "42\n",
            ),
            ("isolated", "// isolated version one\n", "24\n"),
        ] {
            fs::write(bin.join(format!("{app}.bundle")), body).unwrap();
            fs::write(bin.join(format!("{app}.sources")), size).unwrap();
        }
        let link = workspace.join("bazel-bin");
        if link.is_symlink() {
            fs::remove_file(&link).unwrap();
        }
        symlink(&bin, link).unwrap();
        let mut log = String::new();
        for output in [
            "shop.bundle",
            "isolated.sources",
            "admin.sources",
            "isolated.bundle",
            "shop.sources",
            "admin.bundle",
        ] {
            let hit = !misses.contains(&output);
            let row = json!({
                "mnemonic": if output.ends_with(".bundle") { "BundleJS" } else { "SourceIndex" },
                "listedOutputs": [format!("{BIN_PREFIX}/{output}")],
                "runner": if hit { "remote cache hit" } else { "local" },
                "cacheHit": hit,
            });
            log.push_str(&row.to_string());
            log.push('\n');
        }
        fs::write(self.0.join(format!("{name}.json")), log).unwrap();
        bin
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn artifact_for(bytes: &[u8]) -> Artifact {
    Artifact {
        bytes: bytes.len(),
        sha256: format!("{:x}", Sha256::digest(bytes)),
    }
}

fn reports() -> (Report, Report) {
    let fixture = Fixture::new();
    fixture.build(
        "growth-cold",
        false,
        &[
            "admin.bundle",
            "admin.sources",
            "isolated.bundle",
            "isolated.sources",
            "shop.bundle",
            "shop.sources",
        ],
    );
    let cold = Phase::Cold.verify(&fixture.0).unwrap();
    fixture.build(
        "growth-degraded-edit",
        true,
        &["admin.bundle", "admin.sources"],
    );
    let edit = Phase::DegradedEdit.verify(&fixture.0).unwrap();
    (cold, edit)
}

#[test]
fn six_growth_builds_use_literal_hit_and_miss_expectations() {
    let fixture = Fixture::new();
    for (phase, name, edited, misses) in [
        (
            Phase::Cold,
            "growth-cold",
            false,
            &[
                "admin.bundle",
                "admin.sources",
                "isolated.bundle",
                "isolated.sources",
                "shop.bundle",
                "shop.sources",
            ][..],
        ),
        (Phase::Warm, "growth-warm", false, &[][..]),
        (Phase::DegradedWarm, "growth-degraded-warm", false, &[][..]),
        (
            Phase::DegradedEdit,
            "growth-degraded-edit",
            true,
            &["admin.bundle", "admin.sources"][..],
        ),
        (
            Phase::DegradedEditedWarm,
            "growth-degraded-edited-warm",
            true,
            &[][..],
        ),
        (Phase::RestartedWarm, "growth-restarted-warm", true, &[][..]),
        (Phase::ReopenedWarm, "growth-reopened-warm", true, &[][..]),
    ] {
        assert_eq!(phase.name(), name);
        fixture.build(name, edited, misses);
        let report = phase.verify(&fixture.0).unwrap();
        assert_eq!(
            (report.hits, report.misses, report.artifacts.len()),
            (6 - misses.len(), misses.len(), 6)
        );
    }
}

#[test]
fn growth_refuses_miss_corrupt_bytes_and_stale_output_tree() {
    let fixture = Fixture::new();
    fixture.build("growth-reopened-warm", true, &["admin.sources"]);
    reject(
        Phase::ReopenedWarm.verify(&fixture.0),
        "admin.sources: expected remote cache hit",
    );
    let warm = fixture.build("growth-warm", false, &[]);
    let degraded = fixture.build("growth-degraded-warm", false, &["admin.bundle"]);
    reject(
        Phase::DegradedWarm.verify(&fixture.0),
        "admin.bundle: expected remote cache hit",
    );
    let log = fixture.0.join("growth-degraded-warm.json");
    let healed = fs::read_to_string(&log)
        .unwrap()
        .replace("\"cacheHit\":false", "\"cacheHit\":true")
        .replace("\"runner\":\"local\"", "\"runner\":\"remote cache hit\"");
    fs::write(log, healed).unwrap();
    fs::write(degraded.join("admin.bundle"), [0; 43]).unwrap();
    reject(
        Phase::DegradedWarm.verify(&fixture.0),
        "output bytes differ",
    );
    let link = fixture.0.join("fixture/bazel-bin");
    fs::remove_file(&link).unwrap();
    symlink(warm, link).unwrap();
    reject(
        Phase::DegradedWarm.verify(&fixture.0),
        "outside the current output tree",
    );
}

#[test]
fn layout_and_moved_object_count_are_independent() {
    let layout = layout();
    layout
        .verify_growth("generation=2 moved_objects=2 copies=3", INSPECT)
        .unwrap();
    for summary in [
        "generation=2 moved_objects=1 copies=3",
        "generation=2 moved_objects=0 copies=3",
        "generation=2 moved_objects=oops copies=3",
        "moved_objects=2 moved_objects=3",
    ] {
        reject(layout.verify_growth(summary, INSPECT), "moved objects");
    }
    for inspection in [
        INSPECT.replace("generation=2", "generation=1"),
        INSPECT.replace("weight=2 buckets=32768", "weight=1 buckets=32768"),
        INSPECT.replace("41006,41007,41008", "41007,41006,41008"),
        INSPECT.replace("buckets=32768", "buckets=32767"),
        format!("{INSPECT}group=3 ports=1,2,3 weight=1 buckets=1\n"),
    ] {
        reject(
            layout.verify_growth("moved_objects=2", &inspection),
            "ordered triples",
        );
    }
    reject(Layout::new(PORTS, 41008), "nonzero and distinct");
}

const LIVE: &str = "generation=2 scanned=6 moved=2 bytes=67 writes=6 actions=6\n";

#[test]
fn live_growth_accepts_exact_fixture_and_bounds_additional_cas_rows() {
    let (cold, _) = reports();
    let known_bytes =
        cold.artifacts["admin.bundle"].bytes + cold.artifacts["isolated.bundle"].bytes;
    assert_eq!((cold.artifacts.len(), known_bytes), (6, 67));
    let layout = layout();
    for summary in [
        LIVE,
        // Two additional scanned CAS rows and one additional moved object.
        "generation=2 scanned=8 moved=3 bytes=68 writes=9 actions=6",
        "generation=2 scanned=8 moved=3 bytes=16777283 writes=9 actions=6",
        "actions=6 writes=6 bytes=67 moved=2 scanned=393216 generation=2",
    ] {
        layout.verify_live_growth(summary, INSPECT).unwrap();
    }
}

#[test]
fn live_growth_rejects_contradictory_counters_and_placement() {
    let layout = layout();
    for (field, changed, reason) in [
        ("generation=2", "generation=1", "generation 2"),
        ("actions=6", "actions=5", "six actions"),
        ("actions=6", "actions=7", "six actions"),
        ("scanned=6", "scanned=5", "scanned or moved"),
        ("scanned=6", "scanned=393217", "scanned or moved"),
        ("moved=2", "moved=1", "scanned or moved"),
        ("moved=2", "moved=3", "scanned or moved"),
        ("writes=6", "writes=5", "three copies"),
        ("writes=6", "writes=7", "three copies"),
        ("bytes=67", "bytes=66", "logical byte"),
        ("bytes=67", "bytes=68", "logical byte"),
    ] {
        reject(
            layout.verify_live_growth(&LIVE.replace(field, changed), INSPECT),
            reason,
        );
    }
    reject(
        layout.verify_live_growth(
            "generation=2 scanned=65541 moved=65537 bytes=65602 writes=196611 actions=6",
            INSPECT,
        ),
        "scanned or moved",
    );
    for bytes in [67, 16_777_284] {
        let summary = format!("generation=2 scanned=7 moved=3 bytes={bytes} writes=9 actions=6");
        reject(layout.verify_live_growth(&summary, INSPECT), "logical byte");
    }
    for inspection in [
        INSPECT.replace("generation=2", "generation=1"),
        INSPECT.replace("41006,41007,41008", "41008,41007,41006"),
        INSPECT.replace("weight=2 buckets=32768", "weight=1 buckets=16384"),
    ] {
        reject(
            layout.verify_live_growth(LIVE, &inspection),
            "ordered triples",
        );
    }
}

#[test]
fn live_growth_requires_one_complete_numeric_summary() {
    let layout = layout();
    for (summary, reason) in [
        (String::new(), "one live growth summary line"),
        (format!("{LIVE}{LIVE}"), "one live growth summary line"),
        (
            format!("{} actions=6", LIVE.trim_end()),
            "duplicate live growth field actions",
        ),
        (
            format!("{} copies=3", LIVE.trim_end()),
            "unknown live growth field copies",
        ),
        (
            LIVE.replace(" actions=6", ""),
            "missing live growth summary field",
        ),
        (
            LIVE.replace("moved=2", "moved"),
            "malformed live growth summary field",
        ),
        (
            LIVE.replace("moved=2", "moved=+2"),
            "invalid live growth count moved",
        ),
        (
            LIVE.replace("moved=2", "moved=18446744073709551616"),
            "invalid live growth count moved",
        ),
        (" ".repeat(65_537), "exceeds 64 KiB"),
    ] {
        reject(layout.verify_live_growth(&summary, INSPECT), reason);
    }
}

fn local(port: u16) -> Option<SocketAddrV4> {
    Some(SocketAddrV4::new(Ipv4Addr::LOCALHOST, port))
}

#[test]
fn topology_requires_live_survivors_and_a_restart_at_the_original_port() {
    let layout = layout();
    let mut running = BTreeMap::new();
    layout.verify_running(LiveSet::Stopped, &running).unwrap();
    running.insert("actions".into(), local(ROUTER));
    for (i, port) in PORTS.into_iter().enumerate() {
        running.insert(format!("owner-{i}"), local(port));
        if i == 5 {
            layout.verify_running(LiveSet::Initial, &running).unwrap();
        }
    }
    layout.verify_running(LiveSet::Expanded, &running).unwrap();
    running.remove("owner-6");
    layout.verify_running(LiveSet::Degraded, &running).unwrap();
    reject(
        layout.verify_running(LiveSet::Expanded, &running),
        "wrong active services",
    );
    running.insert("owner-7".into(), None);
    reject(
        layout.verify_running(LiveSet::Degraded, &running),
        "owner-7 exited",
    );
    running.insert("owner-7".into(), local(41007));
    running.insert("owner-6".into(), None);
    reject(
        layout.verify_running(LiveSet::Expanded, &running),
        "owner-6 exited",
    );
    running.insert("owner-6".into(), local(41009));
    reject(
        layout.verify_running(LiveSet::Expanded, &running),
        "expected 127.0.0.1:41006",
    );
    running.insert("owner-6".into(), local(41006));
    layout.verify_running(LiveSet::Expanded, &running).unwrap();
}

fn metrics(origins: u64, hits: u64, bytes: u64, joined: u64) -> String {
    format!(
        "forge_cache_bytestream_reads_total{{role=\"origin\"}} {origins}\n\
         forge_cache_bytestream_reads_total{{role=\"joined\"}} {joined}\n\
         forge_cache_batch_read_blobs_items_total{{outcome=\"hit\"}} {hits}\n\
         forge_cache_batch_read_blobs_verified_bytes_total {bytes}\n"
    )
}

fn samples<'a>(
    before: &'a str,
    after: &'a str,
    other_before: &'a str,
    other_after: &'a str,
) -> [OwnerReads<'a>; 2] {
    [
        OwnerReads {
            port: 41007,
            before,
            after,
        },
        OwnerReads {
            port: 41008,
            before: other_before,
            after: other_after,
        },
    ]
}

#[test]
fn origin_batch_and_mixed_reads_have_distinct_minimum_evidence() {
    let (cold, _) = reports();
    let zero = metrics(0, 0, 0, 0);
    let before = metrics(2, 0, 0, 0);
    for (origins, hits, bytes) in [(4, 0, 0), (2, 2, 67), (3, 1, 24)] {
        let after = metrics(2 + origins, hits, bytes, 0);
        assert_eq!(
            verify_replay_reads(&layout(), &cold, samples(&before, &after, &zero, &zero)).unwrap(),
            ReplayReads {
                origins: u128::from(origins),
                batch_hits: u128::from(hits),
                batch_bytes: u128::from(bytes)
            },
        );
    }
    for after in [
        metrics(4, 0, 0, 50),      // Validation and joined reads.
        metrics(4, 2, 0, 0),       // Batch hits without bytes.
        metrics(4, 2, 66, 0),      // One byte short across both outputs.
        metrics(5, 1, 23, 0),      // One byte short for the smaller output.
        metrics(2, 20, 10_000, 0), // Batch traffic cannot establish action validation.
        before.clone(),
    ] {
        reject(
            verify_replay_reads(&layout(), &cold, samples(&before, &after, &zero, &zero)),
            "growth-degraded-warm",
        );
    }
}

#[test]
fn a_reset_or_missing_series_cannot_be_hidden_by_another_owner() {
    let (cold, _) = reports();
    let zero = metrics(0, 0, 0, 0);
    let before = metrics(2, 0, 0, 0);
    let other = metrics(10, 0, 0, 0);
    reject(
        verify_replay_reads(&layout(), &cold, samples(&before, &zero, &zero, &other)),
        "regressed",
    );
    let absent =
        metrics(6, 0, 0, 0).replace("forge_cache_batch_read_blobs_verified_bytes_total 0\n", "");
    reject(
        verify_replay_reads(&layout(), &cold, samples(&before, &absent, &zero, &zero)),
        READ_COUNTERS[2],
    );
    let duplicate = format!("{other}{}", metrics(1, 0, 0, 0));
    reject(
        verify_replay_reads(&layout(), &cold, samples(&before, &duplicate, &zero, &zero)),
        "duplicate",
    );
    let mut incorrect = samples(&before, &other, &zero, &zero);
    incorrect[0].port = 41006;
    reject(
        verify_replay_reads(&layout(), &cold, incorrect),
        "surviving incoming owners",
    );
}

fn row(bytes: &[u8]) -> Value {
    let artifact = artifact_for(bytes);
    json!({"kind":"cas", "hash":artifact.sha256, "sizeBytes":artifact.bytes})
}

fn page(snapshot: &str, items: &[Value], next: Option<&str>) -> Vec<u8> {
    serde_json::to_vec(&json!({"snapshot":snapshot, "items":items, "nextCursor":next})).unwrap()
}

fn observe(
    inventory: &mut RepairInventory<'_>,
    now: Instant,
    status: u16,
    body: &[u8],
) -> Result<InventoryProgress> {
    let (path, _) = inventory.request(now)?;
    inventory.observe(&path, status, body, now)
}

#[test]
fn edited_outputs_are_distinct_from_each_other_and_all_seeded_entries() {
    let (cold, mut edited) = reports();
    let expected = edited_outputs(&cold, &edited).unwrap();
    assert_eq!(
        expected.0[0].sha256,
        artifact_for(ADMIN_EDIT.as_bytes()).sha256
    );
    assert_eq!(expected.0[1].sha256, artifact_for(b"52\n").sha256);
    assert_eq!((expected.0[0].bytes, expected.0[1].bytes), (52, 3));
    for (bytes, bucket) in [
        (ADMIN_EDIT.as_bytes(), 15_215),
        (b"52\n".as_slice(), 15_983),
    ] {
        let digest = Sha256::digest(bytes);
        assert_eq!(u16::from_le_bytes([digest[0], digest[1]]), bucket);
    }
    edited
        .artifacts
        .insert("admin.sources".into(), artifact_for(b"43\n"));
    reject(edited_outputs(&cold, &edited), "new CAS entries");
    edited
        .artifacts
        .insert("admin.sources".into(), artifact_for(ADMIN_EDIT.as_bytes()));
    reject(edited_outputs(&cold, &edited), "new CAS entries");
}

#[test]
fn inventory_allows_one_snapshot_across_pages_after_busy() {
    let (cold, edit) = reports();
    let now = Instant::now();
    let mut scan = RepairInventory::new(edited_outputs(&cold, &edit).unwrap(), now);
    assert_eq!(
        scan.request(now).unwrap(),
        (FIRST_PAGE.into(), Duration::from_secs(5))
    );
    assert_eq!(
        observe(&mut scan, now, 503, b"").unwrap(),
        InventoryProgress::Retry
    );
    let first = page("same", &[row(ADMIN_EDIT.as_bytes())], Some("next+page"));
    assert_eq!(
        observe(&mut scan, now, 200, &first).unwrap(),
        InventoryProgress::NextPage
    );
    assert_eq!(
        scan.request(now).unwrap().0,
        "/api/inventory?cursor=next%2Bpage"
    );
    let last = page("same", &[row(b"52\n")], None);
    assert_eq!(
        observe(&mut scan, now, 200, &last).unwrap(),
        InventoryProgress::Ready
    );
}

#[test]
fn inventory_requires_both_exact_cas_rows_before_deadline() {
    let (cold, edit) = reports();
    let now = Instant::now();
    let mut scan = RepairInventory::new(edited_outputs(&cold, &edit).unwrap(), now);
    let mut action = row(b"52\n");
    action["kind"] = json!("action");
    let partial = page("partial", &[row(ADMIN_EDIT.as_bytes()), action], None);
    assert_eq!(
        observe(&mut scan, now, 200, &partial).unwrap(),
        InventoryProgress::Retry
    );
    let late = now + Duration::from_secs(14);
    assert_eq!(scan.request(late).unwrap().1, Duration::from_secs(1));
    let complete = page("late", &[row(ADMIN_EDIT.as_bytes()), row(b"52\n")], None);
    reject(
        scan.observe(FIRST_PAGE, 200, &complete, now + Duration::from_secs(15)),
        "repair inventory deadline",
    );
    reject(
        scan.request(now + Duration::from_secs(15)),
        "missing edited outputs [\"admin.sources\"]",
    );
    let mut wrong = row(b"52\n");
    wrong["sizeBytes"] = json!(4);
    let wrong = page("wrong", &[row(ADMIN_EDIT.as_bytes()), wrong], None);
    reject(
        observe(&mut scan, now, 200, &wrong),
        "admin.sources: wrong size",
    );
}

#[test]
fn expired_snapshot_restarts_without_combining_previous_rows() {
    let (cold, edit) = reports();
    let now = Instant::now();
    let mut scan = RepairInventory::new(edited_outputs(&cold, &edit).unwrap(), now);
    reject(observe(&mut scan, now, 410, b""), "HTTP 410");
    let first = page("old", &[row(ADMIN_EDIT.as_bytes())], Some("next"));
    assert_eq!(
        observe(&mut scan, now, 200, &first).unwrap(),
        InventoryProgress::NextPage
    );
    assert_eq!(
        observe(&mut scan, now, 410, b"").unwrap(),
        InventoryProgress::Retry
    );
    assert_eq!(scan.request(now).unwrap().0, FIRST_PAGE);
    let partial = page("new", &[row(b"52\n")], None);
    assert_eq!(
        observe(&mut scan, now, 200, &partial).unwrap(),
        InventoryProgress::Retry
    );
    let complete = page("newer", &[row(ADMIN_EDIT.as_bytes()), row(b"52\n")], None);
    assert_eq!(
        observe(&mut scan, now, 200, &complete).unwrap(),
        InventoryProgress::Ready
    );
}

#[test]
fn inventory_refuses_snapshot_changes_duplicate_rows_and_repeated_cursors() {
    let (cold, edit) = reports();
    let now = Instant::now();
    let first = page("first", &[row(ADMIN_EDIT.as_bytes())], Some("next"));
    for (last, error) in [
        (
            page("other", &[row(b"52\n")], None),
            "inventory snapshot changed",
        ),
        (
            page("first", &[row(ADMIN_EDIT.as_bytes())], None),
            "duplicate inventory digest",
        ),
        (page("first", &[], Some("next")), "invalid inventory cursor"),
    ] {
        let mut scan = RepairInventory::new(edited_outputs(&cold, &edit).unwrap(), now);
        assert_eq!(
            observe(&mut scan, now, 200, &first).unwrap(),
            InventoryProgress::NextPage
        );
        reject(observe(&mut scan, now, 200, &last), error);
    }
}

#[test]
fn inventory_bounds_pages_body_and_requested_cursor() {
    let (cold, edit) = reports();
    let now = Instant::now();
    let mut scan = RepairInventory::new(edited_outputs(&cold, &edit).unwrap(), now);
    reject(
        scan.observe("/api/inventory?cursor=unsolicited", 200, b"", now),
        "does not match",
    );
    reject(observe(&mut scan, now, 200, &[b' '; 65537]), "64 KiB");
    reject(observe(&mut scan, now, 200, b"{"), "inventory JSON");
    for i in 0..7 {
        let cursor = i.to_string();
        assert_eq!(
            observe(&mut scan, now, 200, &page("one", &[], Some(&cursor))).unwrap(),
            InventoryProgress::NextPage
        );
    }
    reject(
        observe(&mut scan, now, 200, &page("one", &[], Some("8"))),
        "exceeded eight pages",
    );
}
