//! Run with cargo test --locked --offline --bin forge-service growth::recovery_tests.
use super::*;
use crate::{api, cas_dir::Dir};
use prost::Message;
use sha2::{Digest, Sha256};
use std::{
    fs::{File, OpenOptions},
    io::{ErrorKind, Write},
    os::unix::fs::FileExt,
    process::{Command, Stdio},
    thread,
    time::{Duration, Instant},
};

const BASE: [super::super::Ports; 1] = [[9101, 9102, 9103]];
const NEW: super::super::Ports = [9201, 9202, 9203];
const NEW_ARG: &str = "9201,9202,9203";
const WEIGHT: u16 = 2;
const BLOCK: usize = 4096;
const FIXTURE_CAPACITY: u64 = 64 << 10;
const PAYLOAD: &str = "payload.v1.seg";
const INPUT: &[u8] = b"stopped growth recovery";
const FULL_SOURCE: [&[u8]; 3] = [&[0, 1, 17]; 3];
const DISJOINT_SOURCE: [&[u8]; 3] = [&[0], &[1], &[]];
const MOVING: &[u8] = &[0, 1];

fn key(data: &[u8]) -> [u8; 32] {
    Sha256::digest(data).into()
}

fn directory(path: &Path) -> &str {
    path.to_str().unwrap()
}

fn triple(root: &Path, stem: &str) -> [String; 3] {
    std::array::from_fn(|i| directory(&root.join(format!("{stem}-{i}"))).to_owned())
}

fn create_dirs(paths: &[String]) {
    for path in paths {
        fs::create_dir(path).unwrap();
    }
}

fn open(path: &str) -> Store {
    Store::open(Path::new(path), FIXTURE_CAPACITY, 16, 16).unwrap()
}

fn put(store: &mut Store, ids: &[u8]) {
    for &id in ids {
        let data = [id; BLOCK];
        store.put(key(&data), &data).unwrap();
    }
}

fn verify(store: &Store, ids: &[u8]) {
    let summary = store.inventory_summary().unwrap();
    assert_eq!((summary.objects, summary.actions), (ids.len() as u64, 0));
    assert_eq!(store.audit(None).unwrap().parts, ids.len() as u64);
    for &id in ids {
        let expected = [id; BLOCK];
        let found = store.get(key(&expected), BLOCK as u64).unwrap();
        assert!(found.as_deref() == Some(expected.as_slice()), "blob {id}");
    }
}

fn stopped_growth(root: &Path, targets: &[String; 3], seeded: bool) -> Result<(u64, Progress)> {
    let paths = [triple(root, "old").as_slice(), targets].concat();
    run_growth(
        directory(&root.join("actions")),
        WEIGHT,
        NEW_ARG,
        &paths,
        seeded,
    )
}

fn error_kind(result: Result<(u64, Progress)>, expected: ErrorKind) {
    let Err(error) = result else {
        panic!("faulty stopped growth unexpectedly published");
    };
    assert_eq!(
        error
            .downcast_ref::<std::io::Error>()
            .map(std::io::Error::kind),
        Some(expected),
        "{error}"
    );
}

fn error_message(result: Result<(u64, Progress)>, expected: &str) {
    let Err(error) = result else {
        panic!("faulty stopped growth unexpectedly published");
    };
    assert_eq!(error.to_string(), expected);
}

struct Fixture {
    dir: Dir,
    actions: String,
    old: [String; 3],
    source: [&'static [u8]; 3],
    stage: [String; 3],
    before: Vec<u8>,
    action: Vec<u8>,
}

impl Fixture {
    fn new(source: [&'static [u8]; 3]) -> Self {
        let dir = Dir::new();
        let actions = directory(&dir.0.join("actions")).to_owned();
        let old = triple(&dir.0, "old");
        let stage = triple(&dir.0, "stage");
        create_dirs(&old);
        create_dirs(&stage);
        fs::create_dir(&actions).unwrap();
        super::super::bind_layout(Path::new(&actions), &BASE).unwrap();
        let ids = old
            .iter()
            .zip(source)
            .map(|(path, entries)| {
                let mut store = open(path);
                put(&mut store, entries);
                store.ensure_member_id().unwrap()
            })
            .collect();
        let members = Members {
            large: false,
            ids,
            generation: 1,
            added: Vec::new(),
        };
        members.publish(Path::new(&actions), &BASE).unwrap();
        let before = fs::read(Path::new(&actions).join("members.v1")).unwrap();

        let result = api::ActionResult {
            stdout_digest: Some(api::Digest {
                hash: format!("{:x}", Sha256::digest([0; BLOCK])),
                size_bytes: BLOCK as i64,
            }),
            ..Default::default()
        };
        let action = result.encode_to_vec();
        open(&actions)
            .put_action(key(INPUT), INPUT.len() as u64, &action)
            .unwrap();
        Self {
            dir,
            actions,
            old,
            source,
            stage,
            before,
            action,
        }
    }

    fn initial_members(&self) -> Members {
        Members::load(Path::new(&self.actions), &BASE).unwrap()
    }

    fn seed(&self, objects: [&[u8]; 3]) {
        let stage = prefill::Stage::new(&self.initial_members(), &BASE, NEW, WEIGHT).unwrap();
        let mut stores = stage
            .open(self.stage.each_ref().map(String::as_str), true)
            .unwrap();
        for (store, entries) in stores.iter_mut().zip(objects) {
            put(store, entries);
        }
    }

    fn unchanged(&self) {
        assert_eq!(
            fs::read(Path::new(&self.actions).join("members.v1")).unwrap(),
            self.before
        );
        let members = self.initial_members();
        assert_eq!(members.generation, 1);
        assert_eq!(members.ports(&BASE).unwrap(), BASE);
        self.sources_and_action(&members.ids);
    }

    fn sources_and_action(&self, old_ids: &[[u8; 32]]) {
        for ((path, entries), id) in self.old.iter().zip(self.source).zip(old_ids) {
            let store = open(path);
            assert_eq!(store.member_id().unwrap().as_ref(), Some(id));
            verify(&store, entries);
        }
        let store = open(&self.actions);
        assert_eq!(
            store
                .get_action(key(INPUT), INPUT.len() as u64)
                .unwrap()
                .as_deref(),
            Some(self.action.as_slice())
        );
        let summary = store.inventory_summary().unwrap();
        assert_eq!((summary.objects, summary.actions), (0, 1));
    }

    fn finish(&self, new: &[String; 3], seeded: bool, caught_up: u64) {
        let (generation, stats) = stopped_growth(&self.dir.0, new, seeded).unwrap();
        let scanned = self.source.iter().map(|entries| entries.len() as u64).sum();
        assert_eq!(
            (
                generation,
                stats.scanned,
                stats.copied,
                stats.caught_up,
                stats.bytes
            ),
            (2, scanned, 2, caught_up, (2 * BLOCK) as u64)
        );
        self.verify_published(new);
    }

    fn verify_published(&self, new: &[String; 3]) {
        let members = self.initial_members();
        assert_eq!(members.generation, 2);
        assert_eq!(members.added, [(NEW, WEIGHT)]);
        assert_eq!(members.ids.len(), 6);
        self.sources_and_action(&members.ids[..3]);
        for (path, id) in new.iter().zip(&members.ids[3..]) {
            let store = open(path);
            assert_eq!(store.member_id().unwrap().as_ref(), Some(id));
            verify(&store, MOVING);
        }
    }

    fn fresh_retry(&self) {
        let new = triple(&self.dir.0, "retry");
        create_dirs(&new);
        self.finish(&new, false, 2);
    }

    fn finish_with_quota(&self, limit: usize, expect_full: bool) {
        // Child-only quota avoids changing the environment of parallel tests.
        let module = module_path!().split_once("::").unwrap().1;
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args(["--ignored", "--exact", &format!("{module}::quota_child")])
            .env_clear()
            .env("FORGE_TEST_GROWTH_ROOT", &self.dir.0)
            .env("FORGE_MAX_BYTES", limit.to_string())
            .env("FORGE_TEST_GROWTH_EXPECT_FULL", expect_full.to_string())
            .stdin(Stdio::null())
            .spawn()
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(15);
        loop {
            match child.try_wait() {
                Ok(Some(status)) => {
                    assert!(status.success(), "quota child exited {status}");
                    return;
                }
                Ok(None) if Instant::now() < deadline => thread::sleep(Duration::from_millis(5)),
                result => {
                    let _ = child.kill();
                    let _ = child.wait();
                    panic!("quota child did not exit within its deadline: {result:?}");
                }
            }
        }
    }
}

#[test]
fn corrupted_copy_blocks_publication_even_with_two_healthy_targets() {
    // Known routes for [1, 2] from an independent full placement sort:
    // 0 and 1 move, 17 stays, and 2 moves but is absent from the old union.
    let fixture = Fixture::new(FULL_SOURCE);
    fixture.seed([MOVING; 3]);
    let payload = Path::new(&fixture.stage[1]).join(PAYLOAD);
    let file = OpenOptions::new().write(true).open(payload).unwrap();
    file.write_all_at(&[0xff], 0).unwrap();
    file.sync_all().unwrap();
    for slot in [0, 2] {
        verify(&open(&fixture.stage[slot]), MOVING);
    }
    error_kind(
        stopped_growth(&fixture.dir.0, &fixture.stage, true),
        ErrorKind::InvalidData,
    );
    fixture.unchanged();
    fixture.fresh_retry();
}

#[test]
fn swapping_source_or_staged_identities_rejects_the_ordered_triple() {
    let fixture = Fixture::new(FULL_SOURCE);
    fixture.seed([MOVING; 3]);
    let mut paths = [fixture.old.as_slice(), fixture.stage.as_slice()].concat();
    paths.swap(0, 1);
    error_message(
        run_growth(&fixture.actions, WEIGHT, NEW_ARG, &paths, true),
        "source order or identity mismatch",
    );
    fixture.unchanged();

    let mut reordered = fixture.stage.clone();
    reordered.swap(0, 1);
    error_message(
        stopped_growth(&fixture.dir.0, &reordered, true),
        "stale or reordered stage",
    );
    fixture.unchanged();
    fixture.finish(&fixture.stage, true, 0);
}

#[test]
fn foreign_staged_blob_in_the_right_partition_blocks_publication() {
    let fixture = Fixture::new(FULL_SOURCE);
    fixture.seed([MOVING, &[0, 1, 2], MOVING]);
    error_message(
        stopped_growth(&fixture.dir.0, &fixture.stage, true),
        "unrecognized prefill object",
    );
    fixture.unchanged();
    verify(&open(&fixture.stage[1]), &[0, 1, 2]);
    fixture.fresh_retry();
}

#[test]
fn interrupted_payload_append_leaves_unpublished_bytes_and_retries_after_trim() {
    let fixture = Fixture::new(DISJOINT_SOURCE);
    fixture.seed([&[0]; 3]);
    let payload = Path::new(&fixture.stage[1]).join(PAYLOAD);
    // Model a short physical append before the corresponding index commit.
    let mut file = OpenOptions::new().append(true).open(&payload).unwrap();
    file.write_all(&[1; BLOCK / 2]).unwrap();
    file.sync_all().unwrap();

    fixture.finish_with_quota(2 * BLOCK, true);
    fixture.unchanged();
    verify(&open(&fixture.stage[0]), MOVING);
    let mut interrupted = open(&fixture.stage[1]);
    verify(&interrupted, &[0]);
    verify(&open(&fixture.stage[2]), &[0]);
    assert_eq!(
        interrupted.inventory_summary().unwrap().tail_bytes,
        (BLOCK / 2) as u64
    );
    assert!(fs::read(&payload).unwrap() == [[0; BLOCK].as_slice(), &[1; BLOCK / 2]].concat());

    interrupted.trim().unwrap();
    drop(interrupted);
    assert_eq!(
        File::open(payload).unwrap().metadata().unwrap().len(),
        BLOCK as u64
    );
    fixture.finish_with_quota(2 * BLOCK, false);
    fixture.verify_published(&fixture.stage);
}

#[test]
fn destination_quota_refusal_keeps_partially_written_targets_unpublished() {
    let fixture = Fixture::new(DISJOINT_SOURCE);
    fixture.seed([&[], &[1], &[]]);
    fixture.finish_with_quota(BLOCK, true);
    fixture.unchanged();
    verify(&open(&fixture.stage[0]), &[0]);
    verify(&open(&fixture.stage[1]), &[1]);
    verify(&open(&fixture.stage[2]), &[]);
    fixture.fresh_retry();
}

#[test]
#[ignore = "invoked with an isolated store quota by the stopped-growth tests"]
fn quota_child() {
    let root = std::env::var_os("FORGE_TEST_GROWTH_ROOT").expect("missing quota fixture root");
    let root = Path::new(&root);
    let result = stopped_growth(root, &triple(root, "stage"), true);
    match std::env::var("FORGE_TEST_GROWTH_EXPECT_FULL")
        .unwrap()
        .as_str()
    {
        "true" => error_kind(result, ErrorKind::StorageFull),
        "false" => {
            let (generation, stats) = result.unwrap();
            assert_eq!((generation, stats.copied, stats.caught_up), (2, 2, 1));
        }
        expectation => panic!("unexpected quota fixture expectation: {expectation}"),
    }
}
