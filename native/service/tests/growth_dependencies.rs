#![cfg(target_os = "linux")]
//! Stopped growth must verify moved action outputs before publishing membership.
//! Run with cargo test --locked --offline --test growth_dependencies in native/service.

#[path = "../../tests/support/cas_dir.rs"]
mod cas_dir;
#[allow(dead_code)] // This fixture only runs finite offline commands.
#[path = "support/growth_process.rs"]
mod growth_process;

#[allow(dead_code, clippy::doc_lazy_continuation)] // Generated upstream bindings.
mod wire {
    tonic::include_proto!("api");
}
mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

use forge_service::store::Store;
use growth_process::Process;
use prost::Message;
use sha2::{Digest, Sha256};
use std::{
    fs::{self, OpenOptions, Permissions},
    io::ErrorKind,
    os::unix::fs::{FileExt, PermissionsExt},
    path::{Path, PathBuf},
    process::{Command, Output, Stdio},
    sync::Arc,
    time::Duration,
};
use wire::build::bazel::remote::execution::v2::{ActionResult, Digest as WireDigest, OutputFile};

const BLOCK: usize = 4096;
const CAP: u64 = 64 << 10;
const ROWS: u64 = 16;
const DEADLINE: Duration = Duration::from_secs(15);
const NEW_PORTS: [u16; 3] = [9201, 9202, 9203];
const WEIGHT: u16 = 2;
const ACTION_KEY: &[u8] = b"offline growth action dependency fixture";
const MISSING_DEPENDENCY: &str = "missing action dependency on rebuilt shard";

// Independent route vectors for the 1 -> 1:2 expansion. Objects 0 and 1
// move to the added group and 17 stays on the original group.
const DEPENDENCY: u8 = 0;
const OTHER_MOVING: u8 = 1;
const STATIONARY: u8 = 17;
const SOURCE_ROWS: [u8; 3] = [DEPENDENCY, OTHER_MOVING, STATIONARY];
const TARGET_ROWS: [u8; 2] = [DEPENDENCY, OTHER_MOVING];

fn digest(data: &[u8]) -> [u8; 32] {
    Sha256::digest(data).into()
}

fn dependency(size: usize) -> WireDigest {
    WireDigest {
        hash: format!("{:x}", Sha256::digest([DEPENDENCY; BLOCK])),
        size_bytes: size as i64,
    }
}

fn open(path: &Path) -> Store {
    Store::open(path, CAP, ROWS, ROWS).unwrap()
}

fn put(store: &mut Store, id: u8) {
    let payload = [id; BLOCK];
    store.put(digest(&payload), &payload).unwrap();
}

fn verify(store: &Store, expected: &[u8]) {
    let summary = store.inventory_summary().unwrap();
    assert_eq!(
        (summary.objects, summary.actions),
        (expected.len() as u64, 0)
    );
    for &id in expected {
        let payload = [id; BLOCK];
        let bytes = store.get(digest(&payload), BLOCK as u64).unwrap();
        assert_eq!(bytes.as_deref(), Some(payload.as_slice()), "blob {id}");
    }
}

struct Fixture {
    root: Arc<cas_dir::Dir>,
    authority: PathBuf,
    sources: [PathBuf; 3],
    source_ids: [[u8; 32]; 3],
    base: String,
    membership: Vec<u8>,
    bytes: u64,
    rows: u64,
}

impl Fixture {
    fn new(rows: &[u8]) -> Self {
        Self::with_limits(rows, CAP, ROWS)
    }

    fn with_limits(rows: &[u8], bytes: u64, row_limit: u64) -> Self {
        let root = Arc::new(cas_dir::Dir::new());
        fs::set_permissions(&root.0, Permissions::from_mode(0o700)).unwrap();
        let authority = root.0.join("actions");
        fs::create_dir(&authority).unwrap();
        let sources = Self::directories(&root.0, "source");
        let source_ids = sources.each_ref().map(|path| {
            let mut store = Store::open(path, bytes, row_limit, row_limit).unwrap();
            for &id in rows {
                put(&mut store, id);
            }
            store.ensure_member_id().unwrap()
        });

        // Seed stopped generation one using the same portable file formats
        // as repeated_growth. No listener or owner discovery is required.
        let layout = "forge-static-v1\n[[9101,9102,9103]]\n";
        let base = format!("{layout}{:x}\n", Sha256::digest(layout.as_bytes()));
        fs::write(authority.join("placement.v1"), &base).unwrap();
        let mut membership = b"forge-members-v1\0".to_vec();
        membership.extend(1u64.to_le_bytes());
        for id in source_ids {
            membership.extend(id);
        }
        let checksum = Sha256::new()
            .chain_update(base.as_bytes())
            .chain_update(&membership)
            .finalize();
        membership.extend(checksum);
        fs::write(authority.join("members.v1"), &membership).unwrap();
        Store::open(&authority, bytes, row_limit, row_limit)
            .unwrap()
            .accept_placement(1, digest(&membership))
            .unwrap();

        Self {
            root,
            authority,
            sources,
            source_ids,
            base,
            membership,
            bytes,
            rows: row_limit,
        }
    }

    fn store(&self, path: &Path) -> Store {
        Store::open(path, self.bytes, self.rows, self.rows).unwrap()
    }

    fn directories(root: &Path, prefix: &str) -> [PathBuf; 3] {
        std::array::from_fn(|slot| {
            let path = root.join(format!("{prefix}-{slot}"));
            fs::create_dir(&path).unwrap();
            path
        })
    }

    fn set_action(&self, last_size: usize) -> Vec<u8> {
        // Repeat the valid digest across files and logs. A different length
        // on the same hash is a separate dependency and must still be checked.
        let valid = dependency(BLOCK);
        let action = ActionResult {
            output_files: ["output-a", "output-b"]
                .into_iter()
                .map(|path| OutputFile {
                    path: path.to_owned(),
                    digest: Some(valid.clone()),
                    ..Default::default()
                })
                .collect(),
            stdout_digest: Some(valid),
            stderr_digest: Some(dependency(last_size)),
            ..Default::default()
        }
        .encode_to_vec();
        open(&self.authority)
            .put_action(digest(ACTION_KEY), ACTION_KEY.len() as u64, &action)
            .unwrap();
        action
    }

    fn staged_targets(&self) -> ([PathBuf; 3], [[u8; 32]; 3]) {
        let dirs = Self::directories(&self.root.0, "prefill");
        let ids = dirs.each_ref().map(|path| {
            let mut store = self.store(path);
            for id in TARGET_ROWS {
                put(&mut store, id);
            }
            store.ensure_member_id().unwrap()
        });
        self.bind_stages(&dirs, ids);
        (dirs, ids)
    }

    fn bind_stages(&self, dirs: &[PathBuf; 3], ids: [[u8; 32]; 3]) {
        // Keep prefill's ordered stage binding, using the generation-one file
        // and the real Store-generated identities. This stages data offline.
        let mut binding = Sha256::new()
            .chain_update(b"forge-prefill-v1\0")
            .chain_update(digest(&self.membership))
            .chain_update(WEIGHT.to_le_bytes());
        for port in NEW_PORTS {
            binding.update(port.to_le_bytes());
        }
        for id in ids {
            binding.update(id);
        }
        let proof = binding.finalize();
        for dir in dirs {
            fs::write(dir.join("prefill.v1"), proof).unwrap();
        }
    }

    fn command(&self, operation: &str) -> Command {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_forge-service"));
        cmd.arg(operation)
            .arg(&self.authority)
            .env_clear()
            .env("TOKIO_WORKER_THREADS", "2")
            .env("FORGE_MAX_BYTES", self.bytes.to_string())
            .env("FORGE_MAX_OBJECTS", self.rows.to_string())
            .env("FORGE_MAX_PARTS", self.rows.to_string())
            .stdin(Stdio::null());
        cmd
    }

    fn run(&self, operation: &str, cmd: Command) -> Output {
        Process::start(&self.root, operation, cmd).wait(DEADLINE)
    }

    fn grow(&self, operation: &str, targets: &[PathBuf; 3]) -> Output {
        let mut cmd = self.command(operation);
        let [a, b, c] = NEW_PORTS;
        cmd.arg(WEIGHT.to_string())
            .arg(format!("{a},{b},{c}"))
            .args(&self.sources)
            .args(targets);
        self.run(operation, cmd)
    }

    fn reopen_authority(&self, generation: u64, membership: &[u8]) -> Store {
        assert_eq!(
            fs::read(self.authority.join("placement.v1")).unwrap(),
            self.base.as_bytes()
        );
        assert!(!self.authority.join("members.pending").try_exists().unwrap());
        assert_eq!(
            fs::read(self.authority.join("members.v1")).unwrap(),
            membership
        );
        let store = self.store(&self.authority);
        assert_eq!(
            store.placement_receipt().unwrap(),
            Some((generation, digest(membership)))
        );
        store
    }

    fn verify_authority(&self, generation: u64, membership: &[u8], action: &[u8]) {
        let store = self.reopen_authority(generation, membership);
        assert_eq!(
            store
                .get_action(digest(ACTION_KEY), ACTION_KEY.len() as u64)
                .unwrap()
                .as_deref(),
            Some(action)
        );
        let summary = store.inventory_summary().unwrap();
        assert_eq!((summary.objects, summary.actions), (0, 1));
    }

    fn verify_sources(&self, rows: &[u8]) {
        for (dir, id) in self.sources.iter().zip(self.source_ids) {
            let store = open(dir);
            assert_eq!(store.member_id().unwrap(), Some(id));
            verify(&store, rows);
        }
    }

    fn assert_refused(output: Output, reason: &str) {
        assert_eq!(output.status.code(), Some(1), "{output:?}");
        assert!(output.stdout.is_empty(), "{output:?}");
        assert!(
            String::from_utf8_lossy(&output.stderr).contains(reason),
            "{output:?}"
        );
    }

    fn rejected(&self, output: Output, reason: &str, rows: &[u8], action: &[u8]) {
        Self::assert_refused(output, reason);
        self.verify_authority(1, &self.membership, action);
        self.verify_sources(rows);
    }

    fn published(&self, output: Output, targets: &[PathBuf; 3], action: &[u8], caught_up: usize) {
        assert!(output.status.success(), "{output:?}");
        assert_eq!(
            String::from_utf8(output.stdout).unwrap(),
            format!(
                "generation=2 scanned_entries=9 moved_objects=2 logical_bytes=8192 copies=3 caught_up={caught_up}\n"
            )
        );
        let inspection = self.run("inspect-cluster", self.command("inspect-cluster"));
        assert!(inspection.status.success(), "{inspection:?}");
        assert_eq!(
            String::from_utf8(inspection.stdout).unwrap(),
            "generation=2\ngroup=0 ports=9101,9102,9103 weight=1 buckets=21845\ngroup=1 ports=9201,9202,9203 weight=2 buckets=43691\n"
        );
        let membership = fs::read(self.authority.join("members.v1")).unwrap();
        assert_ne!(membership, self.membership);
        self.verify_authority(2, &membership, action);
        self.verify_sources(&SOURCE_ROWS);
        for target in targets {
            verify(&open(target), &TARGET_ROWS);
        }
    }

    fn retry_fresh(&self, action: &[u8]) {
        let targets = Self::directories(&self.root.0, "retry");
        self.published(self.grow("grow", &targets), &targets, action, 2);
    }
}

#[test]
fn moved_dependency_missing_from_source_union_blocks_growth_until_restored() {
    let rows = [OTHER_MOVING, STATIONARY];
    let fixture = Fixture::new(&rows);
    let action = fixture.set_action(BLOCK);
    let targets = Fixture::directories(&fixture.root.0, "rejected");
    fixture.rejected(
        fixture.grow("grow", &targets),
        MISSING_DEPENDENCY,
        &rows,
        &action,
    );
    for target in targets {
        verify(&open(&target), &[OTHER_MOVING]);
    }
    for source in &fixture.sources {
        put(&mut open(source), DEPENDENCY);
    }
    fixture.retry_fresh(&action);
}

#[test]
fn repeated_digest_with_one_wrong_size_blocks_growth_until_reference_is_fixed() {
    let fixture = Fixture::new(&SOURCE_ROWS);
    let wrong_size = BLOCK + 1;
    let invalid = fixture.set_action(wrong_size);
    let targets = Fixture::directories(&fixture.root.0, "rejected");
    fixture.rejected(
        fixture.grow("grow", &targets),
        MISSING_DEPENDENCY,
        &SOURCE_ROWS,
        &invalid,
    );
    for target in targets {
        let store = open(&target);
        verify(&store, &TARGET_ROWS);
        assert_eq!(
            store
                .get(digest(&[DEPENDENCY; BLOCK]), wrong_size as u64)
                .unwrap(),
            None
        );
    }
    let valid = fixture.set_action(BLOCK);
    assert_ne!(valid, invalid);
    fixture.retry_fresh(&valid);
}

fn change_first_byte(target: &Path, old: u8, new: u8) {
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(target.join("payload.v1.seg"))
        .unwrap();
    let mut actual = [0];
    file.read_exact_at(&mut actual, 0).unwrap();
    assert_eq!(actual, [old]);
    file.write_all_at(&[new], 0).unwrap();
    file.sync_all().unwrap();
}

#[test]
fn corrupt_moved_dependency_only_on_third_stage_blocks_finish_and_retries_in_place() {
    let fixture = Fixture::new(&SOURCE_ROWS);
    let action = fixture.set_action(BLOCK);
    let (targets, ids) = fixture.staged_targets();
    for target in &targets {
        verify(&open(target), &TARGET_ROWS);
    }
    change_first_byte(&targets[2], DEPENDENCY, 0xff);
    let check_third = || {
        let store = open(&targets[2]);
        let key = digest(&[DEPENDENCY; BLOCK]);
        assert!(store.contains(key, BLOCK as u64).unwrap());
        assert_eq!(
            store.get(key, BLOCK as u64).unwrap_err().kind(),
            ErrorKind::InvalidData
        );
        assert_eq!(
            store
                .get(digest(&[OTHER_MOVING; BLOCK]), BLOCK as u64)
                .unwrap()
                .as_deref(),
            Some([OTHER_MOVING; BLOCK].as_slice())
        );
    };
    check_third();

    // Full staged payload verification runs before the action reference walk.
    fixture.rejected(
        fixture.grow("finish-growth", &targets),
        "chunk digest mismatch",
        &SOURCE_ROWS,
        &action,
    );
    for target in &targets[..2] {
        verify(&open(target), &TARGET_ROWS);
    }
    check_third();

    change_first_byte(&targets[2], 0xff, DEPENDENCY);
    fixture.published(
        fixture.grow("finish-growth", &targets),
        &targets,
        &action,
        0,
    );
    for (target, id) in targets.iter().zip(ids) {
        assert_eq!(open(target).member_id().unwrap(), Some(id));
    }
}

const MEMO_CAPACITY: usize = 4096;
const DEPENDENCIES_PER_ACTION: usize = 128;
const CATALOG_SIZE: usize = MEMO_CAPACITY + 17;
type Artifact = ([u8; 32], [u8; 4]);
type StoredAction = ([u8; 32], Vec<u8>);

fn moving_artifacts() -> Vec<Artifact> {
    // Independently full-sorting the 65,536 ranks for one append gives this
    // first moved rank, at index 21,845 for weights 1:2.
    const FIRST_MOVED_RANK: u64 = 0x5505_426a_f061_55b6;
    let artifacts: Vec<_> = (0..16_384u32)
        .map(u32::to_le_bytes)
        .map(|payload| (digest(&payload), payload))
        .filter(|(key, _)| {
            let bucket = u16::from_le_bytes([key[0], key[1]]);
            let mut rank = ((2u64 << 32) | u64::from(bucket)).wrapping_add(0x9e37_79b9_7f4a_7c15);
            rank = (rank ^ (rank >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            rank = (rank ^ (rank >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            (rank ^ (rank >> 31)) >= FIRST_MOVED_RANK
        })
        .take(CATALOG_SIZE)
        .collect();
    assert_eq!(artifacts.len(), CATALOG_SIZE);
    artifacts
}

fn catalog_action(position: usize, outputs: &[Artifact], log: Option<WireDigest>) -> StoredAction {
    let mut key = [0; 32];
    // The authority inventory visits these action keys in digest order.
    key[31] = u8::try_from(position + 1).unwrap();
    let bytes = ActionResult {
        output_files: outputs
            .iter()
            .enumerate()
            .map(|(i, artifact)| OutputFile {
                path: format!("output-{i}"),
                digest: Some(artifact_digest(artifact)),
                ..Default::default()
            })
            .collect(),
        stderr_digest: log,
        ..Default::default()
    }
    .encode_to_vec();
    (key, bytes)
}

fn artifact_digest((key, bytes): &Artifact) -> WireDigest {
    WireDigest {
        hash: format!("{:x}", sha2::digest::Output::<Sha256>::from(*key)),
        size_bytes: bytes.len() as i64,
    }
}

fn check_catalog_actions(store: &Store, actions: &[StoredAction]) {
    let summary = store.inventory_summary().unwrap();
    assert_eq!(
        (summary.objects, summary.actions),
        (0, actions.len() as u64)
    );
    for (key, bytes) in actions {
        assert_eq!(
            store.get_action(*key, 1).unwrap().as_deref(),
            Some(bytes.as_slice())
        );
    }
}

#[test]
fn late_wrong_size_after_full_memo_blocks_both_cutover_paths() {
    let fixture = Fixture::with_limits(&[], 1 << 20, 8192);
    let catalog = moving_artifacts();
    for source in &fixture.sources {
        let mut store = fixture.store(source);
        for batch in catalog.chunks(128) {
            let values: Vec<_> = batch
                .iter()
                .map(|(key, data)| (*key, data.as_slice()))
                .collect();
            for result in store.put_batch(&values).unwrap() {
                result.unwrap();
            }
        }
        assert_eq!(
            store.inventory_summary().unwrap().objects,
            CATALOG_SIZE as u64
        );
    }

    let (memoized, beyond) = catalog.split_at(MEMO_CAPACITY);
    let mut actions: Vec<_> = memoized
        .chunks(DEPENDENCIES_PER_ACTION)
        .enumerate()
        .map(|(index, outputs)| catalog_action(index, outputs, None))
        .collect();
    assert_eq!(actions.len(), 32); // One complete inventory page.
    actions.push(catalog_action(
        actions.len(),
        beyond,
        Some(artifact_digest(&memoized[0])),
    ));
    let repeats = [memoized[0], *beyond.last().unwrap()];
    let mut wrong = artifact_digest(&memoized[0]);
    wrong.size_bytes += 1;
    actions.push(catalog_action(actions.len(), &repeats, Some(wrong)));
    {
        let mut store = fixture.store(&fixture.authority);
        for (key, bytes) in &actions {
            store.put_action(*key, 1, bytes).unwrap();
        }
    }

    let targets = Fixture::directories(&fixture.root.0, "catalog");
    Fixture::assert_refused(fixture.grow("grow", &targets), MISSING_DEPENDENCY);
    check_catalog_actions(&fixture.reopen_authority(1, &fixture.membership), &actions);

    // A rejected grow leaves the copies in place. Bind their current
    // identities as an offline stage and exercise the same refusal on finish.
    let target_ids = targets.each_ref().map(|path| {
        let store = fixture.store(path);
        assert_eq!(
            store.inventory_summary().unwrap().objects,
            CATALOG_SIZE as u64
        );
        store.member_id().unwrap().unwrap()
    });
    fixture.bind_stages(&targets, target_ids);
    Fixture::assert_refused(fixture.grow("finish-growth", &targets), MISSING_DEPENDENCY);
    check_catalog_actions(&fixture.reopen_authority(1, &fixture.membership), &actions);

    let last = actions.len() - 1;
    actions[last] = catalog_action(last, &repeats, Some(artifact_digest(&memoized[0])));
    {
        let (key, bytes) = &actions[last];
        fixture
            .store(&fixture.authority)
            .put_action(*key, 1, bytes)
            .unwrap();
    }
    let retry = fixture.grow("finish-growth", &targets);
    assert!(retry.status.success(), "{retry:?}");
    let scanned = 3 * CATALOG_SIZE;
    let bytes = 4 * CATALOG_SIZE;
    assert_eq!(
        String::from_utf8(retry.stdout).unwrap(),
        format!(
            "generation=2 scanned_entries={scanned} moved_objects={CATALOG_SIZE} logical_bytes={bytes} copies=3 caught_up=0\n"
        )
    );
    let membership = fs::read(fixture.authority.join("members.v1")).unwrap();
    assert_ne!(membership, fixture.membership);
    check_catalog_actions(&fixture.reopen_authority(2, &membership), &actions);
    for (target, id) in targets.iter().zip(target_ids) {
        let store = fixture.store(target);
        assert_eq!(store.member_id().unwrap(), Some(id));
        assert_eq!(
            store.inventory_summary().unwrap().objects,
            CATALOG_SIZE as u64
        );
        for (key, expected) in &catalog {
            assert_eq!(
                store.get(*key, expected.len() as u64).unwrap().as_deref(),
                Some(expected.as_slice())
            );
        }
    }
}
