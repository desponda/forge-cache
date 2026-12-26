//! Dedicated standard-owner gRPC acceptance at a physically full segment.
#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

#[allow(dead_code)]
mod support;
#[allow(dead_code)]
#[path = "cluster_contract/wire_client.rs"]
mod wire_client;

#[allow(dead_code, clippy::doc_lazy_continuation)]
mod wire {
    tonic::include_proto!("api");
}

mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

use forge_service::store::Store;
use sha2::{Digest as _, Sha256};
use std::{
    fs::{File, OpenOptions},
    io::{self, Read, Write},
    os::unix::{fs::FileExt, process::ExitStatusExt},
    path::{Path, PathBuf},
    process::Command,
    time::Duration,
};
use support::{Service, TestRoot};
use tokio::time::timeout;
use tonic::Code;
use wire_client::{Blob, Client, action_result, digest};

const START: Duration = Duration::from_secs(10);
const RPC: Duration = Duration::from_secs(5);
const STOP: Duration = Duration::from_secs(5);
const BLOCK: usize = 4096;
const HOLE_BLOCKS: usize = 3;
const HOLE_END: usize = (1 + HOLE_BLOCKS) * BLOCK;
const SHARED: usize = (16 << 10) + 2;
const CAP: u64 = (HOLE_END + SHARED) as u64;
const MAX_OBJECTS: u64 = 12;
const MAX_PARTS: u64 = 16;

// Another fixture spawning a process can keep a segment lock alive between
// fork and exec. Isolate those process lifetimes so we can require immediate
// strict reopen after each drop, including during fixture creation.
static TOPOLOGY: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

struct Fixture {
    root: TestRoot,
    dir: PathBuf,
    member: [u8; 32],
    guard: Blob,
    retired: Blob,
    shared: Blob,
    repeated: Blob,
    fresh: [Blob; HOLE_BLOCKS],
    too_big: Blob,
    extra: Blob,
}

impl Fixture {
    fn new() -> Self {
        let root = TestRoot::new().unwrap();
        let dir = root.store("owner").unwrap();
        let guard = Blob::new(&[0x23; BLOCK]);
        let retired = Blob::new(&[0x37; HOLE_BLOCKS * BLOCK]);
        // A fixed CDC v1 vector from the minimum-cut fixture. Storing the
        // repeated object adds two references to this same physical extent.
        let mut chunk = vec![81; SHARED - 2];
        chunk.extend_from_slice(b"hl");
        let shared = Blob::new(&chunk);
        let repeated = Blob::new(&[chunk.as_slice(), chunk.as_slice()].concat());
        let fresh = [0x45, 0x56, 0x67].map(|byte| Blob::new(&[byte; BLOCK]));
        let too_big = Blob::new(&[0x78; (HOLE_BLOCKS + 1) * BLOCK]);
        let extra = Blob::new(&[0x89; BLOCK]);

        let mut store = Store::open(&dir, CAP, MAX_OBJECTS, MAX_PARTS).unwrap();
        let member = store.ensure_member_id().unwrap();
        for item in [&guard, &retired, &shared, &repeated] {
            store.put(key(item), &item.data).unwrap();
        }
        assert_eq!(segment(&dir), seed_image(&guard, &retired, &shared));
        store
            .enable_ownership_with_actions(|_| Err(io::ErrorKind::InvalidData.into()))
            .unwrap();
        assert!(store.remove_dedicated_cas(key(&retired)).unwrap());
        drop(store);

        let fixture = Self {
            root,
            dir,
            member,
            guard,
            retired,
            shared,
            repeated,
            fresh,
            too_big,
            extra,
        };
        fixture.ledger(0);
        fixture
    }

    fn command(&self, reuse: bool) -> Command {
        let mut command = self.root.owner(&self.dir, 0);
        command
            .env("FORGE_REQUIRE_EXISTING_STORE", "1")
            .env("FORGE_PREFILL_SOURCE", "1")
            .env("FORGE_MAX_BYTES", CAP.to_string())
            .env("FORGE_MAX_OBJECTS", MAX_OBJECTS.to_string())
            .env("FORGE_MAX_PARTS", MAX_PARTS.to_string())
            .env("TOKIO_WORKER_THREADS", "2");
        if reuse {
            command.env("FORGE_REUSE_GAPS", "1");
        }
        command
    }

    fn start(&self, reuse: bool) -> Service {
        self.root
            .start(self.command(reuse), START)
            .expect("start dedicated strict owner")
    }

    fn initial_image(&self) -> Vec<u8> {
        seed_image(&self.guard, &self.retired, &self.shared)
    }

    fn filled_image(&self) {
        let bytes = segment(&self.dir);
        assert_eq!(&bytes[..BLOCK], &self.guard.data);
        assert_eq!(&bytes[HOLE_END..], &self.shared.data);
        let mut actual = bytes[BLOCK..HOLE_END]
            .as_chunks::<BLOCK>()
            .0
            .iter()
            .map(<[u8; BLOCK]>::as_slice)
            .collect::<Vec<_>>();
        let mut expected = self.fresh.each_ref().map(|blob| blob.data.as_slice());
        actual.sort_unstable();
        expected.sort_unstable();
        assert_eq!(actual, expected);
    }

    fn ledger(&self, filled_blocks: u64) {
        let mut store = Store::open_existing(&self.dir, CAP, MAX_OBJECTS, MAX_PARTS).unwrap();
        assert_eq!(store.member_id().unwrap(), Some(self.member));
        store.enable_occupancy().unwrap();
        let report = store.inventory_summary().unwrap();
        assert_eq!(report.bytes_quota.used, CAP);
        assert_eq!(report.bytes_quota.remaining, 0);
        assert_eq!(report.committed_end, CAP);
        assert_eq!(report.tail_bytes, 0);
        assert_eq!(report.objects, 3 + filled_blocks);
        assert_eq!(report.cas_parts, 4 + filled_blocks);
        assert_eq!(report.objects_quota.used, 3 + filled_blocks);
        assert_eq!(report.parts_quota.used, 4 + filled_blocks);
        assert_eq!(report.chunks, 2 + filled_blocks);
        assert_eq!(report.actions, 0);
        assert_eq!(report.action_bytes, 0);
        assert_eq!(
            report.indexed_bytes,
            Some((BLOCK + SHARED) as u64 + filled_blocks * BLOCK as u64)
        );
    }

    async fn verify(&self, client: &Client, filled: bool) {
        let fresh = if filled { Code::Ok } else { Code::NotFound };
        client
            .read(
                &[
                    &self.guard,
                    &self.retired,
                    &self.repeated,
                    &self.shared,
                    &self.fresh[0],
                    &self.fresh[1],
                    &self.fresh[2],
                    &self.too_big,
                    &self.extra,
                ],
                &[
                    Code::Ok,
                    Code::NotFound,
                    Code::Ok,
                    Code::Ok,
                    fresh,
                    fresh,
                    fresh,
                    Code::NotFound,
                    Code::NotFound,
                ],
            )
            .await;
        client.stream(&self.repeated, 0, 0, Code::Ok).await;
        client
            .stream(&self.repeated, SHARED - 23, 47, Code::Ok)
            .await;
        if filled {
            for item in &self.fresh {
                client.stream(item, 0, 0, Code::Ok).await;
                client.complete(item).await;
            }
        }
    }
}

fn key(item: &Blob) -> [u8; 32] {
    Sha256::digest(&item.data).into()
}

fn seed_image(guard: &Blob, retired: &Blob, shared: &Blob) -> Vec<u8> {
    [&guard.data[..], &retired.data[..], &shared.data[..]].concat()
}

fn segment(dir: &Path) -> Vec<u8> {
    let mut bytes = Vec::new();
    File::open(dir.join("payload.v1.seg"))
        .unwrap()
        .take(CAP + BLOCK as u64 + 1)
        .read_to_end(&mut bytes)
        .unwrap();
    bytes
}

async fn stop(mut owner: Service, client: Client) {
    drop(client);
    let exit = tokio::task::spawn_blocking(move || owner.terminate(STOP))
        .await
        .unwrap()
        .unwrap();
    assert!(exit.status.success(), "{exit:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn full_owner_reuses_only_audited_whole_blocks_and_recovers_acks() {
    let _topology = TOPOLOGY.lock().await;
    let fixture = Fixture::new();

    let owner = fixture.start(false);
    let control = Client::new(&owner);
    let refused = control.upload(&fixture.fresh[0]).await.unwrap_err();
    assert_eq!(refused.code(), Code::ResourceExhausted, "{refused}");
    control
        .write(
            &[&fixture.fresh[2], &fixture.shared],
            &[Code::ResourceExhausted, Code::Ok],
        )
        .await
        .unwrap();
    fixture.verify(&control, false).await;
    assert_eq!(segment(&fixture.dir), fixture.initial_image());
    stop(owner, control).await;
    fixture.ledger(0);

    let mut owner = fixture.start(true);
    let control = Client::new(&owner);
    assert_eq!(
        control.upload(&fixture.too_big).await.unwrap_err().code(),
        Code::ResourceExhausted
    );
    assert_eq!(segment(&fixture.dir), fixture.initial_image());

    // Small ByteStream uploads reach the owner update scheduler, alongside
    // a mixed BatchUpdateBlobs. No test depends on a particular queue order
    // or claims these requests must join one commit.
    let left = Client::new(&owner);
    let right = Client::new(&owner);
    let batch = Client::new(&owner);
    let bad = fixture.fresh[2].with_wrong_bytes();
    let mixed = [&bad, &fixture.too_big, &fixture.fresh[2], &fixture.shared];
    let (left, right, batch) = timeout(RPC + Duration::from_secs(1), async {
        tokio::join!(
            left.upload(&fixture.fresh[0]),
            right.upload(&fixture.fresh[1]),
            batch.write(
                &mixed,
                &[
                    Code::InvalidArgument,
                    Code::ResourceExhausted,
                    Code::Ok,
                    Code::Ok
                ],
            ),
        )
    })
    .await
    .expect("bounded concurrent admission");
    assert_eq!(left.unwrap(), BLOCK as i64);
    assert_eq!(right.unwrap(), BLOCK as i64);
    batch.unwrap();

    fixture.verify(&control, true).await;
    assert_eq!(
        control.upload(&fixture.extra).await.unwrap_err().code(),
        Code::ResourceExhausted
    );
    fixture.filled_image();
    drop(control);
    let exit = owner.crash(STOP).unwrap();
    assert_eq!(
        exit.status.signal(),
        Some(rustix::process::Signal::KILL.as_raw())
    );
    fixture.ledger(HOLE_BLOCKS as u64);

    let owner = fixture.start(true);
    let client = Client::new(&owner);
    fixture.verify(&client, true).await;
    assert_eq!(
        client.upload(&fixture.fresh[0]).await.unwrap(),
        BLOCK as i64
    );
    assert_eq!(
        client.upload(&fixture.extra).await.unwrap_err().code(),
        Code::ResourceExhausted
    );
    fixture.filled_image();
    stop(owner, client).await;
    fixture.ledger(HOLE_BLOCKS as u64);
}

fn rejected(root: &TestRoot, command: Command, case: &str) {
    match root.start(command, START) {
        Ok(_) => panic!("{case}: owner reported readiness"),
        Err(failure) => {
            assert!(failure.cleanup_error.is_none(), "{case}: {failure}");
            let exit = failure
                .exit
                .as_ref()
                .unwrap_or_else(|| panic!("{case}: {failure}"));
            assert_eq!(exit.status.code(), Some(1), "{case}: {failure}");
            assert!(exit.stdout.is_empty(), "{case}: {failure}");
            assert!(!exit.stderr.is_empty(), "{case}: {failure}");
        }
    }
}

#[test]
fn gap_reuse_refuses_incompatible_roles_before_readiness() {
    let _topology = TOPOLOGY.blocking_lock();
    let fixture = Fixture::new();
    for (name, flag, value) in [
        ("create-or-open", "FORGE_REQUIRE_EXISTING_STORE", "0"),
        ("ordinary owner", "FORGE_PREFILL_SOURCE", "0"),
        ("unsupported setting", "FORGE_REUSE_GAPS", "2"),
    ] {
        let mut command = fixture.command(true);
        command.env(flag, value);
        rejected(&fixture.root, command, name);
    }
    let mut tracking = fixture.command(true);
    tracking
        .env("FORGE_TRACK_OWNERS", "1")
        .env("FORGE_INVENTORY_PORT", "0");
    rejected(&fixture.root, tracking, "external ownership tracking");

    // The upstream is live so proxy startup cannot fail simply because
    // its source is missing. Both commands use fresh loopback listeners.
    let owner = fixture.start(false);
    let mut frontend = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    frontend
        .env_clear()
        .args(["frontend", &owner.ready.address.port().to_string(), "0"]);
    let mut ordinary = fixture.root.start(frontend, START).unwrap();
    assert!(ordinary.terminate(STOP).unwrap().status.success());
    let mut frontend = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    frontend.env_clear().env("FORGE_REUSE_GAPS", "1").args([
        "frontend",
        &owner.ready.address.port().to_string(),
        "0",
    ]);
    rejected(&fixture.root, frontend, "proxy");
    let mut owner = owner;
    assert!(owner.terminate(STOP).unwrap().status.success());
    assert_eq!(segment(&fixture.dir), fixture.initial_image());
    fixture.ledger(0);
}

#[test]
fn gap_reuse_fails_closed_on_damaged_live_data_or_unpublished_tail() {
    let _topology = TOPOLOGY.blocking_lock();
    let fixture = Fixture::new();
    let path = fixture.dir.join("payload.v1.seg");
    let file = OpenOptions::new().write(true).open(&path).unwrap();
    // Same-length damage beyond the hole, inside the extent that belongs
    // to both surviving manifests. The index and exact member remain valid.
    file.write_all_at(&[fixture.shared.data[0] ^ 1], HOLE_END as u64)
        .unwrap();
    file.sync_data().unwrap();
    let damaged = segment(&fixture.dir);
    rejected(
        &fixture.root,
        fixture.command(true),
        "live shared extent damage",
    );
    assert_eq!(segment(&fixture.dir), damaged);
    file.write_all_at(&fixture.shared.data[..1], HOLE_END as u64)
        .unwrap();
    file.sync_data().unwrap();
    drop(file);
    assert_eq!(segment(&fixture.dir), fixture.initial_image());

    let mut append = OpenOptions::new().append(true).open(&path).unwrap();
    append.write_all(&[0x91; BLOCK]).unwrap();
    append.sync_data().unwrap();
    drop(append);
    let tail = segment(&fixture.dir);
    assert_eq!(tail.len(), CAP as usize + BLOCK);
    let mut command = fixture.command(true);
    command.env("FORGE_MAX_BYTES", (CAP + BLOCK as u64).to_string());
    rejected(&fixture.root, command, "unpublished tail within quota");
    assert_eq!(segment(&fixture.dir), tail);
}

#[tokio::test]
async fn dedicated_reuse_owner_rejects_actions_even_with_valid_output() {
    let _topology = TOPOLOGY.lock().await;
    let fixture = Fixture::new();
    // Leave append headroom so an action can fit if the dedicated-mode
    // restriction is ignored. The same command works without the opt-in.
    let command = |reuse| {
        let mut command = fixture.command(reuse);
        command.env("FORGE_MAX_BYTES", (CAP + BLOCK as u64).to_string());
        command
    };
    let owner = fixture.root.start(command(true), START).unwrap();
    let client = Client::new(&owner);
    let action = digest(b"gap-reuse-local-action");
    let result = action_result(&[&fixture.shared], None);
    let error = client.update(&action, &result).await.unwrap_err();
    assert!(
        matches!(
            error.code(),
            Code::FailedPrecondition | Code::Unimplemented | Code::PermissionDenied
        ),
        "{error}"
    );
    assert_eq!(
        client.action(&action).await.unwrap_err().code(),
        Code::NotFound
    );
    assert_eq!(segment(&fixture.dir), fixture.initial_image());
    stop(owner, client).await;
    fixture.ledger(0);

    let owner = fixture.root.start(command(false), START).unwrap();
    let client = Client::new(&owner);
    assert_eq!(client.update(&action, &result).await.unwrap(), result);
    stop(owner, client).await;
    rejected(&fixture.root, command(true), "existing local ActionResult");
    assert_eq!(segment(&fixture.dir), fixture.initial_image());

    let owner = fixture.root.start(command(false), START).unwrap();
    let client = Client::new(&owner);
    assert_eq!(client.action(&action).await.unwrap(), result);
    stop(owner, client).await;
}
