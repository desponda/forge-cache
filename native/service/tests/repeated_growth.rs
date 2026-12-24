#![cfg(target_os = "linux")]

use forge_service::store::{Store, inventory::Kind};
use prost::Message;
use sha2::{Digest as _, Sha256};
use std::{
    collections::BTreeSet,
    fs,
    os::unix::process::ExitStatusExt,
    path::{Path, PathBuf},
    process::{Child, Command, Output, Stdio},
    thread,
    time::{Duration, Instant},
};

#[path = "../../tests/support/cas_dir.rs"]
mod cas_dir;

const MAX_BYTES: u64 = 128 << 10;
const MAX_ROWS: u64 = 64;
const BLOCK: usize = 4096;
const PORTS: [&str; 3] = ["9101,9102,9103", "9201,9202,9203", "9301,9302,9303"];
const DEADLINE: Duration = Duration::from_secs(15);
const ACTION_INPUT: &[u8] = b"repeated-growth action";

// Fixed route vectors indexed by payload byte. Independently generated with
// a priority queue awarding all 65,536 seats and a full sort of each old group.
const ROUTES: [[usize; 3]; 24] = [
    [0, 1, 1],
    [0, 1, 1],
    [0, 1, 2],
    [0, 0, 2],
    [0, 1, 2],
    [0, 1, 2],
    [0, 1, 1],
    [0, 1, 2],
    [0, 0, 2],
    [0, 1, 2],
    [0, 1, 2],
    [0, 1, 1],
    [0, 1, 2],
    [0, 1, 1],
    [0, 1, 1],
    [0, 0, 0],
    [0, 1, 2],
    [0, 0, 0],
    [0, 1, 1],
    [0, 0, 2],
    [0, 1, 2],
    [0, 1, 1],
    [0, 1, 1],
    [0, 0, 2],
];
const WRITES: [[u8; 8]; 3] = [
    [0, 1, 2, 3, 4, 5, 6, 15],
    [7, 8, 9, 10, 11, 12, 13, 14],
    [16, 17, 18, 19, 20, 21, 22, 23],
];

fn key(data: &[u8]) -> [u8; 32] {
    Sha256::digest(data).into()
}

fn hex(data: &[u8]) -> String {
    format!("{:x}", Sha256::digest(data))
}

fn route(id: u8, era: usize) -> usize {
    ROUTES[usize::from(id)][era]
}

fn open(dir: &Path) -> Store {
    Store::open(dir, MAX_BYTES, MAX_ROWS, MAX_ROWS).unwrap()
}

// Only the two digest fields needed by the stored REAPI ActionResult fixture.
#[derive(Clone, Message)]
struct WireDigest {
    #[prost(string, tag = "1")]
    hash: String,
    #[prost(int64, tag = "2")]
    size_bytes: i64,
}

#[derive(Message)]
struct WireAction {
    #[prost(message, optional, tag = "6")]
    stdout_digest: Option<WireDigest>,
    #[prost(message, optional, tag = "8")]
    stderr_digest: Option<WireDigest>,
}

fn action(outputs: [u8; 2]) -> Vec<u8> {
    let [stdout_digest, stderr_digest] = outputs.map(|id| {
        Some(WireDigest {
            hash: hex(&[id; BLOCK]),
            size_bytes: BLOCK as i64,
        })
    });
    WireAction {
        stdout_digest,
        stderr_digest,
    }
    .encode_to_vec()
}

struct Process(Option<Child>);

impl Process {
    fn start(mut command: Command) -> Self {
        command.stdout(Stdio::piped()).stderr(Stdio::piped());
        Self(Some(command.spawn().unwrap()))
    }

    fn child(&mut self) -> &mut Child {
        self.0.as_mut().unwrap()
    }

    fn wait(mut self) -> Output {
        let deadline = Instant::now() + DEADLINE;
        while self.child().try_wait().unwrap().is_none() {
            assert!(
                Instant::now() < deadline,
                "maintenance subprocess timed out"
            );
            thread::sleep(Duration::from_millis(5));
        }
        self.0.take().unwrap().wait_with_output().unwrap()
    }
}

impl Drop for Process {
    fn drop(&mut self) {
        if let Some(child) = &mut self.0 {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

fn success(output: Output) -> String {
    assert!(output.status.success(), "{output:?}");
    String::from_utf8(output.stdout).unwrap()
}

fn refused(output: Output, why: &str) {
    assert!(!output.status.success(), "unexpected success: {output:?}");
    assert!(
        String::from_utf8_lossy(&output.stderr).contains(why),
        "{output:?}"
    );
}

struct Cluster {
    root: cas_dir::Dir,
    actions: PathBuf,
    owners: Vec<PathBuf>,
    // One exact physical-owner inventory per slot, including historical rows.
    inventory: Vec<BTreeSet<u8>>,
    acknowledged: BTreeSet<u8>,
    action_bytes: Vec<u8>,
}

impl Cluster {
    fn new() -> Self {
        let root = cas_dir::Dir::new();
        let actions = root.0.join("actions");
        fs::create_dir(&actions).unwrap();
        let owners = fresh_triple(&root.0, "base");
        let layout_body = format!("forge-static-v1\n[[{}]]\n", PORTS[0]);
        let placement = format!("{layout_body}{}\n", hex(layout_body.as_bytes()));
        // Bootstrap the documented initial formats without starting a listener.
        let mut members = b"forge-members-v1\0".to_vec();
        members.extend(1u64.to_le_bytes());
        for dir in &owners {
            members.extend(open(dir).ensure_member_id().unwrap());
        }
        let checksum = Sha256::new()
            .chain_update(placement.as_bytes())
            .chain_update(&members)
            .finalize();
        members.extend(checksum);
        fs::write(actions.join("placement.v1"), placement).unwrap();
        fs::write(actions.join("members.v1"), members).unwrap();
        drop(open(&actions));
        Self {
            root,
            actions,
            owners: owners.into(),
            inventory: vec![BTreeSet::new(); 3],
            acknowledged: BTreeSet::new(),
            action_bytes: Vec::new(),
        }
    }

    fn command(&self, prefix: &[&str]) -> Command {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_forge-service"));
        cmd.args(prefix)
            .arg(&self.actions)
            .env_clear()
            .env("FORGE_MAX_BYTES", MAX_BYTES.to_string())
            .env("FORGE_MAX_OBJECTS", MAX_ROWS.to_string())
            .env("FORGE_MAX_PARTS", MAX_ROWS.to_string())
            .stdin(Stdio::null());
        cmd
    }

    fn members(&self) -> Vec<u8> {
        fs::read(self.actions.join("members.v1")).unwrap()
    }

    fn inspect(&self, generation: u64, buckets: &[u32]) {
        let report = success(Process::start(self.command(&["inspect-cluster"])).wait());
        let mut lines = report.lines();
        assert_eq!(lines.next().unwrap(), format!("generation={generation}"));
        for (group, &count) in buckets.iter().enumerate() {
            let ports = PORTS[group];
            let weight = group + 1;
            assert_eq!(
                lines.next().unwrap(),
                format!("group={group} ports={ports} weight={weight} buckets={count}")
            );
        }
        assert_eq!(lines.next(), None, "{report}");
    }

    fn churn(&mut self, era: usize, outputs: [u8; 2]) {
        for id in WRITES[era] {
            let data = [id; BLOCK];
            let first = 3 * route(id, era);
            for slot in first..first + 3 {
                open(&self.owners[slot]).put(key(&data), &data).unwrap();
                assert!(self.inventory[slot].insert(id));
            }
            assert!(self.acknowledged.insert(id));
        }
        assert!(outputs.iter().all(|id| self.acknowledged.contains(id)));
        self.action_bytes = action(outputs);
        open(&self.actions)
            .put_action(
                key(ACTION_INPUT),
                ACTION_INPUT.len() as u64,
                &self.action_bytes,
            )
            .unwrap();
    }

    fn destinations(&self, era: usize) -> BTreeSet<u8> {
        self.acknowledged
            .iter()
            .copied()
            .filter(|&id| route(id, era) == era)
            .collect()
    }

    fn grow(&self, era: usize, new: &[PathBuf; 3]) -> Output {
        let mut cmd = self.command(&["grow"]);
        cmd.arg((era + 1).to_string())
            .arg(PORTS[era])
            .args(&self.owners)
            .args(new);
        Process::start(cmd).wait()
    }

    fn add(&mut self, era: usize, dirs: [PathBuf; 3]) {
        let expected = self.destinations(era);
        let report = success(self.grow(era, &dirs));
        let moved = expected.len();
        let bytes = moved * BLOCK;
        let scanned: usize = self.inventory.iter().map(BTreeSet::len).sum();
        assert_eq!(
            report.trim_end(),
            format!(
                "generation={} scanned_entries={scanned} moved_objects={moved} logical_bytes={bytes} copies=3 caught_up={moved}",
                era + 1
            )
        );
        self.owners.extend(dirs);
        self.inventory.extend([(); 3].map(|()| expected.clone()));
    }

    fn verify(&self, era: usize) {
        for (dir, expected) in self.owners.iter().zip(&self.inventory) {
            verify_owner(dir, expected);
        }
        for &id in &self.acknowledged {
            let first = route(id, era) * 3;
            assert!(
                self.inventory[first..first + 3]
                    .iter()
                    .all(|rows| rows.contains(&id))
            );
        }
        let store = open(&self.actions);
        assert_eq!(
            store
                .get_action(key(ACTION_INPUT), ACTION_INPUT.len() as u64)
                .unwrap()
                .as_deref(),
            Some(self.action_bytes.as_slice())
        );
        let summary = store.inventory_summary().unwrap();
        assert_eq!(
            (summary.objects, summary.actions, summary.action_bytes),
            (0, 1, self.action_bytes.len() as u64)
        );
        store.audit(None).unwrap();
    }

    fn reclaim(&self, generation: u64) -> Command {
        let mut cmd = self.command(&["reclaim", "apply"]);
        cmd.arg(generation.to_string())
            .args(["9101", "2", "start"])
            .args(&self.owners);
        cmd
    }
}

fn fresh_triple(parent: &Path, label: &str) -> [PathBuf; 3] {
    std::array::from_fn(|index| {
        let path = parent.join(format!("{label}-{index}"));
        fs::create_dir(&path).unwrap();
        path
    })
}

fn verify_owner(dir: &Path, expected: &BTreeSet<u8>) {
    let store = open(dir);
    let mut snapshot = store.inventory().unwrap();
    let mut rows = BTreeSet::new();
    loop {
        let page = snapshot.page(5).unwrap();
        for entry in page.entries {
            assert_eq!(
                (entry.kind, entry.size, entry.bytes, entry.parts),
                (Kind::Cas, BLOCK as u64, BLOCK as u64, 1)
            );
            let data = store.get(entry.digest, entry.size).unwrap().unwrap();
            let id = data[0];
            assert!(data == [id; BLOCK], "wrong bytes at {dir:?} for {id}");
            assert_eq!(entry.digest, key(&[id; BLOCK]));
            assert!(rows.insert(id));
        }
        if !page.more {
            break;
        }
    }
    assert_eq!(&rows, expected, "inventory at {dir:?}");
    assert_eq!(store.audit(None).unwrap().parts, expected.len() as u64);
}

#[test]
fn repeated_weighted_growth_reopens_and_replaces_a_historical_owner() {
    let mut cluster = Cluster::new();
    cluster.churn(0, [2, 15]);
    cluster.inspect(1, &[65_536]);
    cluster.verify(0);

    cluster.add(1, fresh_triple(&cluster.root.0, "first"));
    cluster.inspect(2, &[21_845, 43_691]);
    cluster.verify(1);
    cluster.churn(1, [7, 15]);
    cluster.verify(1);

    let generation_two = cluster.members();
    let interrupted = fresh_triple(&cluster.root.0, "interrupted");
    let staging = cluster.actions.join("members.pending");
    // The blocker is encountered after copy, verification and target sync.
    fs::create_dir(&staging).unwrap();
    refused(cluster.grow(2, &interrupted), "IsADirectory");
    assert_eq!(cluster.members(), generation_two);
    cluster.inspect(2, &[21_845, 43_691]);
    cluster.verify(1);
    for dir in interrupted {
        verify_owner(&dir, &cluster.destinations(2));
    }

    fs::remove_dir(&staging).unwrap();
    cluster.add(2, fresh_triple(&cluster.root.0, "second"));
    cluster.inspect(3, &[10_923, 21_845, 32_768]);
    cluster.churn(2, [16, 17]);
    refused(
        Process::start(cluster.reclaim(2)).wait(),
        "membership generation changed",
    );
    cluster.verify(2);
    reclaim_with_restart(&mut cluster);

    let retired = cluster.owners[0].clone();
    let old_inventory = cluster.inventory[0].clone();
    let replacement = cluster.root.0.join("replacement");
    fs::create_dir(&replacement).unwrap();
    let mut rebuild = cluster.command(&["rebuild"]);
    rebuild
        .arg("9101")
        .args(&cluster.owners[1..3])
        .arg(&replacement);
    let rebuilt: BTreeSet<_> = cluster
        .acknowledged
        .iter()
        .copied()
        .filter(|&id| route(id, 2) == 0)
        .collect();
    assert!(old_inventory.len() > rebuilt.len());
    assert_eq!(
        success(Process::start(rebuild).wait()).trim_end(),
        format!("generation=4 rebuilt={}", rebuilt.len())
    );
    cluster.owners[0] = replacement;
    cluster.inventory[0] = rebuilt;
    cluster.inspect(4, &[10_923, 21_845, 32_768]);
    refused(
        Process::start(cluster.reclaim(3)).wait(),
        "membership generation changed",
    );
    let bad_replacement = cluster.root.0.join("stale-donor-target");
    fs::create_dir(&bad_replacement).unwrap();
    let mut stale_donor = cluster.command(&["rebuild"]);
    stale_donor
        .arg("9102")
        .arg(&retired)
        .arg(&cluster.owners[2])
        .arg(&bad_replacement);
    refused(
        Process::start(stale_donor).wait(),
        "unexpected source member",
    );
    assert!(fs::read_dir(bad_replacement).unwrap().next().is_none());
    cluster.verify(2);
    verify_owner(&retired, &old_inventory);
}

fn reclaim_with_restart(cluster: &mut Cluster) {
    let mut victims: Vec<_> = cluster.inventory[0]
        .iter()
        .copied()
        .filter(|&id| route(id, 2) != 0)
        .collect();
    victims.sort_unstable_by_key(|&id| key(&[id; BLOCK]));
    assert!(victims.len() >= 3);
    let segment = cluster.owners[0].join("payload.v1.seg");
    let before = fs::read(&segment).unwrap();
    let start = if cfg!(debug_assertions) {
        let checkpoint = cluster.root.0.join("reclaim-checkpoint");
        let mut cmd = cluster.reclaim(3);
        cmd.stdin(Stdio::piped())
            .env("FORGE_TEST_RECLAIM_PAUSE", &checkpoint);
        let mut proc = Process::start(cmd);
        let marker = format!("reclaim_committed={}\n", hex(&[victims[0]; BLOCK]));
        let deadline = Instant::now() + DEADLINE;
        loop {
            assert!(
                proc.child().try_wait().unwrap().is_none(),
                "reclaim exited before checkpoint"
            );
            if let Ok(actual) = fs::read_to_string(&checkpoint)
                && actual.ends_with('\n')
            {
                assert_eq!(actual, marker);
                break;
            }
            assert!(
                Instant::now() < deadline,
                "reclaim did not reach checkpoint"
            );
            thread::sleep(Duration::from_millis(5));
        }
        proc.child().kill().unwrap();
        assert_eq!(proc.wait().status.signal(), Some(9));
        assert!(cluster.inventory[0].remove(&victims[0]));
        cluster.verify(2);
        1
    } else {
        0
    };

    let report = success(Process::start(cluster.reclaim(3)).wait());
    let mut lines = report.lines();
    for &id in &victims[start..start + 2] {
        assert_eq!(
            lines.next().unwrap(),
            format!("digest={} size={BLOCK}", hex(&[id; BLOCK]))
        );
        assert!(cluster.inventory[0].remove(&id));
    }
    assert!(lines.next().unwrap().contains("victims=2"));
    assert_eq!(lines.next(), None);
    assert!(
        fs::read(segment).unwrap() == before,
        "reclaim changed the physical segment"
    );
    cluster.verify(2);
}
