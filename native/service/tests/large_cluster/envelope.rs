//! Observe the serial 128 MiB cluster fixture on a disposable Linux volume.
//! VmHWM is process-lifetime and VmRSS is current at the sample. Scratch
//! peaks are sampled anonymous inode sizes and allocations, not reservations,
//! device I/O, or filesystem cache. A gated upload guarantees one observation.

use super::*;
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    fs::File,
    io::{self, Read as _},
    os::unix::fs::MetadataExt as _,
    path::PathBuf,
    process::Command,
};
use tokio::{sync::oneshot, time::MissedTickBehavior};

const SAMPLE_PERIOD: Duration = Duration::from_millis(25);
const MAX_STATUS: u64 = 16 << 10;
const MAX_FDS: usize = 256;

struct Observed {
    service: Service,
    pid: u32,
    role: String,
    scratch: PathBuf,
}

impl Observed {
    fn start(root: &TestRoot, service: Command, role: String, scratch: &Path) -> Self {
        let pid_path = root.path().join(format!("{role}.pid"));
        let executable = fs::metadata(service.get_program()).unwrap();
        // exec preserves the PID the supervisor owns. No extra process
        // remains alive and the PID file stays outside the observed scratch.
        let mut command = Command::new("/bin/sh");
        command
            .env_clear()
            .envs(
                service
                    .get_envs()
                    .filter_map(|(key, value)| value.map(|value| (key, value))),
            )
            .args([
                "-ec",
                r#"printf '%s\n' "$$" > "$1"; shift; exec "$@""#,
                "envelope-pid",
            ])
            .arg(&pid_path)
            .arg(service.get_program())
            .args(service.get_args());
        let service = root.start(command, START).unwrap();
        let mut pid = String::new();
        File::open(pid_path)
            .unwrap()
            .take(32)
            .read_to_string(&mut pid)
            .unwrap();
        let pid: u32 = pid.trim().parse().unwrap();
        assert!(pid > 1);
        let actual = fs::metadata(format!("/proc/{pid}/exe")).unwrap();
        assert_eq!(
            (actual.dev(), actual.ino()),
            (executable.dev(), executable.ino())
        );
        Self {
            service,
            pid,
            role,
            scratch: scratch.canonicalize().unwrap(),
        }
    }

    fn address(&self) -> SocketAddrV4 {
        self.service.ready.address
    }

    fn sample(&self) -> Sample {
        let mut status = String::new();
        File::open(format!("/proc/{}/status", self.pid))
            .unwrap()
            .take(MAX_STATUS + 1)
            .read_to_string(&mut status)
            .unwrap();
        assert!(status.len() as u64 <= MAX_STATUS);
        let kib = |key: &str| {
            let line = status
                .lines()
                .find_map(|line| line.strip_prefix(key))
                .unwrap();
            let mut fields = line.split_ascii_whitespace();
            let value = fields.next().unwrap().parse::<u64>().unwrap();
            assert_eq!(fields.next(), Some("kB"));
            assert!(fields.next().is_none());
            value
        };

        // A seal can briefly retain two descriptors for the same inode.
        // A descriptor can also disappear between readdir and either lookup.
        let mut inodes = BTreeMap::new();
        for (index, fd) in fs::read_dir(format!("/proc/{}/fd", self.pid))
            .unwrap()
            .enumerate()
        {
            assert!(
                index < MAX_FDS,
                "{} exceeded the descriptor scan limit",
                self.role
            );
            let fd = fd.unwrap().path();
            let mut identify = || {
                let link = fs::read_link(&fd)?;
                if link.parent() != Some(self.scratch.as_path()) {
                    return Ok(());
                }
                let stat = fs::metadata(&fd)?;
                if stat.is_file() && stat.nlink() == 0 && fs::read_link(&fd)? == link {
                    inodes.insert(
                        (stat.dev(), stat.ino()),
                        (stat.len(), stat.blocks().checked_mul(512).unwrap()),
                    );
                }
                Ok::<(), io::Error>(())
            };
            match identify() {
                Ok(()) => {}
                Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                Err(e) => panic!("{} scratch observation: {e}", self.role),
            }
        }
        Sample {
            rss_kib: kib("VmRSS:"),
            hwm_kib: kib("VmHWM:"),
            files: inodes.len(),
            logical: inodes.values().map(|(logical, _)| logical).sum(),
            allocated: inodes.values().map(|(_, allocated)| allocated).sum(),
        }
    }
}

#[derive(Clone, Copy)]
struct Sample {
    rss_kib: u64,
    hwm_kib: u64,
    files: usize,
    logical: u64,
    allocated: u64,
}

impl Sample {
    fn maxima(&mut self, sample: Self) {
        self.rss_kib = self.rss_kib.max(sample.rss_kib);
        self.hwm_kib = self.hwm_kib.max(sample.hwm_kib);
        self.files = self.files.max(sample.files);
        self.logical = self.logical.max(sample.logical);
        self.allocated = self.allocated.max(sample.allocated);
    }

    fn json(self) -> Value {
        json!({
            "rss_kib": self.rss_kib, "lifetime_hwm_kib": self.hwm_kib,
            "scratch_files": self.files, "scratch_logical_bytes": self.logical,
            "scratch_allocated_bytes": self.allocated,
        })
    }
}

async fn observe<const N: usize, T>(
    roles: [&Observed; N],
    phase: &str,
    mut finish_upload: Option<oneshot::Sender<()>>,
    work: impl Future<Output = T>,
) -> T {
    let before = roles.map(Observed::sample);
    let mut peak = before;
    let mut samples = 1;
    let held_prefix = (MAX_SIZE - WRITE_FRAME) as u64;
    let expected_prefix = finish_upload.is_some().then_some(held_prefix);
    let output = timeout(RPC, async {
        let mut tick = tokio::time::interval(SAMPLE_PERIOD);
        tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
        let mut work = std::pin::pin!(work);
        loop {
            tokio::select! {
                result = &mut work => break result,
                _ = tick.tick() => {
                    samples += 1;
                    assert!(samples < 1600, "process sample cap");
                    let current = roles.map(Observed::sample);
                    for (peak, sample) in peak.iter_mut().zip(current) {
                        peak.maxima(sample);
                    }
                    // The router is first in the upload phase. Verify an
                    // observed live prefix before permitting the final frame.
                    if current[0].files == 1
                        && current[0].logical == held_prefix
                        && let Some(finish) = finish_upload.take()
                    {
                        finish.send(()).expect("upload dropped before its final frame");
                    }
                }
            }
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{phase}: transfer or scratch witness deadline"));
    assert!(
        finish_upload.is_none(),
        "{phase}: missing held scratch witness"
    );
    let after = roles.map(Observed::sample);
    let observations: Vec<_> = (0..N)
        .map(|i| {
            peak[i].maxima(after[i]);
            json!({
                "role": roles[i].role, "pid": roles[i].pid,
                "before": before[i].json(), "after": after[i].json(),
                "sample_maxima": peak[i].json(),
            })
        })
        .collect();
    println!(
        "{}",
        json!({
            "schema": "forge-large-cluster-envelope-v1", "phase": phase,
            "object_bytes": MAX_SIZE, "samples_per_process": samples + 1,
            "verified_held_router_scratch_bytes": expected_prefix,
            "processes": observations,
        })
    );
    output
}

fn start_owner(root: &TestRoot, dir: &Path, slot: usize, port: u16, reopen: bool) -> Observed {
    let mut command = root.owner(dir, port);
    command
        .env("FORGE_LARGE_BLOBS", "1")
        .env("FORGE_MAX_BYTES", (256 << 20).to_string())
        .env("FORGE_MAX_PARTS", "8192")
        .env(
            "FORGE_REQUIRE_EXISTING_STORE",
            if reopen { "1" } else { "0" },
        );
    Observed::start(root, command, format!("owner-{slot}"), dir)
}

fn start_router(
    root: &TestRoot,
    dir: &Path,
    scratch: &Path,
    peers: [u16; 3],
    port: u16,
    reopen: bool,
) -> Observed {
    let mut command = root.router(dir, port, &[peers]);
    command
        .env("FORGE_CLUSTER_SPOOL_DIR", scratch)
        .env("FORGE_MIRROR_ACKS", "3")
        .env(
            "FORGE_REQUIRE_EXISTING_STORE",
            if reopen { "1" } else { "0" },
        );
    Observed::start(root, command, "router".into(), scratch)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires procfs and disposable Linux scratch for one 128 MiB object on three owners"]
async fn large_cluster_observes_128_mib_process_and_scratch_envelope() {
    let root = TestRoot::new().unwrap();
    let dir = root.store("authority").unwrap();
    let scratch = root.store("scratch").unwrap().canonicalize().unwrap();
    let dirs: [_; 3] = std::array::from_fn(|i| root.store(&format!("owner-{i}")).unwrap());
    let owners = std::array::from_fn::<_, 3, _>(|i| start_owner(&root, &dirs[i], i, 0, false));
    let peers = owners.each_ref().map(|owner| owner.address().port());
    let authority = start_router(&root, &dir, &scratch, peers, 0, false);
    let address = authority.address();
    let members = fs::read(dir.join("members.v1")).unwrap();
    let mut pins = Vec::new();
    for owner in &owners {
        let pin = owner_pin(connect(owner.address()).await, None).await;
        assert!(!pins.contains(&pin), "duplicate owner identity");
        pins.push(pin);
    }

    // The test regenerates bytes at explicit offsets, independently of the
    // service and its CDC layout. Only one small upload/read frame is held
    // by the oracle. The SHA-256 digest is derived from that same corpus.
    let digest = large_digest(MAX_SIZE);
    let blob = format!("blobs/{}/{}", digest.hash, digest.size_bytes);
    let upload = format!("uploads/envelope/{blob}");
    let channel = connect(address).await;
    check_router_limit(channel.clone()).await;
    check_presence(channel.clone(), None, &digest, false).await;
    let mut client = Streams::new(channel).max_decoding_message_size(READ_FRAME + 16);
    let (finish, ready) = oneshot::channel();
    let mut ready = Some(ready);
    let input =
        tokio_stream::StreamExt::then(upload_frames(upload.clone(), MAX_SIZE), move |frame| {
            let gate = if frame.finish_write {
                ready.take()
            } else {
                None
            };
            async move {
                if let Some(gate) = gate {
                    gate.await
                        .expect("scratch observer ended before the held upload");
                }
                frame
            }
        });
    let reply = observe(
        [&authority, &owners[0], &owners[1], &owners[2]],
        "routed_upload",
        Some(finish),
        client.write(request(input, None)),
    )
    .await
    .expect("strict upload acknowledgement")
    .into_inner();
    assert_eq!(reply.committed_size, digest.size_bytes);
    check_status(&mut client, None, &upload, Some(digest.size_bytes)).await;
    drop(client);
    stop(authority.service);
    owners.into_iter().for_each(|owner| stop(owner.service));
    assert_empty_spool(&scratch);

    let owners =
        std::array::from_fn::<_, 3, _>(|i| start_owner(&root, &dirs[i], i, peers[i], true));
    let authority = start_router(&root, &dir, &scratch, peers, address.port(), true);
    assert_eq!(authority.address(), address);
    assert_eq!(fs::read(dir.join("members.v1")).unwrap(), members);
    let channel = connect(address).await;
    let mut routed = Streams::new(channel).max_decoding_message_size(READ_FRAME + 16);
    observe(
        [&authority, &owners[0], &owners[1], &owners[2]],
        "reopened_routed_read",
        None,
        read_exact(&mut routed, None, &blob, 0, 0, MAX_SIZE),
    )
    .await;
    drop(routed);
    for (owner, pin) in owners.iter().zip(&pins) {
        let channel = connect(owner.address()).await;
        owner_pin(channel.clone(), Some(pin)).await;
        let mut direct = Streams::new(channel).max_decoding_message_size(READ_FRAME + 16);
        observe(
            [owner],
            "reopened_direct_read",
            None,
            read_exact(&mut direct, Some(pin), &blob, 0, 0, MAX_SIZE),
        )
        .await;
    }
    stop(authority.service);
    owners.into_iter().for_each(|owner| stop(owner.service));
    assert_empty_spool(&scratch);
    println!(
        "{}",
        json!({
            "schema": "forge-large-cluster-envelope-result-v1",
            "acknowledged_bytes": MAX_SIZE, "verified_routed_bytes": MAX_SIZE,
            "verified_direct_owners": 3, "verified_direct_bytes": MAX_SIZE * 3,
            "strict_reopen": true,
        })
    );
}
