use super::{
    cas_dir::Dir,
    growth_process::Process,
    restart_ports::{release, reserve},
    rpc::{Blob, Client, digest},
    support::{Service, TestRoot},
    wire::build::bazel::remote::execution::v2 as api,
};
use std::{
    fs::{self, DirBuilder, File},
    io::Read,
    os::unix::fs::{DirBuilderExt, PermissionsExt},
    path::{Path, PathBuf},
    process::{Command, Output, Stdio},
    sync::Arc,
    time::Duration,
};

pub(super) const SEGMENT: &str = "payload.v1.seg";
pub(super) const CHUNK: usize = 4096;
pub(super) const SHARED: usize = 256 << 10;
pub(super) const START: Duration = Duration::from_secs(10);
const COMMAND: Duration = Duration::from_secs(30);

pub(super) fn bounded(path: &Path, max: usize) -> Vec<u8> {
    let mut bytes = Vec::new();
    File::open(path)
        .unwrap_or_else(|error| panic!("{}: {error}", path.display()))
        .take(max as u64 + 1)
        .read_to_end(&mut bytes)
        .unwrap();
    assert!(
        bytes.len() <= max,
        "{} exceeds fixture bound",
        path.display()
    );
    bytes
}

pub(super) fn payload(path: &Path) -> Vec<u8> {
    bounded(&path.join(SEGMENT), 2 << 20)
}

pub(super) fn stop(mut service: Service) {
    // The supervisor waits synchronously. A second runtime worker must
    // remain available to finish closing the test client’s HTTP/2 socket.
    let exit = service.terminate(START).unwrap();
    assert!(exit.status.success(), "{exit:?}");
}

pub(super) fn success(out: Output) -> String {
    assert!(out.status.success(), "{out:?}");
    String::from_utf8(out.stdout).unwrap()
}

pub(super) fn refuse(out: Output, reasons: &[&str]) {
    assert_eq!(out.status.code(), Some(1), "{out:?}");
    assert!(out.stdout.is_empty(), "refusal published a report: {out:?}");
    let diagnostic = String::from_utf8(out.stderr).unwrap();
    assert!(
        reasons
            .iter()
            .any(|reason| diagnostic.to_ascii_lowercase().contains(reason)),
        "expected one of {reasons:?}: {diagnostic}"
    );
}

pub(super) struct Topology {
    pub(super) root: Arc<Dir>,
    supervisor: TestRoot,
    pub(super) paths: Vec<PathBuf>,
    pub(super) actions: PathBuf,
    pub(super) ports: Vec<u16>,
    groups: Vec<[u16; 3]>,
}

impl Topology {
    pub(super) async fn grow(base: usize, items: &[&Blob], action: &Action, moved: usize) -> Self {
        let root = Arc::new(Dir::new());
        fs::set_permissions(&root.0, fs::Permissions::from_mode(0o700)).unwrap();
        let supervisor = TestRoot::new().unwrap();
        let paths: Vec<_> = (0..(base + 1) * 3)
            .map(|i| directory(&root.0, &format!("owner-{i}")))
            .collect();
        let actions = directory(&root.0, "actions");
        // Every owner port is recorded in membership and reused after a stop.
        // Reserve outside the ephemeral range before launching any child.
        let reservations = match base {
            1 => Vec::from(reserve::<6>().expect("reserve reclaim owner ports")),
            2 => Vec::from(reserve::<9>().expect("reserve reclaim owner ports")),
            _ => panic!("expected one or two source triples"),
        };
        let ports: Vec<_> = reservations
            .iter()
            .map(|socket| socket.local_addr().unwrap().port())
            .collect();
        let mut reservations = reservations.into_iter();
        let old: Vec<_> = paths[..base * 3]
            .iter()
            .zip(reservations.by_ref().take(base * 3))
            .zip(&ports)
            .map(|((path, socket), &expected)| {
                let port = release(socket);
                assert_eq!(port, expected);
                let owner = supervisor
                    .start(supervisor.owner(path, port), START)
                    .unwrap();
                assert_eq!(owner.ready.address.port(), port);
                owner
            })
            .collect();
        assert_eq!(
            ports
                .iter()
                .copied()
                .collect::<std::collections::BTreeSet<_>>()
                .len(),
            ports.len()
        );
        let groups = ports.as_chunks::<3>().0.to_vec();
        let fixture = Self {
            root,
            supervisor,
            paths,
            actions,
            ports,
            groups,
        };
        let router = fixture.router_for(base);
        let client = Client::connect(&router).await.unwrap();
        put(&client, items).await;
        action.publish(&client).await;
        drop(client);
        stop(router);
        for service in old {
            stop(service);
        }
        let mut grow = fixture.command("grow");
        let [a, b, c] = fixture.groups[base];
        grow.arg(&fixture.actions)
            .args(["2", &format!("{a},{b},{c}")])
            .args(&fixture.paths);
        let output = success(fixture.run(grow));
        assert!(output.contains("generation=2 "), "{output}");
        assert!(
            output.contains(&format!(" moved_objects={moved} ")),
            "{output}"
        );
        // Offline growth only writes the fresh destination stores. Keep
        // their reservations until that work completes, then stop listening
        // before the fixture can attempt its first real reopen.
        for socket in reservations {
            release(socket);
        }
        fixture
    }

    pub(super) fn command(&self, name: &str) -> Command {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_forge-service"));
        cmd.env_clear()
            .env("FORGE_MAX_BYTES", (16 << 20).to_string())
            .env("FORGE_MAX_OBJECTS", "1024")
            .env("FORGE_MAX_PARTS", "4096")
            .current_dir(&self.root.0)
            .stdin(Stdio::null())
            .arg(name);
        cmd
    }

    pub(super) fn run(&self, command: Command) -> Output {
        Process::start(&self.root, "reclaim-command", command).wait(COMMAND)
    }

    pub(super) fn router(&self) -> Service {
        self.router_for(self.groups.len())
    }

    fn router_for(&self, groups: usize) -> Service {
        self.supervisor
            .start(
                self.supervisor
                    .router(&self.actions, 0, &self.groups[..groups]),
                START,
            )
            .unwrap()
    }

    pub(super) fn owner(&self, index: usize, setting: Option<&str>) -> Service {
        let mut cmd = self.supervisor.owner(&self.paths[index], self.ports[index]);
        if let Some(setting) = setting {
            cmd.env(
                setting,
                if setting == "FORGE_INVENTORY_PORT" {
                    "0"
                } else {
                    "1"
                },
            );
        }
        let owner = self.supervisor.start(cmd, START).unwrap_or_else(|error| {
            panic!(
                "owner {index} failed readiness on port {} with {setting:?}: {error:?}",
                self.ports[index]
            )
        });
        assert_eq!(owner.ready.address.port(), self.ports[index]);
        owner
    }

    pub(super) fn owners(&self, setting: impl Fn(usize) -> Option<&'static str>) -> Vec<Service> {
        (0..self.ports.len())
            .map(|i| self.owner(i, setting(i)))
            .collect()
    }

    pub(super) fn configs(&self) -> [Vec<u8>; 2] {
        ["placement.v1", "members.v1"].map(|name| bounded(&self.actions.join(name), 4096))
    }

    pub(super) fn maintenance(&self, operation: &str, owner: usize) -> Command {
        let mut cmd = self.command("maintenance");
        cmd.arg(operation).arg(&self.paths[owner]);
        cmd
    }
}

fn directory(root: &Path, name: &str) -> PathBuf {
    let path = root.join(name);
    DirBuilder::new().mode(0o700).create(&path).unwrap();
    path
}

pub(super) struct Action {
    key: api::Digest,
    result: api::ActionResult,
}

impl Action {
    pub(super) fn new(
        label: &[u8],
        outputs: &[&Blob],
        stdout: Option<&Blob>,
        exit_code: i32,
    ) -> Self {
        Self {
            key: digest(label),
            result: api::ActionResult {
                output_files: outputs
                    .iter()
                    .enumerate()
                    .map(|(i, blob)| api::OutputFile {
                        path: format!("{i}.o"),
                        digest: Some(blob.digest.clone()),
                        ..Default::default()
                    })
                    .collect(),
                stdout_digest: stdout.map(|blob| blob.digest.clone()),
                exit_code,
                ..Default::default()
            },
        }
    }

    pub(super) async fn publish(&self, client: &Client) {
        assert_eq!(
            client.update(&self.key, &self.result).await.unwrap(),
            self.result
        );
    }

    pub(super) async fn verify(&self, client: &Client) {
        assert_eq!(client.action(&self.key).await.unwrap(), self.result);
    }
}

pub(super) async fn put(client: &Client, items: &[&Blob]) {
    for batch in items.chunks(8) {
        client.put(batch).await.unwrap();
    }
}

pub(super) async fn read(client: &Client, items: &[&Blob], hits: &[&Blob]) {
    for batch in items.chunks(8) {
        let (present, absent): (Vec<_>, Vec<_>) = batch
            .iter()
            .copied()
            .partition(|blob| hits.iter().any(|hit| hit.digest == blob.digest));
        client.read(&present, &absent).await.unwrap();
    }
}

pub(super) async fn audit_owner(f: &Topology, source: usize, items: &[&Blob], hits: &[&Blob]) {
    let owner = f.owner(source, None);
    let client = Client::connect(&owner).await.unwrap();
    read(&client, items, hits).await;
    drop(client);
    stop(owner);
}

#[derive(Clone, Copy)]
pub(super) struct Reclaim<'a> {
    pub(super) topology: &'a Topology,
    pub(super) generation: u64,
    pub(super) source: usize,
    pub(super) victims: usize,
    pub(super) pages: Option<usize>,
    pub(super) cursor: &'a str,
}

impl<'a> Reclaim<'a> {
    pub(super) fn new(topology: &'a Topology) -> Self {
        Self {
            topology,
            generation: 2,
            source: 0,
            victims: 8,
            pages: None,
            cursor: "start",
        }
    }

    pub(super) fn command(&self, mode: &str) -> Command {
        self.command_with_paths(mode, &self.topology.paths)
    }

    pub(super) fn command_with_paths(&self, mode: &str, paths: &[PathBuf]) -> Command {
        let f = self.topology;
        let mut cmd = f.command(if self.pages.is_some() {
            "reclaim-batch"
        } else {
            "reclaim"
        });
        cmd.arg(mode)
            .arg(&f.actions)
            .arg(self.generation.to_string())
            .arg(f.ports[self.source].to_string())
            .arg(self.victims.to_string());
        if let Some(pages) = self.pages {
            cmd.arg(pages.to_string());
        }
        cmd.arg(self.cursor).args(paths);
        cmd
    }

    pub(super) fn report(
        &self,
        mode: &str,
        scanned: usize,
        victims: &[&Blob],
        pages: Option<usize>,
        boundary: Option<&Blob>,
    ) -> String {
        let output = success(self.topology.run(self.command(mode)));
        let (victim_lines, summary) = output
            .strip_suffix('\n')
            .unwrap()
            .rsplit_once('\n')
            .map_or(("", output.trim_end()), |(rows, summary)| (rows, summary));
        let (fields, cursor) = summary.rsplit_once(" next_cursor=").expect(&output);
        assert!(
            victim_lines.lines().eq(victims
                .iter()
                .map(|b| { format!("digest={} size={}", b.digest.hash, b.digest.size_bytes) })),
            "{output}"
        );
        let bytes: usize = victims.iter().map(|item| item.bytes.len()).sum();
        let mut expected = format!(
            "mode={mode} generation={} source_port={} scanned={scanned} victims={} logical_bytes={bytes}",
            self.generation,
            self.topology.ports[self.source],
            victims.len()
        );
        if let Some(pages) = pages {
            expected.push_str(&format!(
                " pages={pages} source_audits={}",
                usize::from(!victims.is_empty())
            ));
        }
        assert_eq!(fields, expected);
        if let Some(boundary) = boundary {
            let (scope, digest) = cursor.split_once(':').unwrap();
            assert_eq!(scope.len(), 64);
            assert!(
                scope
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            );
            assert_eq!(digest, boundary.digest.hash);
        } else {
            assert_eq!(cursor, "done");
        }
        cursor.to_string()
    }
}

pub(super) fn cohort(counts: [usize; 3]) -> [Vec<Blob>; 3] {
    let mut groups = [vec![], vec![], vec![]];
    for nonce in 0..4096u32 {
        let mut bytes = vec![7; SHARED];
        bytes.resize(SHARED + CHUNK, 0);
        bytes[SHARED..SHARED + 4].copy_from_slice(&nonce.to_le_bytes());
        let blob = Blob::new(bytes);
        let bucket = u16::from_str_radix(&blob.digest.hash[..4], 16)
            .unwrap()
            .swap_bytes();
        // Fixed cutoff from independently sorting all 65,536 SplitMix64
        // ranks for the 1:2 placement. Exactly 21,845 buckets stay.
        let mut rank = ((2u64 << 32) + u64::from(bucket)).wrapping_add(0x9e3779b97f4a7c15);
        rank = (rank ^ (rank >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
        rank = (rank ^ (rank >> 27)).wrapping_mul(0x94d049bb133111eb);
        let stays = (rank ^ (rank >> 31)) <= 0x5504ab3b9c702b1a;
        let group = match (stays, bucket as u8) {
            (false, 0..=31) => 0,
            (true, 32..=223) => 1,
            (false, 224..=255) => 2,
            _ => continue,
        };
        if groups[group].len() < counts[group] {
            groups[group].push(blob);
        }
        if (0..3).all(|i| groups[i].len() == counts[i]) {
            break;
        }
    }
    assert_eq!(groups.each_ref().map(Vec::len), counts);
    for group in &mut groups {
        group.sort_unstable_by(|a, b| a.digest.hash.cmp(&b.digest.hash));
    }
    groups
}

#[cfg(debug_assertions)]
pub(super) fn pause(
    f: &Topology,
    source: usize,
    mut command: Command,
    hash: &str,
    during: impl FnOnce(),
) {
    use std::{thread, time::Instant};
    let marker = f.root.0.join(format!("checkpoint-{source}"));
    command
        .stdin(Stdio::piped())
        .env("FORGE_TEST_RECLAIM_PAUSE", &marker);
    let process = Process::start(&f.root, "reclaim-checkpoint", command);
    let deadline = Instant::now() + START;
    let expected = format!("reclaim_committed={hash}\n");
    loop {
        assert!(
            process.try_output().is_none(),
            "early reclaim exit: {}",
            process.stderr()
        );
        if marker.exists() && bounded(&marker, 128).ends_with(b"\n") {
            assert_eq!(bounded(&marker, 128), expected.as_bytes());
            break;
        }
        assert!(
            Instant::now() < deadline,
            "reclaim checkpoint timeout: {}",
            process.stderr()
        );
        thread::sleep(Duration::from_millis(5));
    }
    during();
    assert!(process.try_output().is_none(), "child exited at checkpoint");
    let output = process.crash(START);
    assert!(
        output.stdout.is_empty(),
        "interrupted reclaim published a report: {output:?}"
    );
}
