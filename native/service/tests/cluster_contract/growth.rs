use super::*;
use crate::wire::build::bazel::remote::execution::v2::{ActionResult, Digest};
use rustix::fs::{OFlags, fcntl_getfl, fcntl_setfl};
use std::{
    io::{ErrorKind, PipeWriter, Read, Write, pipe},
    process::{Child, Stdio},
    thread,
    time::Instant,
};
use wire_client::{action_result, digest};

struct Growth<'a> {
    root: &'a TestRoot,
    actions: PathBuf,
    paths: [PathBuf; 6],
    targets: [PathBuf; 3],
    ports: [[u16; 3]; 3],
}

impl Growth<'_> {
    fn transfer(&self, operation: &str, weight: u16) -> Command {
        let mut cmd = command(self.root);
        cmd.arg(operation)
            .arg(&self.actions)
            .arg(weight.to_string())
            .arg(triple(self.ports[2]));
        cmd
    }

    fn grow(&self, operation: &str, weight: u16, sources: &[PathBuf], dst: &[PathBuf]) -> Command {
        let mut cmd = self.transfer(operation, weight);
        cmd.args(sources).args(dst);
        cmd
    }

    fn prefill(&self, budget: u32, dst: &[PathBuf; 3]) -> Command {
        let mut cmd = self.transfer("prefill", 2);
        cmd.arg(budget.to_string()).args(dst);
        cmd
    }

    fn plan(&self) -> Command {
        let mut cmd = command(self.root);
        cmd.arg("plan-growth").arg(&self.actions).arg("2");
        cmd
    }

    fn inspect(&self) -> Command {
        let mut cmd = command(self.root);
        cmd.arg("inspect-cluster").arg(&self.actions);
        cmd
    }

    fn assert_inspect(&self, generation: u64) {
        let mut expected = format!("generation={generation}\n");
        for (i, (ports, (weight, buckets))) in self
            .ports
            .into_iter()
            .zip([(1, 16384), (1, 16384), (2, 32768)])
            .enumerate()
        {
            expected.push_str(&format!(
                "group={i} ports={} weight={weight} buckets={buckets}\n",
                triple(ports)
            ));
        }
        assert_eq!(success(output(&mut self.inspect())), expected);
    }
}

fn report_fields(report: &str) -> (usize, usize) {
    let fields: Vec<_> = report.split_whitespace().collect();
    assert!(fields.len() >= 2, "{report}");
    (
        fields[0].strip_prefix("copied=").unwrap().parse().unwrap(),
        fields[1]
            .strip_prefix("logical_bytes=")
            .unwrap()
            .parse()
            .unwrap(),
    )
}

async fn prefill_with_reads(
    growth: &Growth<'_>,
    budget: u32,
    resumed: bool,
    client: &Client,
    stable: &[&Blob],
    key: &Digest,
    expected: &ActionResult,
) -> (usize, usize) {
    let mut cmd = growth.prefill(budget, &growth.targets);
    let mutation = tokio::task::spawn_blocking(move || {
        let report = output(&mut cmd);
        assert!(report.status.success(), "{report:?}");
        let diagnostic = if resumed {
            "prefill resumed from checkpoint\n"
        } else {
            ""
        };
        assert_eq!(report.stderr, diagnostic.as_bytes(), "{report:?}");
        String::from_utf8(report.stdout).unwrap()
    });
    client.read(stable, &[Code::Ok; 4]).await;
    assert_eq!(&client.action(key).await.unwrap(), expected);
    report_fields(&mutation.await.unwrap())
}

async fn exercise(prefilled: bool, closed_report: bool) {
    let root = TestRoot::new().unwrap();
    let paths = dirs(&root, "owner");
    let targets = dirs(&root, "target");
    let actions = root.store("actions").unwrap();
    let mut members = paths.each_ref().map(|path| {
        let mut cmd = root.owner(path, 0);
        if prefilled {
            cmd.env("FORGE_PREFILL_SOURCE", "1");
        }
        Some(start(&root, cmd))
    });
    let [a, b, c, d, e, f] = members
        .each_ref()
        .map(|owner| port(owner.as_ref().unwrap()));
    let reserved: [_; 3] = std::array::from_fn(|_| reserve());
    let ports = [[a, b, c], [d, e, f], reserved.each_ref().map(bind_port)];
    let growth = Growth {
        root: &root,
        actions,
        paths,
        targets,
        ports,
    };
    let route = router(&root, &growth.actions, 0, &ports[..2]);
    let client = Client::new(&route);

    // These independent vectors are the legacy runner's fixed 1:1 -> 1:1:2
    // workload. Placement assertions below use fixed physical owner indices.
    let [
        left,
        right,
        beta,
        south,
        partial,
        retry,
        late,
        alpha,
        delta,
        west,
        fresh,
    ] = [
        b"left".as_slice(),
        b"right",
        b"beta",
        b"south",
        b"partial",
        b"two",
        b"three",
        b"alpha",
        b"delta",
        b"west",
        b"new",
    ]
    .map(Blob::new);
    let all = [
        &left, &right, &beta, &south, &partial, &retry, &late, &alpha, &delta, &west, &fresh,
    ];
    let buckets = all.map(|blob| {
        let key = digest(&blob.data);
        u16::from_str_radix(&format!("{}{}", &key.hash[2..4], &key.hash[..2]), 16).unwrap()
    });
    assert_eq!(
        buckets,
        [
            3894, 1063, 20212, 43565, 13464, 50239, 23435, 54158, 19023, 42870, 20497
        ]
    );
    let stable = &all[..4];
    let key = digest(b"compile");
    let result = action_result(stable, None);
    client.put(stable).await;
    assert_eq!(client.update(&key, &result).await.unwrap(), result);
    Client::new(members[2].as_ref().unwrap())
        .put(&[&partial])
        .await;
    Client::new(members[4].as_ref().unwrap())
        .put(&[&retry])
        .await;
    let seeded = if prefilled { &all[..7] } else { &all[..6] };
    let absent = if prefilled { &all[4..7] } else { &all[4..6] };
    client.missing(seeded, absent).await;

    if prefilled {
        let (copied, bytes) =
            prefill_with_reads(&growth, 1, false, &client, stable, &key, &result).await;
        assert_eq!(copied, 1);
        assert!([3, 4, 5, 7].contains(&bytes));
        let (copied, remaining) =
            prefill_with_reads(&growth, 8, true, &client, stable, &key, &result).await;
        assert_eq!((copied, bytes + remaining), (3, 19));
        assert_eq!(
            prefill_with_reads(&growth, 8, false, &client, stable, &key, &result).await,
            (0, 0)
        );
        client.put(&[&late]).await;
        for node in members[3..].iter().flatten() {
            Client::new(node).read(&[&late], &[Code::Ok]).await;
        }
        client.missing(seeded, &[&partial, &retry]).await;
    } else {
        refused(
            output(&mut growth.prefill(8, &dirs(&root, "disabled"))),
            "disabled inventory",
        );
    }

    stop(route);
    for owner in members[1..].iter_mut().filter_map(Option::take) {
        stop(owner);
    }
    let operation = if prefilled { "finish-growth" } else { "grow" };
    let locked_targets = dirs::<3>(&root, "locked");
    let locked = if prefilled {
        &growth.targets
    } else {
        &locked_targets
    };
    refused(
        output(&mut growth.grow(operation, 2, &growth.paths, locked)),
        "live source lock",
    );
    stop(members[0].take().unwrap());
    if prefilled {
        refused(
            output(&mut growth.grow(operation, 1, &growth.paths, &growth.targets)),
            "changed stage weight",
        );
        let mut wrong = growth.targets.clone();
        wrong.reverse();
        refused(
            output(&mut growth.grow(operation, 2, &growth.paths, &wrong)),
            "reordered target stores",
        );
        let mut wrong = growth.paths.clone();
        wrong[0] = root.store("wrong-source").unwrap();
        stop(start(&root, root.owner(&wrong[0], 0)));
        refused(
            output(&mut growth.grow(operation, 2, &wrong, &growth.targets)),
            "changed source store",
        );
    } else {
        refused(
            output(&mut growth.grow(operation, 0, &growth.paths, &dirs::<3>(&root, "invalid"))),
            "zero growth weight",
        );
        let mut wrong = growth.paths.clone();
        wrong.swap(0, 1);
        refused(
            output(&mut growth.grow(operation, 2, &wrong, &dirs::<3>(&root, "reordered"))),
            "reordered source stores",
        );
        wrong = growth.paths.clone();
        wrong[5] = root.path().join("absent");
        refused(
            output(&mut growth.grow(operation, 2, &wrong, &dirs::<3>(&root, "missing"))),
            "missing source directory",
        );
        assert!(!wrong[5].exists());
    }
    assert_eq!(
        success(output(&mut growth.plan())),
        "generation=1 weights=[1, 1, 2] moved_buckets=32768 total_buckets=65536 from_groups=[16384, 16384]\n"
    );

    let mut transfer = growth.grow(operation, 2, &growth.paths, &growth.targets);
    let mut owner_paths: Vec<_> = growth
        .paths
        .iter()
        .chain(&growth.targets)
        .cloned()
        .collect();
    if closed_report {
        blocked_report(transfer, &growth, &owner_paths, ports[0][0], 2, operation).await;
        broken_report(growth.inspect());
        broken_report(growth.plan());
    } else {
        let expected = if prefilled {
            "generation=2 scanned_entries=17 moved_objects=5 logical_bytes=24 copies=3 caught_up=1\n"
        } else {
            "generation=2 scanned_entries=14 moved_objects=4 logical_bytes=19 copies=3 caught_up=4\n"
        };
        assert_eq!(success(output(&mut transfer)), expected);
    }
    assert!(success(output(&mut growth.plan())).starts_with("generation=2 weights=[1, 1, 2, 2] "));
    growth.assert_inspect(2);
    drop(reserved);

    let owner_ports: Vec<_> = ports.into_iter().flatten().collect();
    let launch = |paths: &[PathBuf]| {
        paths
            .iter()
            .zip(&owner_ports)
            .map(|(path, &port)| Some(start(&root, root.owner(path, port))))
            .collect::<Vec<_>>()
    };
    let mut owners = launch(&owner_paths);
    refused(
        output(&mut root.router(&growth.actions, 0, &ports[..2])),
        "old layout after cutover",
    );

    let replica_owners = [
        "012", "345", "012678", "345678", "2678", "4678", "345678", "012", "345", "678", "678",
    ];
    let next_key = digest(b"link-after-growth");
    let mut linked = action_result(&[&fresh], Some(&alpha));
    linked.output_files[0].path = "linked".into();
    let after = &all[7..];
    let check_owners = |owner: usize, old: bool| {
        replica_owners
            .iter()
            .enumerate()
            .map(|(i, ids)| {
                if (prefilled || i != 6)
                    && ids.contains(char::from(b'0' + owner as u8))
                    && (!old || i < 7)
                {
                    Code::Ok
                } else {
                    Code::NotFound
                }
            })
            .collect::<Vec<_>>()
    };
    for first in [true, false] {
        let route = router(&root, &growth.actions, 0, &ports);
        let client = Client::new(&route);
        client.missing(seeded, &[]).await;
        client.read(seeded, &vec![Code::Ok; seeded.len()]).await;
        assert_eq!(client.action(&key).await.unwrap(), result);
        if first {
            for (i, owner) in owners.iter().enumerate() {
                Client::new(owner.as_ref().unwrap())
                    .read(&all, &check_owners(i, true))
                    .await;
            }
            client.put(after).await;
            assert_eq!(client.update(&next_key, &linked).await.unwrap(), linked);
        }
        client.read(after, &[Code::Ok; 4]).await;
        assert_eq!(client.action(&next_key).await.unwrap(), linked);
        for (i, owner) in owners.iter().enumerate() {
            Client::new(owner.as_ref().unwrap())
                .read(&all, &check_owners(i, false))
                .await;
        }
        stop(route);
    }

    if !prefilled {
        for (index, generation) in [(0, 3), (6, 4)] {
            for (i, owner) in owners.iter_mut().enumerate() {
                if (closed_report || (index..index + 3).contains(&i))
                    && let Some(node) = owner.take()
                {
                    stop(node);
                }
            }
            let dest = root.store(&format!("replacement-{index}")).unwrap();
            let mut rebuild = command(&root);
            rebuild
                .arg("rebuild")
                .arg(&growth.actions)
                .arg(owner_ports[index].to_string())
                .args(&owner_paths[index + 1..index + 3])
                .arg(&dest);
            owner_paths[index] = dest;
            if closed_report {
                blocked_report(
                    rebuild,
                    &growth,
                    &owner_paths,
                    owner_ports[index],
                    generation,
                    "rebuild",
                )
                .await;
            } else {
                let count = if index == 0 { 2 } else { 6 };
                assert_eq!(
                    success(output(&mut rebuild)),
                    format!("generation={generation} rebuilt={count}\n")
                );
            }
            growth.assert_inspect(generation);
            for (i, owner) in owners.iter_mut().enumerate() {
                if owner.is_none() {
                    *owner = Some(start(&root, root.owner(&owner_paths[i], owner_ports[i])));
                }
            }
            let mut expected = check_owners(index, false);
            if index == 0 {
                expected[2] = Code::NotFound;
            }
            Client::new(owners[index].as_ref().unwrap())
                .read(&all, &expected)
                .await;
        }
        let route = router(&root, &growth.actions, 0, &ports);
        let client = Client::new(&route);
        let present: Vec<_> = all[..6].iter().chain(&all[7..]).copied().collect();
        client.read(&present, &[Code::Ok; 10]).await;
        client.missing(&present, &[]).await;
        assert_eq!(client.action(&key).await.unwrap(), result);
        assert_eq!(client.action(&next_key).await.unwrap(), linked);
        stop(route);
    }
    for owner in owners.into_iter().flatten() {
        stop(owner);
    }
}

struct ChildGuard(Child);

impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn spawn_report(mut cmd: Command, writer: PipeWriter) -> ChildGuard {
    cmd.stdin(Stdio::null())
        .stdout(Stdio::from(writer))
        .stderr(Stdio::piped());
    ChildGuard(cmd.spawn().expect("start isolated report producer"))
}

fn assert_report_failure(mut child: ChildGuard, expected: Option<(&str, u64)>) {
    let deadline = Instant::now() + CLI;
    let status = loop {
        if let Some(status) = child.0.try_wait().unwrap() {
            break status;
        }
        assert!(Instant::now() < deadline, "closed report did not terminate");
        thread::sleep(Duration::from_millis(10));
    };
    let mut bytes = Vec::new();
    child
        .0
        .stderr
        .take()
        .unwrap()
        .take(LOG as u64 + 1)
        .read_to_end(&mut bytes)
        .unwrap();
    assert!(bytes.len() <= LOG);
    let stderr = String::from_utf8(bytes).unwrap();
    assert_eq!(status.code(), Some(1), "{stderr}");
    assert!(
        stderr.contains("Broken pipe") || stderr.contains("BrokenPipe"),
        "{stderr}"
    );
    if let Some((operation, generation)) = expected {
        assert!(
            stderr.contains(&format!("{operation} committed generation {generation}")),
            "{stderr}"
        );
        assert!(stderr.contains("inspect-cluster"), "{stderr}");
    }
}

fn broken_report(cmd: Command) {
    let (reader, mut writer) = pipe().unwrap();
    drop(reader);
    // Verify that the inherited descriptor really is disconnected.
    assert_eq!(
        writer.write(b"probe").unwrap_err().kind(),
        ErrorKind::BrokenPipe
    );
    assert_report_failure(spawn_report(cmd, writer), None);
}

fn fill(writer: &mut PipeWriter) {
    let flags = fcntl_getfl(&*writer).unwrap();
    fcntl_setfl(&*writer, flags | OFlags::NONBLOCK).unwrap();
    let block = [0; 4096];
    for bytes in [block.as_slice(), &block[..1]] {
        let mut filled = 0;
        loop {
            match writer.write(bytes) {
                Err(error) if error.kind() == ErrorKind::WouldBlock => break,
                result => filled += result.unwrap(),
            }
            assert!(filled < 4 << 20, "report socket did not fill");
        }
    }
    fcntl_setfl(&*writer, flags).unwrap();
}

async fn blocked_report(
    cmd: Command,
    growth: &Growth<'_>,
    paths: &[PathBuf],
    port: u16,
    generation: u64,
    operation: &str,
) {
    let (reader, mut writer) = pipe().unwrap();
    fill(&mut writer);
    let receipt = growth.actions.join("members.v1");
    let previous = std::fs::read(&receipt).unwrap();
    let mut child = spawn_report(cmd, writer);
    let deadline = Instant::now() + Duration::from_secs(12);
    loop {
        if let Some(status) = child.0.try_wait().unwrap() {
            let mut errors = String::new();
            child
                .0
                .stderr
                .take()
                .unwrap()
                .take(LOG as u64)
                .read_to_string(&mut errors)
                .unwrap();
            panic!("{operation} exited before the lock probe: {status}, {errors}");
        }
        // Preview takes the same exclusive locks. Starting it before the
        // maintenance process has acquired them can abort the real command.
        // Observe the atomic rename first, then demand an exact generation
        // and every lock while the report pipe is still blocked.
        if std::fs::read(&receipt).unwrap() == previous {
            assert!(Instant::now() < deadline, "{operation} did not publish");
            tokio::time::sleep(Duration::from_millis(10)).await;
            continue;
        }
        let mut probe = command(growth.root);
        probe
            .args(["reclaim", "preview"])
            .arg(&growth.actions)
            .arg(generation.to_string())
            .arg(port.to_string())
            .args(["1", "start"])
            .args(paths);
        let probe = cli_process::output(&mut probe, Duration::from_secs(2), LOG).unwrap();
        if probe.status.success() {
            let report = success(probe);
            let summary = report.lines().last().expect("reclaim preview summary");
            assert!(
                summary.starts_with(&format!("mode=preview generation={generation} ")),
                "{report}"
            );
            break;
        }
        let stderr =
            refused(probe, "placement or store locks while reporting").to_ascii_lowercase();
        assert!(
            [
                "wouldblock",
                "would block",
                "resource temporarily unavailable",
                "membership generation changed"
            ]
            .iter()
            .any(|message| stderr.contains(message)),
            "{stderr}"
        );
        assert!(
            Instant::now() < deadline,
            "lock probe failed during report: {stderr}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(
        child.0.try_wait().unwrap().is_none(),
        "{operation} was not blocked on output"
    );
    drop(reader);
    assert_report_failure(child, Some((operation, generation)));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stopped_growth_and_prefill_keep_the_fixed_placement_contract() {
    run_case(async {
        exercise(false, false).await;
        exercise(true, false).await;
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn closed_reports_release_locks_and_keep_published_generations() {
    run_case(async {
        exercise(false, true).await;
        exercise(true, true).await;
    })
    .await;
}
