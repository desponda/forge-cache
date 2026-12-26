//! Real-voter evidence for large-owner observations and startup fencing.
use super::{
    CAPTURE, Result, SPOOL, START, TestRoot, Value, api, connect, fs, json, listen_address,
    local_binary, operator, owner_command, path_identity, pin, process, reserve, service, timeout,
    triple, voters,
};
use crate::{
    CALL, until,
    wire::forge::migration::v1::{CapacityRequest, migration_client::MigrationClient},
};
use serde_json::json;
use sha2::{Digest as _, Sha256};
use std::{
    fs::File,
    io::{self, Read as _},
    net::{SocketAddr, TcpListener, TcpStream},
    os::fd::OwnedFd,
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    time::Duration,
};

const LOST: usize = 1;
const LIMITS: [[u64; 3]; 3] = [
    [64 << 20, 31, 210],
    [48 << 20, 29, 212],
    [32 << 20, 30, 211],
];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum OwnerState {
    Healthy,
    Absent,
    WrongProfile,
}

fn observe(
    file: &Path,
    revision: &Value,
    ports: [u16; 3],
    pins: &[String; 3],
    state: OwnerState,
) -> Result<()> {
    let complete = state == OwnerState::Healthy;
    let code = Some(i32::from(!complete));
    let command = |verb| process::output(&mut operator(verb, file), START, CAPTURE);
    let health = command("quorum-health")?;
    assert_eq!(health.status.code(), code, "{state:?} health: {health:?}");
    let health: Value = serde_json::from_slice(&health.stdout)?;
    let capacity = command("quorum-capacity")?;
    assert_eq!(
        capacity.status.code(),
        code,
        "{state:?} capacity: {capacity:?}"
    );
    let capacity: Value = serde_json::from_slice(&capacity.stdout)?;
    assert_eq!(health["schema"], "forge-quorum-health-v1");
    assert_eq!(capacity["schema"], "forge-quorum-capacity-v1");
    for report in [&health, &capacity] {
        assert_eq!(report["state"], "active");
        assert_eq!(report["generation"], 1);
        assert_eq!(report["revision"], *revision);
        assert_eq!(report["acks"], 2);
        assert!(report["destination"].is_null());
        assert_eq!(report["groups"].as_array().unwrap().len(), 1);
        let group = &report["groups"][0];
        assert_eq!(group["group"], 0);
        assert_eq!(group["ports"], json!(ports));
        assert_eq!(group["weight"], 1);
        assert_eq!(group["buckets"], 65_536);
        assert_eq!(group["owners"].as_array().unwrap().len(), 3);
    }
    assert_eq!(health["repairs"], 0);
    assert_eq!(
        health["groups"][0]["responding_members"],
        if complete { 3 } else { 2 }
    );
    assert_eq!(
        health["groups"][0]["status"],
        if complete { "full" } else { "one_unavailable" }
    );
    assert_eq!(capacity["complete"], complete);
    for quota in ["receipts", "actions", "action_bytes", "repairs"] {
        assert_eq!(capacity["catalog"][quota]["used"], "0");
    }

    let summary = command("quorum-summary")?;
    assert_eq!(
        summary.status.code(),
        code,
        "{state:?} summary: {summary:?}"
    );
    let summary = std::str::from_utf8(&summary.stdout)?;
    assert!(summary.contains(&format!(
        "Quorum: active | generation 1 | CONFIG revision {revision} | required ACKs: 2"
    )));
    assert!(summary.contains(if complete {
        "Capacity observation: complete (owner probes, no router request)"
    } else {
        "Capacity observation: incomplete (owner probes, no router request)"
    }));
    let capacity_group = &capacity["groups"][0];
    for (slot, (port, expected_pin)) in ports.into_iter().zip(pins).enumerate() {
        let h = &health["groups"][0]["owners"][slot];
        let c = &capacity_group["owners"][slot];
        assert_eq!(h["port"], port);
        assert_eq!(c["port"], port);
        assert_eq!(c["expected_member"], expected_pin.as_str());

        if slot == LOST && !complete {
            let (health_status, capacity_status, summary_status) = match state {
                OwnerState::Absent => ("transport_error", "transport_error", "transport error"),
                OwnerState::WrongProfile => {
                    ("wrong_role", "identity_mismatch", "identity mismatch")
                }
                OwnerState::Healthy => unreachable!(),
            };
            assert_eq!(h["status"], health_status, "{state:?}: {h}");
            assert_eq!(c["status"], capacity_status, "{state:?}: {c}");
            assert!(c["capacity"].is_null());
            assert!(summary.contains(&format!("Port {port}: {summary_status}; capacity unknown")));
        } else {
            assert_eq!(h["status"], "ok");
            assert_eq!(c["status"], "ok");
            assert_eq!(c["capacity"]["segment_writable"], true);
            for (quota, limit) in ["bytes", "objects", "parts"].into_iter().zip(LIMITS[slot]) {
                assert_eq!(c["capacity"][quota]["limit"], limit.to_string());
            }
            assert_eq!(c["capacity"]["objects"]["used"], "0");
            assert!(summary.contains(&format!("Port {port}: pinned sample; quota ")));
        }
    }
    if complete {
        assert_eq!(capacity_group["quota_headroom"]["objects"], "29");
        assert!(capacity_group["filesystem_available_bytes"].is_object());
        assert!(summary.contains("Group filesystem minima: payload "));
    } else {
        assert!(capacity_group["quota_headroom"].is_null());
        assert!(capacity_group["filesystem_available_bytes"].is_null());
        assert!(summary.contains("Group quota minima: unknown"));
        assert!(summary.contains("Group filesystem samples: incomplete"));
    }
    if state == OwnerState::WrongProfile {
        assert!(
            summary.contains("Verify the enrolled owner and its original volume before retrying.")
        );
    }
    Ok(())
}

// This fixture begins and ends empty. Check all raw catalog keys, values and
// MVCC revisions directly on a voter, including rows absent from CLI reports.
fn empty_cut(voter: u16) -> Result<Value> {
    let report = json(
        Command::new(local_binary("FORGE_TEST_ETCDCTL"))
            .env_clear()
            .args([
                &format!("--endpoints=http://127.0.0.1:{voter}"),
                "--dial-timeout=1s",
                "--command-timeout=3s",
                "--write-out=json",
                "get",
                "/forge/v1/",
                "--prefix",
                "--consistency=l",
                "--limit=8",
            ]),
    )?;
    assert_eq!(
        report["count"], 3,
        "empty CONFIG, USAGE and debt counter: {report}"
    );
    assert_eq!(report["kvs"].as_array().unwrap().len(), 3);
    assert_ne!(report["more"], true);
    assert!(report["header"]["revision"].as_i64().is_some_and(|n| n > 0));
    Ok(json!({
        "revision": report["header"]["revision"],
        "cluster": report["header"]["cluster_id"],
        "rows": report["kvs"],
    }))
}

struct OwnedWorker(Child);

impl Drop for OwnedWorker {
    fn drop(&mut self) {
        if matches!(self.0.try_wait(), Ok(None)) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
}

async fn direct_worker_refuses(
    config: &Path,
    parent: &Path,
    valid_ticket: bool,
    expected: &[&str],
) -> Result<()> {
    let listener = reserve();
    let SocketAddr::V4(addr) = listener.local_addr()? else {
        unreachable!()
    };
    listener.set_nonblocking(true)?;
    let inode = rustix::fs::fstat(&listener)?.st_ino.to_string();
    let slot = parent.join("worker-0");
    let mut bootstrap = format!("{:x}", Sha256::digest(fs::read(config)?));
    if valid_ticket {
        let (pdev, pino) = path_identity(parent);
        let (dev, ino) = path_identity(&slot);
        bootstrap.push_str(&format!(":0:{pdev}:{pino}:{dev}:{ino}"));
    }
    // The usual command helper deliberately replaces stdin with /dev/null.
    // Pass a real inherited listener here so the refusal reaches the
    // worker's scratch and owner validation gates.
    let mut worker = OwnedWorker(
        service("quorum-pool-worker")
            .env("FORGE_MIRROR_ACKS", "2")
            .env(SPOOL, &slot)
            .arg(std::process::id().to_string())
            .arg(config)
            .arg(addr.port().to_string())
            .arg(inode)
            .arg(bootstrap)
            .stdin(Stdio::from(OwnedFd::from(listener)))
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()?,
    );
    let exit = until(START, "direct quorum-pool-worker refusal", || {
        worker.0.try_wait().expect("poll direct worker")
    })
    .await;
    let mut stdout = Vec::new();
    let mut stderr = String::new();
    worker
        .0
        .stdout
        .take()
        .unwrap()
        .take(CAPTURE as u64 + 1)
        .read_to_end(&mut stdout)?;
    worker
        .0
        .stderr
        .take()
        .unwrap()
        .take(CAPTURE as u64 + 1)
        .read_to_string(&mut stderr)?;
    assert!(stderr.len() <= CAPTURE, "worker exceeded diagnostic bound");
    assert_eq!(exit.code(), Some(1), "direct worker: {exit}; {stderr}");
    assert!(
        stdout.is_empty(),
        "refused worker emitted readiness: {stdout:?}"
    );
    assert!(
        expected.iter().all(|reason| stderr.contains(reason)),
        "expected {expected:?}, got {stderr:?}"
    );
    let _unused = TcpListener::bind(addr)?;
    assert!(slot.read_dir()?.next().is_none());
    File::open(slot)?
        .try_lock()
        .expect("refused worker left a scratch lease");
    Ok(())
}

fn volume_fingerprint(path: &Path, index: &str) -> Result<[[u8; 32]; 2]> {
    let mut fingerprints = [[0; 32]; 2];
    for (name, fingerprint) in [index, "payload.v1.seg"].into_iter().zip(&mut fingerprints) {
        let mut data = Vec::new();
        File::open(path.join(name))?
            .take((16 << 20) + 1)
            .read_to_end(&mut data)?;
        assert!(data.len() <= 16 << 20);
        if name == "payload.v1.seg" {
            assert!(data.is_empty(), "an observation wrote payload bytes");
        } else {
            assert!(!data.is_empty(), "expected an initialized owner index");
        }
        *fingerprint = Sha256::digest(&data).into();
    }
    Ok(fingerprints)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires trusted local etcd and etcdctl on Linux"]
async fn large_observations_keep_absent_and_wrong_profile_owners_unknown() -> Result<()> {
    timeout(Duration::from_secs(180), exercise()).await?
}

async fn exercise() -> Result<()> {
    let root = TestRoot::new()?;
    let (endpoints, voters) = voters(&root).await;
    let paths: [PathBuf; 3] =
        std::array::from_fn(|slot| root.store(&format!("owner-{slot}")).unwrap());
    let owner = |slot: usize, port, strict| {
        let [bytes, objects, parts] = LIMITS[slot];
        let mut command = owner_command(&root, &paths[slot], port);
        command
            .env("FORGE_MAX_BYTES", bytes.to_string())
            .env("FORGE_MAX_OBJECTS", objects.to_string())
            .env("FORGE_MAX_PARTS", parts.to_string());
        if strict {
            command.env("FORGE_REQUIRE_EXISTING_STORE", "1");
        }
        command
    };
    let mut owners = [
        root.start(owner(0, 0, false), START)?,
        root.start(owner(1, 0, false), START)?,
        root.start(owner(2, 0, false), START)?,
    ];
    let ports = owners.each_ref().map(|owner| owner.ready.address.port());
    let pins = [
        pin(&owners[0]).await?,
        pin(&owners[1]).await?,
        pin(&owners[2]).await?,
    ];
    let config = root.path().join("large.conf");
    let init = process::output(
        operator("quorum-init-large", &config).args([triple(endpoints), triple(ports)]),
        START,
        CAPTURE,
    )?;
    assert!(init.status.success() && init.stdout.is_empty(), "{init:?}");
    let bootstrap = fs::read(&config)?;
    let before = empty_cut(endpoints[0])?;
    let status = json(&mut operator("quorum-status", &config))?;
    let revision = &status["revision"];
    assert!(revision.as_i64().is_some_and(|revision| revision > 0));
    let survivor_volumes = [
        volume_fingerprint(&paths[0], "index.large.v1.redb")?,
        volume_fingerprint(&paths[2], "index.large.v1.redb")?,
    ];
    observe(&config, revision, ports, &pins, OwnerState::Healthy)?;

    let lost_address = owners[LOST].ready.address;
    assert!(owners[LOST].terminate(START)?.status.success());
    assert_eq!(
        TcpStream::connect_timeout(&lost_address.into(), CALL)
            .unwrap_err()
            .kind(),
        io::ErrorKind::ConnectionRefused
    );
    let original = volume_fingerprint(&paths[LOST], "index.large.v1.redb")?;
    observe(&config, revision, ports, &pins, OwnerState::Absent)?;

    // A genuinely missing endpoint may be tolerated during startup. Verify
    // readiness with the original roster and an empty private scratch root.
    let single = root.store("single-router-scratch")?.canonicalize()?;
    let address = listen_address()?;
    let mut degraded = root.start(
        {
            let mut command = operator("quorum-router", &config);
            command.env(SPOOL, &single).arg(address.port().to_string());
            command
        },
        START,
    )?;
    assert_eq!(degraded.ready.address, address);
    assert!(degraded.terminate(START)?.status.success());
    assert!(single.read_dir()?.next().is_none());
    File::open(&single)?
        .try_lock()
        .expect("degraded router left its scratch leased");

    // The replacement has a real standard-owner identity and its own store.
    // Confirm its wire profile independently before testing the operator CLIs.
    let alternate = root.store("wrong-standard-volume")?;
    let mut standard = root.owner(&alternate, ports[LOST]);
    standard
        .env("FORGE_PREFILL_SOURCE", "1")
        .env("FORGE_MAX_BYTES", (17 << 20).to_string());
    let mut wrong = root.start(standard, START)?;
    assert_eq!(wrong.ready.address, lost_address);
    let discovery = timeout(
        CALL,
        api::capabilities_client::CapabilitiesClient::new(connect(lost_address).await?)
            .get_capabilities(api::GetCapabilitiesRequest::default()),
    )
    .await??;
    assert!(
        discovery
            .metadata()
            .contains_key("x-forge-static-replica-v1")
    );
    assert!(
        !discovery
            .metadata()
            .contains_key("x-forge-large-replica-v1")
    );
    // Capacity is available on this standard owner under its own raw pin.
    // The operator must still reject it for the enrolled typed slot.
    let mut request = tonic::Request::new(CapacityRequest {});
    request.metadata_mut().insert(
        "x-forge-static-replica-v1",
        discovery
            .metadata()
            .get("x-forge-static-replica-v1")
            .unwrap()
            .clone(),
    );
    let reading = timeout(
        CALL,
        MigrationClient::new(connect(lost_address).await?).get_capacity(request),
    )
    .await??;
    assert!(
        !reading
            .metadata()
            .contains_key("x-forge-large-inventory-v1")
    );
    assert_eq!(reading.into_inner().bytes.unwrap().limit, 17 << 20);

    let wrong_before = volume_fingerprint(&alternate, "index.v1.redb")?;
    observe(&config, revision, ports, &pins, OwnerState::WrongProfile)?;

    let parent = root.store("direct-worker-scratch")?.canonicalize()?;
    for slot in ["worker-0", "worker-1"] {
        fs::create_dir(parent.join(slot))?;
    }
    direct_worker_refuses(
        &config,
        &parent,
        false,
        &["scratch identity does not match"],
    )
    .await?;
    direct_worker_refuses(
        &config,
        &parent,
        true,
        &["large catalog owner 2", "wrong storage member"],
    )
    .await?;
    assert_eq!(
        volume_fingerprint(&alternate, "index.v1.redb")?,
        wrong_before
    );
    assert_eq!(
        volume_fingerprint(&paths[LOST], "index.large.v1.redb")?,
        original
    );
    assert_eq!(
        empty_cut(endpoints[0])?,
        before,
        "operator probes or rejected workers modified the catalog"
    );
    assert_eq!(fs::read(&config)?, bootstrap);

    assert!(wrong.terminate(START)?.status.success());
    owners[LOST] = root.start(owner(LOST, ports[LOST], true), START)?;
    assert_eq!(pin(&owners[LOST]).await?, pins[LOST]);
    observe(&config, revision, ports, &pins, OwnerState::Healthy)?;
    assert_eq!(empty_cut(endpoints[0])?, before);
    assert_eq!(fs::read(&config)?, bootstrap);
    for (slot, expected) in [0, 2].into_iter().zip(survivor_volumes) {
        assert_eq!(
            volume_fingerprint(&paths[slot], "index.large.v1.redb")?,
            expected,
            "operator probes changed surviving owner {slot}"
        );
    }
    for mut owner in owners {
        assert!(owner.terminate(START)?.status.success());
    }
    for voter in voters {
        voter.kill().await;
    }
    Ok(())
}
