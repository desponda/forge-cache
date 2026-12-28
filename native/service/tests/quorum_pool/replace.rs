//! Permanent disk loss against real voters, with a failed initial rebuild.
#[path = "replace/interrupted.rs"]
mod interrupted;
#[path = "replace/strict.rs"]
mod strict;

use super::{
    CALL, CAPTURE, Result, START, api, catalog::Catalog, connect, process, refusal, rpc, service,
    triple,
};
use crate::support::{Service, TestRoot};
use rpc::{Blob, Client};
use serde_json::{Value, json};
use std::{
    fs,
    net::TcpStream,
    path::Path,
    process::{Command, Output},
    time::Duration,
};
use tonic::{Code, Request};

const PIN: &str = "x-forge-static-replica-v1";
const OPERATOR: Duration = Duration::from_secs(30);

fn command(verb: &str, config: &Path) -> Command {
    let mut cmd = service(verb);
    cmd.env("FORGE_MIRROR_ACKS", "2").arg(config);
    cmd
}

fn replace(config: &Path, generation: u64, port: u16, old: &str, new: &str) -> Command {
    let mut cmd = command("quorum-replace", config);
    cmd.args([generation.to_string(), port.to_string()])
        .args([old, new]);
    cmd
}

fn rebuild(config: &Path, generation: u64, port: u16, new: &str, worker: i64) -> Command {
    let mut cmd = command("quorum-rebuild", config);
    cmd.args([
        generation.to_string(),
        port.to_string(),
        new.to_owned(),
        worker.to_string(),
    ]);
    cmd
}

#[test]
fn replacement_commands_check_the_bootstrap() {
    let root = TestRoot::new().unwrap();
    let config = root.path().join("missing.conf");
    let old = "01".repeat(32);
    let new = "02".repeat(32);
    for mut cmd in [
        replace(&config, 1, 19101, &old, &new),
        rebuild(&config, 2, 19101, &new, 0),
    ] {
        let diagnostic = refusal(&mut cmd);
        let lower = diagnostic.to_ascii_lowercase();
        assert!(
            lower.contains("no such file") && !lower.contains("usage:"),
            "{cmd:?} did not reach bootstrap loading: {diagnostic}"
        );
    }
    assert!(!config.exists());
}

fn run(cmd: &mut Command, success: bool) -> Output {
    let output =
        process::output(cmd, OPERATOR, CAPTURE).unwrap_or_else(|error| panic!("{cmd:?}: {error}"));
    assert_eq!(
        output.status.code(),
        Some(i32::from(!success)),
        "{cmd:?}: {}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    output
}

fn status(config: &Path) -> Value {
    serde_json::from_slice(&run(&mut command("quorum-status", config), true).stdout)
        .expect("single quorum status JSON object")
}

fn check_status(report: &Value, groups: &[[u16; 3]], state: &str, generation: u64, repairs: u64) {
    assert_eq!(report["groups"], json!(groups), "{report}");
    assert_eq!(report["state"], state, "{report}");
    let slot = (state == "rebuilding").then(|| json!(0));
    assert_eq!(report.get("rebuilding_slot"), slot.as_ref(), "{report}");
    assert_eq!(report["generation"], generation, "{report}");
    assert_eq!(report["acks"], 2, "{report}");
    assert_eq!(report["repairs"], repairs, "{report}");
}

fn revision(report: &Value) -> i64 {
    report["revision"]
        .as_i64()
        .filter(|rev| *rev > 0)
        .expect("positive placement revision")
}

fn worker(report: &Value) -> i64 {
    let field = report
        .get("worker_revision")
        .expect("worker revision field");
    if field.is_null() {
        0
    } else {
        field
            .as_i64()
            .filter(|rev| *rev > 0)
            .expect("positive worker revision")
    }
}

fn router(root: &TestRoot, config: &Path) -> Service {
    root.start(
        {
            let mut cmd = command("quorum-router", config);
            cmd.arg("0");
            cmd
        },
        START,
    )
    .expect("quorum router ready")
}

fn stop(service: &mut Service) {
    let exit = service.terminate(START).expect("bounded service stop");
    assert!(exit.status.success(), "{exit:?}");
}

fn reopen(root: &TestRoot, dir: &Path, port: u16) -> Service {
    let mut cmd = root.owner(dir, port);
    cmd.env("FORGE_REQUIRE_EXISTING_STORE", "1");
    root.start(cmd, START).expect("strict owner reopen")
}

pub(super) async fn pin(
    owner: &Service,
    expected: Option<&str>,
) -> std::result::Result<String, tonic::Status> {
    let channel = connect(owner.ready.address)
        .await
        .expect("direct owner channel");
    let mut request = Request::new(api::GetCapabilitiesRequest::default());
    request.set_timeout(CALL);
    if let Some(expected) = expected {
        request
            .metadata_mut()
            .insert(PIN, expected.parse().unwrap());
    }
    let response = rpc::rpc_deadline(
        CALL,
        api::capabilities_client::CapabilitiesClient::new(channel).get_capabilities(request),
    )
    .await?;
    let headers = response.metadata().get_all(PIN);
    let mut values = headers.iter();
    let value = values.next().expect("owner identity").to_str().unwrap();
    assert!(values.next().is_none());
    assert_eq!(value.len(), 64);
    assert!(
        value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    );
    Ok(value.to_owned())
}

async fn write(client: &Client, blob: &Blob) -> Result<()> {
    assert_eq!(client.write(blob).await?, blob.digest.size_bytes);
    Ok(())
}

struct Action {
    key: api::Digest,
    value: api::ActionResult,
}
impl Action {
    fn new(name: &[u8], blob: &Blob) -> Self {
        Self {
            key: rpc::digest(name),
            value: api::ActionResult {
                stdout_digest: Some(blob.digest.clone()),
                ..Default::default()
            },
        }
    }

    async fn put(&self, client: &Client) -> Result<()> {
        assert_eq!(client.update(&self.key, &self.value).await?, self.value);
        Ok(())
    }

    async fn verify(&self, client: &Client) -> Result<()> {
        assert_eq!(client.action(&self.key).await?, self.value);
        Ok(())
    }
}

async fn copies(owners: &[Service], affected: &[&Blob], unaffected: &[&Blob]) -> Result<()> {
    for (slot, owner) in owners.iter().enumerate() {
        let (present, absent) = if slot < 3 {
            (affected, unaffected)
        } else {
            (unaffected, affected)
        };
        Client::connect(owner)
            .await?
            .verify(present, absent)
            .await?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires trusted local etcd and etcdctl binaries on Linux"]
async fn quorum_replacement_resumes_after_quota_and_recovers_exact_copies() -> Result<()> {
    tokio::time::timeout(Duration::from_secs(150), exercise()).await?
}

async fn exercise() -> Result<()> {
    let root = TestRoot::new()?;
    let mut catalog = Catalog::start(&root).await;
    let config = &catalog.config;
    let bootstrap = fs::read(config)?;
    for slot in 3..6 {
        let dir = root.store(&format!("owner-{slot}"))?;
        catalog.owners.push(root.start(root.owner(&dir, 0), START)?);
    }
    let groups: [[u16; 3]; 2] = std::array::from_fn(|group| {
        std::array::from_fn(|slot| catalog.owners[group * 3 + slot].ready.address.port())
    });
    let [port, ..] = groups[0];
    run(
        command("quorum-grow", config).args(["1", "1", &triple(groups[1])]),
        true,
    );

    let mut pins = Vec::new();
    for owner in &catalog.owners {
        pins.push(pin(owner, None).await?);
    }
    let old = &pins[0];
    let mut first = router(&root, config);
    let mut second = router(&root, config);
    let a = Client::connect(&first).await?;
    let b = Client::connect(&second).await?;

    // Fixed workload keys. Verify the group split directly before inducing loss.
    let affected = Blob::new(b"affected-seed-1".to_vec());
    let owed = Blob::new(b"degraded-ticket-2".to_vec());
    let unaffected = Blob::new(b"unaffected-seed-0".to_vec());
    let foreground = Blob::new(b"unaffected-new-write-0".to_vec());
    // This single byte fits the limited candidate. Its bucket starts in the
    // affected group and moves to the third group on the next equal append.
    let moving = Blob::new(b"a".to_vec());
    let prior_action = Action::new(b"pre-loss action", &affected);
    let next_action = Action::new(b"during-rebuild action", &foreground);
    let moving_action = Action::new(b"action for the moving byte", &moving);
    a.put(&[&affected, &unaffected]).await?;
    prior_action.put(&a).await?;
    copies(&catalog.owners, &[&affected], &[&unaffected]).await?;

    let lost = catalog.owners[0].ready.address;
    stop(&mut catalog.owners[0]);
    assert!(TcpStream::connect_timeout(&lost.into(), CALL).is_err());
    write(&a, &owed).await?;
    for survivor in &catalog.owners[1..3] {
        Client::connect(survivor)
            .await?
            .verify(&[&affected, &owed], &[])
            .await?;
    }
    let before = status(config);
    check_status(&before, &groups, "active", 2, 1);
    assert_eq!(before["objects"], 3);
    assert_eq!(before["actions"], 1);

    let candidate_dir = root.store("candidate")?;
    let mut limited = root.owner(&candidate_dir, port);
    limited.env("FORGE_MAX_BYTES", "1");
    let mut candidate = root.start(limited, START)?;
    let new = pin(&candidate, None).await?;
    assert!(!pins.contains(&new));
    let candidate_client = Client::connect(&candidate).await?;
    rpc::expect_code(
        candidate_client.write(&affected).await,
        Code::ResourceExhausted,
    )?;
    candidate_client.verify(&[], &[&affected, &owed]).await?;
    drop(candidate_client);

    run(&mut replace(config, 2, port, &pins[1], &new), false);
    assert_eq!(
        status(config),
        before,
        "stale old pin changed catalog state"
    );

    run(&mut replace(config, 2, port, old, &new), false);
    let pending = status(config);
    check_status(&pending, &groups, "rebuilding", 3, 1);
    assert!(revision(&pending) > revision(&before));
    assert_eq!(pending["objects"], 3);
    assert_eq!(pending["actions"], 1);
    assert!(
        worker(&pending) > 0,
        "failed copy must leave a resumable worker: {pending}"
    );
    Client::connect(&candidate)
        .await?
        .verify(&[], &[&affected, &owed])
        .await?;

    // Reuse pre-transition clients. New work goes to the healthy group while
    // reads of the affected group and its preexisting action remain possible.
    // FindMissingBlobs can conservatively request reuploads while the
    // candidate lacks copies. BatchReadBlobs proves foreground availability.
    a.read(&[&affected, &owed], &[]).await?;
    a.verify(&[&unaffected], &[&foreground]).await?;
    prior_action.verify(&b).await?;
    write(&b, &foreground).await?;
    next_action.put(&b).await?;
    a.verify(&[&foreground], &[]).await?;
    next_action.verify(&a).await?;

    // The worker has stopped with a durable marker. A successful RPC alone
    // could be a two-copy acknowledgement from the survivors, so require the
    // fresh payload on the limited candidate and independently on both survivors.
    assert_eq!(pin(&candidate, Some(&new)).await?, new);
    Client::connect(&candidate)
        .await?
        .verify(&[], &[&moving])
        .await?;
    write(&b, &moving).await?;
    moving_action.put(&b).await?;
    moving_action.verify(&a).await?;
    Client::connect(&candidate)
        .await?
        .verify(&[&moving], &[&affected, &owed])
        .await?;
    for survivor in &catalog.owners[1..3] {
        Client::connect(survivor)
            .await?
            .verify(&[&moving], &[])
            .await?;
    }
    let after_foreground = status(config);
    check_status(&after_foreground, &groups, "rebuilding", 3, 1);
    assert_eq!(revision(&after_foreground), revision(&pending));
    assert_eq!(after_foreground["objects"], 5);
    assert_eq!(after_foreground["actions"], 3);
    run(&mut replace(config, 2, port, old, &new), false);
    assert_eq!(
        status(config),
        after_foreground,
        "retry changed installed transition"
    );

    // Pause automatic repair so only the operator can make storage progress.
    drop((a, b));
    stop(&mut first);
    stop(&mut second);
    stop(&mut candidate);
    let mut stale = reopen(&root, &root.path().join("owner-0"), port);
    assert_eq!(pin(&stale, Some(old)).await?, *old);
    let wrong = pin(&stale, Some(&new))
        .await
        .expect_err("old disk accepted the new pin");
    assert_eq!(wrong.code(), Code::Unavailable);
    Client::connect(&stale)
        .await?
        .verify(&[&affected], &[&owed, &moving])
        .await?;
    run(
        &mut rebuild(config, 3, port, &new, worker(&after_foreground)),
        false,
    );
    let after_stale = status(config);
    check_status(&after_stale, &groups, "rebuilding", 3, 1);
    assert_eq!(revision(&after_stale), revision(&pending));
    stop(&mut stale);

    catalog.owners[0] = reopen(&root, &candidate_dir, port);
    assert_eq!(pin(&catalog.owners[0], Some(&new)).await?, new);
    let resume = worker(&after_stale);
    run(&mut rebuild(config, 3, port, &new, resume + 1), false);
    assert_eq!(
        status(config),
        after_stale,
        "stale worker revision changed the transition"
    );
    run(&mut rebuild(config, 3, port, &new, resume), true);
    let rebuilt = status(config);
    check_status(&rebuilt, &groups, "active", 3, 1);
    assert_eq!(worker(&rebuilt), 0);
    assert!(revision(&rebuilt) > revision(&pending));
    assert_eq!(rebuilt["objects"], 5);
    assert_eq!(rebuilt["actions"], 3);
    copies(
        &catalog.owners,
        &[&affected, &owed, &moving],
        &[&unaffected, &foreground],
    )
    .await?;
    assert_eq!(fs::read(config)?, bootstrap);

    // Reopen every owner volume and start a new router from the old bootstrap.
    pins[0] = new;
    for (slot, owner) in catalog.owners.iter_mut().enumerate() {
        stop(owner);
        let dir = if slot == 0 {
            candidate_dir.clone()
        } else {
            root.path().join(format!("owner-{slot}"))
        };
        *owner = reopen(&root, &dir, groups[slot / 3][slot % 3]);
        assert_eq!(pin(owner, Some(&pins[slot])).await?, pins[slot]);
    }
    copies(
        &catalog.owners,
        &[&affected, &owed, &moving],
        &[&unaffected, &foreground],
    )
    .await?;
    let mut cold = router(&root, config);
    let reader = Client::connect(&cold).await?;
    reader
        .verify(&[&affected, &owed, &unaffected, &foreground, &moving], &[])
        .await?;
    prior_action.verify(&reader).await?;
    next_action.verify(&reader).await?;
    moving_action.verify(&reader).await?;
    let repaired = super::until(START, "pre-loss ticket verified on current pins", || {
        let report = status(config);
        (report["repairs"] == 0).then_some(report)
    })
    .await;
    check_status(&repaired, &groups, "active", 3, 0);
    assert_eq!(repaired["objects"], 5);
    assert_eq!(repaired["actions"], 3);
    assert_eq!(fs::read(config)?, bootstrap);

    // Now append a third triple. Check the replacement pin survived the new
    // CONFIG revision and that the new group got exactly the moved object.
    for slot in 6..9 {
        let dir = root.store(&format!("owner-{slot}"))?;
        catalog.owners.push(root.start(root.owner(&dir, 0), START)?);
    }
    let extra = std::array::from_fn(|slot| catalog.owners[6 + slot].ready.address.port());
    run(
        command("quorum-grow", config).args(["3", "1", &triple(extra)]),
        true,
    );
    let appended = status(config);
    check_status(&appended, &[groups[0], groups[1], extra], "active", 4, 0);
    assert!(revision(&appended) > revision(&repaired));
    assert_eq!(worker(&appended), 0);
    assert_eq!(appended["objects"], 5);
    assert_eq!(appended["actions"], 3);
    // These owners leave capacity sampling disabled. The incomplete
    // report still identifies the expected member at this catalog revision.
    let capacity: Value =
        serde_json::from_slice(&run(&mut command("quorum-capacity", config), false).stdout)?;
    assert_eq!(capacity["complete"], false, "{capacity}");
    assert_eq!(capacity["generation"], 4, "{capacity}");
    assert_eq!(revision(&capacity), revision(&appended));
    let replacement = &capacity["groups"][0]["owners"][0];
    assert_eq!(replacement["port"], port);
    assert_eq!(replacement["status"], "unsupported");
    assert_eq!(replacement["expected_member"], pins[0]);
    assert_eq!(pin(&catalog.owners[0], Some(&pins[0])).await?, pins[0]);
    for owner in &catalog.owners[6..] {
        Client::connect(owner)
            .await?
            .verify(&[&moving], &[&affected, &owed, &unaffected, &foreground])
            .await?;
    }
    reader
        .verify(&[&affected, &owed, &unaffected, &foreground, &moving], &[])
        .await?;
    prior_action.verify(&reader).await?;
    next_action.verify(&reader).await?;
    moving_action.verify(&reader).await?;
    assert_eq!(fs::read(config)?, bootstrap);
    drop(reader);
    stop(&mut cold);
    catalog.stop().await;
    Ok(())
}
