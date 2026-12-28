//! Refuse historical-copy removal when a required live proof is missing.
use super::*;
use rpc::{Blob, Client};
use serde_json::Value;
use std::{env, fs};
use support::Service;
use tonic::{Code, Request};

const PIN: &str = "x-forge-static-replica-v1";
const OPERATOR: Duration = Duration::from_secs(25);

fn command(verb: &str, config: &Path) -> Command {
    let mut cmd = service(verb);
    cmd.env("FORGE_MIRROR_ACKS", "2").arg(config);
    cmd
}

fn run(cmd: &mut Command) -> Output {
    process::output(cmd, OPERATOR, 32 * 1024).expect("bounded operator command")
}

fn successful(cmd: &mut Command) -> Vec<u8> {
    let output = run(cmd);
    assert!(output.status.success(), "{cmd:?}: {output:?}");
    output.stdout
}

fn status(config: &Path, generation: u64, state: &str) -> Value {
    let report: Value = serde_json::from_slice(&successful(&mut command("quorum-status", config)))
        .expect("catalog status JSON");
    assert_eq!(report["generation"], generation);
    assert_eq!(report["state"], state);
    report
}

fn ledger<const N: usize>(endpoints: [u16; 3], keys: [&str; N]) -> [Value; N] {
    let client = env::var_os("FORGE_TEST_ETCDCTL").expect("local fixture etcdctl");
    let urls = endpoints
        .map(|port| format!("http://127.0.0.1:{port}"))
        .join(",");
    keys.map(|key| {
        let output = process::output(
            Command::new(&client)
                .env_clear()
                .arg(format!("--endpoints={urls}"))
                .args([
                    "--dial-timeout=1s",
                    "--command-timeout=3s",
                    "get",
                    key,
                    "--prefix",
                    "-w",
                    "json",
                ]),
            CALL,
            CAPTURE,
        )
        .expect("bounded etcd read");
        assert!(output.status.success(), "{output:?}");
        let rows: Value = serde_json::from_slice(&output.stdout).unwrap();
        assert!(rows["kvs"].is_array(), "{rows}");
        rows["kvs"].clone()
    })
}

fn stop(owner: &mut Service) {
    assert!(owner.terminate(START).unwrap().status.success());
}

fn reopen(root: &TestRoot, dir: &Path, port: u16) -> Service {
    let mut owner = root.owner(dir, port);
    owner.env("FORGE_REQUIRE_EXISTING_STORE", "1");
    root.start(owner, START).expect("strict reopen")
}

async fn identity(owner: &Service) -> Result<String> {
    let channel = connect(owner.ready.address).await?;
    let mut request = Request::new(api::GetCapabilitiesRequest::default());
    request.set_timeout(CALL);
    let response = rpc::rpc_deadline(
        CALL,
        api::capabilities_client::CapabilitiesClient::new(channel).get_capabilities(request),
    )
    .await?;
    let pin = response.metadata().get(PIN).expect("owner pin").to_str()?;
    assert_eq!(pin.len(), 64);
    assert!(
        pin.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    );
    Ok(pin.to_owned())
}

struct Source<'a> {
    config: &'a Path,
    dir: &'a Path,
    port: u16,
    pin: &'a str,
}

impl Source<'_> {
    fn request(&self, mode: &str, generation: &str, pin: &str, cursor: &str) -> Command {
        let mut cmd = service("quorum-reclaim");
        cmd.env("FORGE_MIRROR_ACKS", "2")
            .arg(mode)
            .arg(self.config)
            .arg(generation)
            .arg(self.port.to_string())
            .args([pin, "1", "1", cursor])
            .arg(self.dir);
        cmd
    }

    fn apply(&self) -> Command {
        self.request("apply", "2", self.pin, "-")
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires local etcd and etcdctl on Linux"]
async fn quorum_reclaim_refuses_without_current_replica_proof() -> Result<()> {
    tokio::time::timeout(Duration::from_secs(150), exercise()).await?
}

async fn exercise() -> Result<()> {
    let root = TestRoot::new()?;
    let mut catalog = catalog::Catalog::start(&root).await;
    let config = &catalog.config;
    let source_dir = root.path().join("owner-0");
    let source_port = catalog.owners[0].ready.address.port();
    let source_pin = identity(&catalog.owners[0]).await?;
    let different_pin = identity(&catalog.owners[1]).await?;
    assert_ne!(source_pin, different_pin);
    let source = Source {
        config,
        dir: &source_dir,
        port: source_port,
        pin: &source_pin,
    };

    for slot in 3..9 {
        let dir = root.store(&format!("owner-{slot}"))?;
        catalog.owners.push(root.start(root.owner(&dir, 0), START)?);
    }
    let port = |slot: usize| catalog.owners[slot].ready.address.port();
    let destination_port = port(3);
    let destination_pin = identity(&catalog.owners[3]).await?;
    let incoming = triple([port(3), port(4), port(5)]);
    let later = triple([port(6), port(7), port(8)]);
    let destination_dir = root.path().join("owner-3");

    let mut router_cmd = command("quorum-router", config);
    router_cmd.arg("0");
    let mut router = root.start(router_cmd, START)?;
    let routed = Client::connect(&router).await?;
    // Fixed keys also used to distinguish the two sides of an equal append.
    let moving = Blob::new(b"unaffected-seed-0".to_vec());
    let retained = Blob::new(b"affected-seed-1".to_vec());
    let all = [&moving, &retained];
    routed.put(&all).await?;
    let action = rpc::digest(b"live dependency on the historical candidate");
    let value = api::ActionResult {
        stdout_digest: Some(moving.digest.clone()),
        ..Default::default()
    };
    assert_eq!(routed.update(&action, &value).await?, value);
    successful(command("quorum-grow", config).args(["1", "1", &incoming]));
    status(config, 2, "active");
    for owner in &catalog.owners[..3] {
        Client::connect(owner).await?.verify(&all, &[]).await?;
    }
    for owner in &catalog.owners[3..6] {
        Client::connect(owner)
            .await?
            .verify(&[&moving], &[&retained])
            .await?;
    }

    let source_payload = source_dir.join("payload.v1.seg");
    let source_bytes = fs::read(&source_payload)?;
    let snapshot = || {
        ledger(
            catalog.endpoints,
            ["/forge/v1/b/", "/forge/v1/a/", "/forge/v1/usage"],
        )
    };
    let before = snapshot();
    for (rows, expected) in before.iter().zip([2, 1, 1]) {
        assert_eq!(rows.as_array().unwrap().len(), expected);
    }
    let unchanged = || {
        assert_eq!(fs::read(&source_payload).unwrap(), source_bytes);
        assert_eq!(snapshot(), before);
    };
    let refuse = |case: &str, diagnostic: &str, operator: &mut Command| {
        let output = run(operator);
        assert_eq!(output.status.code(), Some(1), "{case}: {output:?}");
        assert!(output.stdout.is_empty(), "{case}: {output:?}");
        let error = String::from_utf8(output.stderr).unwrap();
        assert!(
            error.contains(diagnostic) && !error.contains("usage:"),
            "{case}: {error}"
        );
        unchanged();
    };

    refuse(
        "live source still holds its directory",
        "WouldBlock",
        &mut source.apply(),
    );
    stop(&mut catalog.owners[0]);
    let inspect = || -> Result<Value> {
        Ok(serde_json::from_slice(&successful(&mut source.request(
            "preview",
            "2",
            &source_pin,
            "-",
        )))?)
    };
    let preview = inspect()?;
    assert_eq!(preview["schema"], "forge-quorum-reclaim-v1");
    assert_eq!(preview["mode"], "preview");
    assert_eq!(preview["victims"], 1);
    assert_eq!(preview["entries"][0]["sha256"], moving.digest.hash);
    assert_eq!(
        preview["entries"][0]["size"],
        moving.digest.size_bytes.to_string()
    );
    assert_eq!(preview["entries"][0]["current_group"], 1);
    unchanged();

    refuse(
        "strict acknowledgement mode",
        "FORGE_MIRROR_ACKS must match the immutable catalog configuration",
        source.apply().env("FORGE_MIRROR_ACKS", "3"),
    );
    refuse(
        "wrong source identity",
        "reclaim source pin differs from the current member",
        &mut source.request("apply", "2", &different_pin, "-"),
    );
    refuse(
        "stale generation",
        "reclaim requires the active generation after a committed append",
        &mut source.request("apply", "1", &source_pin, "-"),
    );
    refuse(
        "bad cursor",
        "invalid reclaim cursor",
        &mut source.request("apply", "2", &source_pin, "invalid-cursor"),
    );

    // Prepare checks every currently enrolled owner. Stop this source again
    // after prepare so the refusal cannot be explained by its held store lock.
    catalog.owners[0] = reopen(&root, &source_dir, source_port);
    assert_eq!(identity(&catalog.owners[0]).await?, source_pin);
    successful(command("quorum-prepare", config).args(["2", "1", &later]));
    let pending = status(config, 2, "copying");
    stop(&mut catalog.owners[0]);
    refuse(
        "prepared topology after active preview",
        "reclaim requires an active two-ack placement",
        &mut source.apply(),
    );
    assert_eq!(
        status(config, 2, "copying")["revision"],
        pending["revision"]
    );
    let revision = pending["revision"].as_i64().expect("placement revision");
    successful(command("quorum-abort", config).args(["2", "1", &later, &revision.to_string()]));
    let active = status(config, 2, "active");
    assert!(active["revision"].as_i64().unwrap() > revision);
    assert_eq!(inspect()?["entries"], preview["entries"]);
    unchanged();

    let survivor_port = catalog.owners[1].ready.address.port();
    let survivor_dir = root.path().join("owner-1");
    stop(&mut catalog.owners[1]);
    Client::connect(&catalog.owners[2])
        .await?
        .verify(&all, &[])
        .await?;
    refuse(
        "missing same-group survivor after preview",
        &format!("surviving owner {survivor_port} failed the identity probe"),
        &mut source.apply(),
    );
    let substitute_dir = root.store("survivor-substitute")?;
    let mut substitute = root.start(root.owner(&substitute_dir, survivor_port), START)?;
    assert_ne!(identity(&substitute).await?, different_pin);
    let config_row = || ledger(catalog.endpoints, ["/forge/v1/config"]);
    let before_config = config_row();
    assert_eq!(before_config[0].as_array().unwrap().len(), 1);
    let before_repairs = status(config, 2, "active")["repairs"]
        .as_u64()
        .expect("repair debt count");
    refuse(
        "wrong identity listening on the selected survivor port",
        &format!("surviving owner {survivor_port} failed the identity probe (identity_mismatch)"),
        &mut source.apply(),
    );
    assert_eq!(config_row(), before_config);
    assert_eq!(status(config, 2, "active")["repairs"], before_repairs);
    stop(&mut substitute);
    catalog.owners[1] = reopen(&root, &survivor_dir, survivor_port);
    assert_eq!(identity(&catalog.owners[1]).await?, different_pin);
    Client::connect(&catalog.owners[1])
        .await?
        .verify(&all, &[])
        .await?;
    assert_eq!(inspect()?["entries"], preview["entries"]);

    let destination_failure = format!(
        "current replica verification failed for {}",
        moving.digest.hash
    );
    stop(&mut catalog.owners[3]);
    assert!(
        TcpStream::connect_timeout(
            &SocketAddr::from((Ipv4Addr::LOCALHOST, destination_port)),
            CALL,
        )
        .is_err()
    );
    refuse(
        "one assigned destination unavailable after preview",
        &destination_failure,
        &mut source.apply(),
    );

    let target = destination_dir.join("payload.v1.seg");
    let healthy = fs::read(&target)?;
    assert!(healthy.len() <= 4096, "tiny fixture payload bound");
    let offset = healthy
        .windows(moving.bytes.len())
        .position(|bytes| bytes == moving.bytes)
        .expect("independently located moving bytes in the stopped owner segment");
    let mut damaged = healthy.clone();
    damaged[offset] ^= 1;
    fs::write(&target, &damaged)?;
    catalog.owners[3] = reopen(&root, &destination_dir, destination_port);
    assert_eq!(identity(&catalog.owners[3]).await?, destination_pin);
    let channel = connect(catalog.owners[3].ready.address).await?;
    let mut request = Request::new(api::BatchReadBlobsRequest {
        digests: vec![moving.digest.clone()],
        digest_function: 1,
        ..Default::default()
    });
    request.set_timeout(CALL);
    let rows = rpc::rpc_deadline(
        CALL,
        api::content_addressable_storage_client::ContentAddressableStorageClient::new(channel)
            .batch_read_blobs(request),
    )
    .await?
    .into_inner()
    .responses;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].digest.as_ref(), Some(&moving.digest));
    assert_eq!(
        rows[0].status.as_ref().map(|status| status.code),
        Some(Code::DataLoss as i32)
    );
    assert!(rows[0].data.is_empty());
    for owner in &catalog.owners[4..6] {
        Client::connect(owner)
            .await?
            .verify(&[&moving], &[])
            .await?;
    }
    refuse(
        "same destination identity with corrupt bytes after preview",
        &destination_failure,
        &mut source.apply(),
    );
    assert_eq!(
        fs::read(&target)?,
        damaged,
        "refusal did not repair or rewrite destination"
    );

    stop(&mut catalog.owners[3]);
    fs::write(&target, healthy)?;
    catalog.owners[3] = reopen(&root, &destination_dir, destination_port);
    assert_eq!(inspect()?["entries"], preview["entries"]);
    catalog.owners[0] = reopen(&root, &source_dir, source_port);
    assert_eq!(identity(&catalog.owners[0]).await?, source_pin);
    Client::connect(&catalog.owners[0])
        .await?
        .verify(&all, &[])
        .await?;
    refuse(
        "historical source reopened after preview",
        "WouldBlock",
        &mut source.apply(),
    );
    assert_eq!(status(config, 2, "active")["revision"], active["revision"]);
    assert_eq!(routed.action(&action).await?, value);
    routed.verify(&all, &[]).await?;
    stop(&mut router);
    catalog.stop().await;
    Ok(())
}
