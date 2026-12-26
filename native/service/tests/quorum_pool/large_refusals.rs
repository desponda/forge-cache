//! Invalid large-catalog operations must fail before durable or scratch I/O.
#[path = "large_observe.rs"]
mod large_observe;
use super::{
    CALL, CAPTURE, LivePool, Result, SPOOL, START, TestRoot, Value, api, assert_released, connect,
    fs, local_binary, path_identity, pool_command, process, refusal, reserve, service, timeout,
    triple, voters,
};
use crate::{
    Item, pool_wire, rpc,
    support::Service,
    wire::forge::migration::v1::{Entry, content_verifier_client::ContentVerifierClient},
};
use sha2::{Digest as _, Sha256};
use std::{
    fs::File,
    io::Read as _,
    net::{SocketAddr, SocketAddrV4, TcpListener},
    path::{Path, PathBuf},
    process::Command,
    time::Duration,
};

const VERIFY: &str = "FORGE_LOCAL_VERIFY";
const STANDARD_PIN: &str = "x-forge-static-replica-v1";
const LARGE_PIN: &str = "x-forge-large-replica-v1";
const VOLUME_FILES: [&str; 2] = ["index.large.v1.redb", "payload.v1.seg"];

fn operator(verb: &str, config: &Path) -> Command {
    let mut command = service(verb);
    command.env("FORGE_MIRROR_ACKS", "2").arg(config);
    command
}

fn json(command: &mut Command) -> Result<Value> {
    let reply = process::output(command, START, CAPTURE)?;
    assert!(reply.status.success(), "{command:?}: {reply:?}");
    Ok(serde_json::from_slice(&reply.stdout)?)
}

#[derive(Debug, PartialEq, Eq)]
struct CatalogCut {
    revision: i64,
    cluster: u64,
    rows: Value,
}

fn cut(voter: u16) -> Result<CatalogCut> {
    let reply = json(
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
                "--limit=32",
            ]),
    )?;
    let rows = &reply["kvs"];
    let count = rows.as_array().expect("catalog namespace rows").len();
    assert!((4..32).contains(&count), "incomplete or empty cut: {reply}");
    assert_eq!(reply["count"], count);
    assert!(!reply["more"].as_bool().unwrap_or_default());
    let revision = reply["header"]["revision"].as_i64().expect("etcd revision");
    let cluster = reply["header"]["cluster_id"]
        .as_u64()
        .expect("etcd identity");
    assert!(revision > 0 && cluster > 0);
    // Rows carry original raw keys, values, versions and create/mod revisions.
    Ok(CatalogCut {
        revision,
        cluster,
        rows: rows.clone(),
    })
}

struct Unchanged<'a> {
    config: &'a Path,
    bootstrap: Vec<u8>,
    baseline: Value,
    cut: CatalogCut,
    voter: u16,
}

impl<'a> Unchanged<'a> {
    fn capture(config: &'a Path, voter: u16) -> Result<Self> {
        let baseline = json(&mut operator("quorum-status", config))?;
        assert_eq!(baseline["state"], "active");
        assert_eq!(baseline["generation"], 1);
        assert_eq!(baseline["acks"], 2);
        assert_eq!(baseline["objects"], 1);
        assert_eq!(baseline["actions"], 1);
        assert_eq!(baseline["repairs"], 0);
        assert!(baseline["destination"].is_null());
        Ok(Self {
            config,
            bootstrap: fs::read(config)?,
            baseline,
            cut: cut(voter)?,
            voter,
        })
    }

    async fn expect(
        &self,
        command: &mut Command,
        check_reason: impl FnOnce(&str) -> bool,
    ) -> Result<()> {
        let why = refusal(command).to_lowercase();
        assert!(
            check_reason(&why) && !why.contains("usage:"),
            "{command:?}: {why}"
        );
        self.assert_unchanged(&format!("{command:?}"))?;
        // The process helpers have individual deadlines. Yield between cases
        // so they also obey the outer fixture budget.
        tokio::task::yield_now().await;
        Ok(())
    }

    fn assert_unchanged(&self, observed: &str) -> Result<()> {
        assert_eq!(cut(self.voter)?, self.cut, "{observed} changed etcd");
        assert_eq!(
            json(&mut operator("quorum-status", self.config))?,
            self.baseline,
            "{observed} changed status"
        );
        assert_eq!(
            fs::read(self.config)?,
            self.bootstrap,
            "{observed} rewrote bootstrap"
        );
        Ok(())
    }

    async fn serving_refusals(
        &self,
        root: &TestRoot,
        case: &str,
        (key, value): (&str, &str),
        check_reason: impl Fn(&str) -> bool,
    ) -> Result<()> {
        for verb in ["quorum-router", "quorum-pool"] {
            let addr = listen_address()?;
            let scratch = root.store(&format!("{case}-{verb}"))?.canonicalize()?;
            let identity = path_identity(&scratch);
            let slots = ["worker-0", "worker-1"].map(|slot| scratch.join(slot));
            let pool = verb == "quorum-pool";
            let slot_identities = if pool {
                for slot in &slots {
                    fs::create_dir(slot)?;
                }
                Some(slots.each_ref().map(|slot| path_identity(slot)))
            } else {
                None
            };
            let mut command = operator(verb, self.config);
            command
                .arg(addr.port().to_string())
                .env(SPOOL, &scratch)
                .env(key, value);
            self.expect(&mut command, &check_reason).await?;
            TcpListener::bind(addr).expect("rejected startup left a listener");
            assert_eq!(path_identity(&scratch), identity);
            assert_eq!(scratch.read_dir()?.count(), if pool { 2 } else { 0 });
            File::open(&scratch)?
                .try_lock()
                .expect("rejected startup left root scratch leased");
            if let Some(slot_identities) = slot_identities {
                assert_released(&slots, slot_identities);
            }
        }
        Ok(())
    }

    async fn scratch_required(&self, command: &mut Command) -> Result<()> {
        self.expect(command, |why| {
            why.contains("copy workers require forge_cluster_spool_dir")
        })
        .await
    }

    async fn maintenance_refusal(&self, command: &mut Command) -> Result<()> {
        self.expect(command, |why| {
            why.contains("large catalogs support append, owner recovery and inspection only")
        })
        .await
    }
}

fn owner_command(root: &TestRoot, path: &Path, port: u16) -> Command {
    let mut command = root.owner(path, port);
    command
        .env("FORGE_LARGE_BLOBS", "1")
        .env("FORGE_LARGE_INVENTORY", "1");
    command
}

async fn capabilities(owner: &Service) -> Result<tonic::Response<api::ServerCapabilities>> {
    let channel = connect(owner.ready.address).await?;
    Ok(timeout(
        CALL,
        api::capabilities_client::CapabilitiesClient::new(channel)
            .max_decoding_message_size(4096)
            .get_capabilities(api::GetCapabilitiesRequest::default()),
    )
    .await??)
}

async fn pin(owner: &Service) -> Result<String> {
    let reply = capabilities(owner).await?;
    assert!(!reply.metadata().contains_key(STANDARD_PIN));
    let values = reply.metadata().get_all(LARGE_PIN);
    let mut pins = values.iter();
    let pin = pins.next().expect("typed-profile discovery pin").to_str()?;
    assert!(pins.next().is_none());
    assert!(
        pin.len() == 64
            && pin
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    );
    Ok(pin.to_owned())
}

fn with_verify_on_reopen(root: &TestRoot, path: &Path, port: u16) -> Command {
    let mut command = owner_command(root, path, port);
    command
        .env("FORGE_REQUIRE_EXISTING_STORE", "1")
        .env(VERIFY, "1");
    command
}

fn listen_address() -> Result<SocketAddrV4> {
    let SocketAddr::V4(addr) = reserve().local_addr()? else {
        unreachable!()
    };
    Ok(addr)
}

fn volume_digest(directory: &Path) -> Result<[[u8; 32]; 2]> {
    let mut result = [[0; 32]; 2];
    for (digest, name) in result.iter_mut().zip(VOLUME_FILES) {
        let mut data = Vec::new();
        File::open(directory.join(name))?
            .take((16 << 20) + 1)
            .read_to_end(&mut data)?;
        assert!(
            !data.is_empty() && data.len() <= 16 << 20,
            "volume witness exceeds bound"
        );
        *digest = Sha256::digest(&data).into();
    }
    Ok(result)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires trusted local etcd and etcdctl on Linux"]
async fn invalid_transitions_preserve_large_catalog_and_scratch() -> Result<()> {
    timeout(Duration::from_secs(180), exercise()).await?
}

async fn exercise() -> Result<()> {
    let root = TestRoot::new()?;
    let (endpoints, voters) = voters(&root).await;
    let paths: [PathBuf; 6] = std::array::from_fn(|i| root.store(&format!("owner-{i}")).unwrap());
    // Only the last enrolled slot omits the verifier. Owners on either
    // side of a prospective append use the compatible profile.
    let mut owners: [Service; 6] = std::array::from_fn(|slot| {
        let mut command = owner_command(&root, &paths[slot], 0);
        if slot != 2 {
            command.env(VERIFY, "1");
        }
        root.start(command, START).expect("large owner ready")
    });
    let ports = owners.each_ref().map(|owner| owner.ready.address.port());
    let initial = triple([ports[0], ports[1], ports[2]]);
    let target = triple([ports[3], ports[4], ports[5]]);
    let config = root.path().join("large.conf");
    let init = process::output(
        operator("quorum-init-large", &config).args([triple(endpoints), initial]),
        START,
        CAPTURE,
    )?;
    assert!(
        init.status.success(),
        "enroll valid large catalog: {init:?}"
    );
    let old_pin = pin(&owners[0]).await?;
    let candidate_pin = pin(&owners[3]).await?;
    assert_ne!(old_pin, candidate_pin);
    let old_port = ports[0].to_string();

    let addr = listen_address()?;
    let scratch = root.store("pool-spool")?.canonicalize()?;
    let slots = ["worker-0", "worker-1"].map(|slot| scratch.join(slot));
    for slot in &slots {
        fs::create_dir(slot)?;
    }
    let slot_identities = slots.each_ref().map(|slot| path_identity(slot));
    let pool = LivePool::launch(
        root.path(),
        pool_command(&config, addr).env(SPOOL, &scratch),
        addr,
    )
    .await;
    let channel = connect(addr).await?;
    let item = Item::new(97);
    pool_wire::seed(&channel, &item).await?;
    pool_wire::verify(&channel, &item).await?;
    // Seed a physically present but unreceipted sweep target on one owner.
    // It must survive the refused maintenance and strict owner reopen.
    let orphan = rpc::Blob::new(b"unreceipted sweep target on original volume".to_vec());
    rpc::Client::connect(&owners[0])
        .await?
        .put(&[&orphan])
        .await?;

    let proof = Unchanged::capture(&config, endpoints[0])?;
    let rev = proof.baseline["revision"]
        .as_i64()
        .expect("current config revision")
        .to_string();
    let page = json(operator("quorum-inventory", &config).args(["receipts", "1", "-"]))?;
    assert_eq!(page["entries"][0]["sha256"], item.digest.hash);
    let created = page["entries"][0]["mod_revision"]
        .as_str()
        .expect("seed creation revision");
    let size = item.digest.size_bytes.to_string();

    // The disjoint triple is valid. The coordinator needs scratch before
    // claiming a worker, even when no prepare exists. Without a worker,
    // stale attempts cannot take over or cancel a placement.
    for verb in ["quorum-grow", "quorum-resume"] {
        let mut command = operator(verb, &config);
        command.args(["1", "1", &target]);
        if verb == "quorum-resume" {
            command.arg(&rev);
        }
        proof.scratch_required(&mut command).await?;
    }
    proof
        .expect(
            operator("quorum-prepare", &config).args(["2", "1", &target]),
            |why| why.contains("expected generation differs from the published placement"),
        )
        .await?;
    proof
        .expect(
            operator("quorum-abort", &config).args(["1", "1", &target, &rev]),
            |why| why.contains("abort does not match the prepared placement revision"),
        )
        .await?;
    let coordinator = root.store("coordinator")?.canonicalize()?;
    proof
        .expect(
            operator("quorum-resume", &config)
                .env(SPOOL, &coordinator)
                .args(["1", "1", &target, &rev]),
            |why| why.contains("resume does not match a prepared append"),
        )
        .await?;
    assert!(coordinator.read_dir()?.next().is_none());
    File::open(&coordinator)?.try_lock()?;
    proof
        .scratch_required(operator("quorum-replace", &config).args([
            "1",
            &old_port,
            &old_pin,
            &candidate_pin,
        ]))
        .await?;
    proof
        .scratch_required(operator("quorum-rebuild", &config).args([
            "1",
            &old_port,
            &candidate_pin,
            &rev,
        ]))
        .await?;

    for verb in ["enable", "mark", "retire", "cancel", "candidates", "plan"] {
        let mut command = service("quorum-turnover");
        command.env("FORGE_MIRROR_ACKS", "2").arg(verb).arg(&config);
        if matches!(verb, "candidates" | "plan") {
            command.arg("1");
        } else {
            command.args(["1", &rev]);
        }
        if verb == "mark" {
            command.args([&item.digest.hash, &size, created]);
        }
        proof.maintenance_refusal(&mut command).await?;
    }

    proof
        .serving_refusals(&root, "ack-mismatch", ("FORGE_MIRROR_ACKS", "3"), |why| {
            why.contains("forge_mirror_acks")
        })
        .await?;

    // The last slot advertises its enrolled pin and serves the exact blob.
    // Only Verify is absent. Startup must inspect the whole roster.
    let missing_pin = pin(&owners[2]).await?;
    let reader = connect(owners[2].ready.address).await?;
    pool_wire::cas(&reader, &item).await?;
    let mut request = tonic::Request::new(Entry {
        digest: Sha256::digest([]).to_vec(),
        size: 0,
    });
    request
        .metadata_mut()
        .insert(STANDARD_PIN, format!("large-v1.{missing_pin}").parse()?);
    rpc::expect_code(
        timeout(CALL, ContentVerifierClient::new(reader).verify(request)).await?,
        tonic::Code::Unimplemented,
    )?;
    proof
        .serving_refusals(&root, "no-verifier", (VERIFY, "1"), |why| {
            why.contains("unimplemented")
        })
        .await?;

    // Serving opt-in does not enable in-place verification on large copy
    // commands. Supply valid scratch and an eligible, disjoint target.
    proof
        .expect(
            operator("quorum-grow", &config)
                .env(VERIFY, "1")
                .env(SPOOL, &coordinator)
                .args(["1", "1", &target]),
            |why| why.contains("forge_local_verify"),
        )
        .await?;
    assert!(coordinator.read_dir()?.next().is_none());
    File::open(&coordinator)?.try_lock()?;

    pool_wire::verify(&channel, &item).await?;
    drop(channel);
    pool.process.stop().await;
    drop(pool);
    assert_released(&slots, slot_identities);

    // Supply a stopped, real pinned directory. A running-volume lock must
    // never be the reason these commands refuse.
    assert!(owners[0].terminate(START)?.status.success());
    let volume_before = volume_digest(&paths[0])?;
    let entries_before = paths[0].read_dir()?.count();
    for verb in ["preview", "apply"] {
        proof
            .maintenance_refusal(
                service("quorum-reclaim")
                    .env("FORGE_MIRROR_ACKS", "2")
                    .arg(verb)
                    .arg(&config)
                    .args(["1", &old_port, &old_pin, "1", "1", "-"])
                    .arg(&paths[0]),
            )
            .await?;
        assert_eq!(volume_digest(&paths[0])?, volume_before);
        assert_eq!(paths[0].read_dir()?.count(), entries_before);
    }
    proof
        .maintenance_refusal(
            operator("quorum-sweep", &config)
                .args(["1", &rev, &old_port])
                .arg(&paths[0])
                .args([&orphan.digest.hash, &orphan.digest.size_bytes.to_string()]),
        )
        .await?;
    assert_eq!(volume_digest(&paths[0])?, volume_before);
    assert_eq!(paths[0].read_dir()?.count(), entries_before);

    // Restore verifier support on the same last-slot volume before isolating
    // the wrong-profile case. A standard owner can respond at the old address
    // and offer Verify, but its identity does not authorize a large slot.
    assert!(owners[2].terminate(START)?.status.success());
    owners[2] = root.start(with_verify_on_reopen(&root, &paths[2], ports[2]), START)?;
    assert_eq!(pin(&owners[2]).await?, missing_pin);
    let wrong_store = root.store("standard-in-large-slot")?;
    let mut wrong_command = root.owner(&wrong_store, ports[0]);
    wrong_command.env(VERIFY, "1");
    let mut wrong = root.start(wrong_command, START)?;
    let reply = capabilities(&wrong).await?;
    assert!(reply.metadata().contains_key(STANDARD_PIN));
    assert!(!reply.metadata().contains_key(LARGE_PIN));
    proof
        .serving_refusals(&root, "wrong-profile", (VERIFY, "1"), |why| {
            why.contains("wrong storage member")
        })
        .await?;
    assert!(wrong.terminate(START)?.status.success());
    assert_eq!(volume_digest(&paths[0])?, volume_before);

    // With the incompatible process gone, one disconnected slot is allowed.
    // The remaining pinned owners must still serve the published action.
    let opted_in_scratch = root.store("opted-in-router")?.canonicalize()?;
    let mut opted_in = operator("quorum-router", &config);
    opted_in
        .arg("0")
        .env(SPOOL, &opted_in_scratch)
        .env(VERIFY, "1");
    let mut router = root.start(opted_in, START)?;
    pool_wire::verify(&connect(router.ready.address).await?, &item).await?;
    assert!(router.terminate(START)?.status.success());
    assert!(opted_in_scratch.read_dir()?.next().is_none());
    File::open(&opted_in_scratch)?.try_lock()?;
    proof.assert_unchanged("opted-in reopen with one disconnected owner")?;

    let resumed = root.start(with_verify_on_reopen(&root, &paths[0], ports[0]), START)?;
    assert_eq!(pin(&resumed).await?, old_pin);
    pool_wire::cas(&connect(resumed.ready.address).await?, &item).await?;
    rpc::Client::connect(&resumed)
        .await?
        .verify(&[&orphan], &[])
        .await?;
    owners[0] = resumed;

    for mut owner in owners {
        assert!(owner.terminate(START)?.status.success());
    }
    for voter in voters {
        voter.kill().await;
    }
    Ok(())
}
