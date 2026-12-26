//! Opt-in real-voter test for pin-based locality on shared-large ByteStream.
//! Set FORGE_TEST_ETCD and FORGE_TEST_ETCDCTL to trusted absolute paths.
//!
//! ```sh
//! cargo test --locked --offline -j 1 --manifest-path native/service/Cargo.toml \
//!   --test quorum_pool -- --ignored --test-threads=1 nearby_large::
//! ```
use super::{
    CALL, CAPTURE, RPC, Result, SIZE, SPOOL, START, Service, TestRoot, Value, api, blob_path,
    catalog, check_receipt, connect, counter, fs, metrics, owner, process, read, stream_reads,
    timeout, triple, upload, voters,
};
use std::{io::ErrorKind, path::Path, time::Duration};
use tokio::net::TcpStream;

const NEAR: usize = 2;
const HINT: &str = "FORGE_NEAR_OWNER_IDS";

fn hinted_router(root: &TestRoot, config: &Path, spool: &Path, nearby: &str) -> Result<Service> {
    let mut command = catalog("quorum-router", config);
    command
        .arg("0")
        .env(SPOOL, spool)
        .env("FORGE_INVENTORY_PORT", "0")
        .env(HINT, nearby);
    Ok(root.start(command, START)?)
}

async fn large_pin(owner: &Service) -> Result<String> {
    let channel = connect(owner.ready.address).await?;
    let response = timeout(
        CALL,
        api::capabilities_client::CapabilitiesClient::new(channel)
            .max_decoding_message_size(4096)
            .get_capabilities(api::GetCapabilitiesRequest::default()),
    )
    .await??;
    assert!(
        !response
            .metadata()
            .contains_key("x-forge-static-replica-v1")
    );
    let values = response.metadata().get_all("x-forge-large-replica-v1");
    let mut pins = values.iter();
    let pin = pins.next().expect("one large owner identity").to_str()?;
    assert!(pins.next().is_none());
    assert!(
        pin.len() == 64
            && pin
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            && pin.bytes().any(|b| b != b'0')
    );
    Ok(pin.to_owned())
}

async fn attempts(router: &Service) -> Result<[u64; 3]> {
    let text = metrics(router).await?;
    let mut counts = [0; 3];
    for (peer, count) in counts.iter_mut().enumerate() {
        *count = counter(
            &text,
            &format!(r#"forge_mirror_read_attempts_total{{group="0",peer="{peer}"}} "#),
        )?;
    }
    Ok(counts)
}

fn delta<const N: usize>(before: [u64; N], after: [u64; N]) -> [u64; N] {
    std::array::from_fn(|index| after[index].checked_sub(before[index]).unwrap())
}

fn catalog_status(config: &Path) -> Result<Value> {
    let report = process::output(&mut catalog("quorum-status", config), START, CAPTURE)?;
    assert!(report.status.success(), "{report:?}");
    Ok(serde_json::from_slice(&report.stdout)?)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires trusted local etcd and etcdctl on Linux and 768 MiB of disposable TMPDIR space"]
async fn shared_large_reads_prefer_the_pin_and_fall_back_without_transferring_the_hint()
-> Result<()> {
    timeout(Duration::from_secs(180), exercise()).await?
}

async fn exercise() -> Result<()> {
    let root = TestRoot::new()?;
    let space = rustix::fs::statvfs(root.path())?;
    assert!(space.f_bavail.saturating_mul(space.f_frsize) >= 768 << 20);
    let (endpoints, voters) = voters(&root).await;
    let mut owners = [
        owner(&root, &root.store("owner-0")?, 0, false)?,
        owner(&root, &root.store("owner-1")?, 0, false)?,
        owner(&root, &root.store("owner-2")?, 0, false)?,
    ];
    let ports = owners.each_ref().map(|owner| owner.ready.address.port());
    let original_pin = large_pin(&owners[NEAR]).await?;
    let config = root.path().join("large.conf");
    let initialized = process::output(
        catalog("quorum-init-large", &config).args([triple(endpoints), triple(ports)]),
        START,
        CAPTURE,
    )?;
    assert!(
        initialized.status.success() && initialized.stdout.is_empty(),
        "{initialized:?}"
    );
    let bootstrap = fs::read(&config)?;

    let spool = root.store("router-spool")?.canonicalize()?;
    let mut router = hinted_router(&root, &config, &spool, &original_pin)?;
    let blob = blob_path();
    upload(router.ready.address, &blob).await?;
    check_receipt(&config, &blob)?;
    let admitted = catalog_status(&config)?;
    assert_eq!(admitted["generation"], 1);
    assert_eq!(admitted["acks"], 2);
    assert_eq!(admitted["objects"], 1);
    assert_eq!(admitted["repairs"], 0);

    // Two exact reads rule out an accidental match on the first round of
    // the default rotation. Check both the attempted and actual owner RPCs.
    let before = stream_reads(owners.each_ref()).await?;
    let before_attempts = attempts(&router).await?;
    for _ in 0..2 {
        read(router.ready.address, &blob).await?;
    }
    assert_eq!(
        delta(before, stream_reads(owners.each_ref()).await?),
        [0, 0, 2]
    );
    assert_eq!(delta(before_attempts, attempts(&router).await?), [0, 0, 2]);

    let near_address = owners[NEAR].ready.address;
    assert!(owners[NEAR].terminate(START)?.status.success());
    assert_eq!(
        timeout(CALL, TcpStream::connect(near_address))
            .await?
            .expect_err("stopped owner still accepts connections")
            .kind(),
        ErrorKind::ConnectionRefused
    );
    let survivors = [&owners[0], &owners[1]];
    let before = stream_reads(survivors).await?;
    read(router.ready.address, &blob).await?;
    let fallback = delta(before, stream_reads(survivors).await?);
    assert!(
        matches!(fallback, [1, 0] | [0, 1]),
        "fallback owner reads: {fallback:?}"
    );
    assert_eq!(
        catalog_status(&config)?,
        admitted,
        "fallback changed catalog state"
    );
    assert!(router.terminate(START)?.status.success());

    // Rebuild one fresh volume at the retired member's exact address,
    // without changing the durable bootstrap or the router's hint string.
    let candidate = owner(&root, &root.store("replacement-2")?, ports[NEAR], false)?;
    assert_eq!(candidate.ready.address, near_address);
    let candidate_pin = large_pin(&candidate).await?;
    assert_ne!(candidate_pin, original_pin);
    let copy = root.store("copy-spool")?.canonicalize()?;
    let replaced = process::output(
        catalog("quorum-replace", &config).env(SPOOL, &copy).args([
            "1",
            &ports[NEAR].to_string(),
            &original_pin,
            &candidate_pin,
        ]),
        RPC,
        CAPTURE,
    )?;
    assert!(replaced.status.success(), "{replaced:?}");
    assert_eq!(
        String::from_utf8(replaced.stdout)?,
        format!("state=active generation=2 covered=1 scanned=1 verified=1 logical_bytes={SIZE}\n")
    );
    assert_eq!(fs::read(&config)?, bootstrap);
    assert!(copy.read_dir()?.next().is_none());
    owners[NEAR] = candidate;

    // Observe the current pins on a cold router so the retired peer's
    // transient health rank cannot account for the new owner's placement.
    let mut router = hinted_router(&root, &config, &spool, &original_pin)?;
    let before = stream_reads(owners.each_ref()).await?;
    let before_attempts = attempts(&router).await?;
    for _ in 0..3 {
        read(router.ready.address, &blob).await?;
    }
    assert_eq!(
        delta(before, stream_reads(owners.each_ref()).await?),
        [1, 1, 1]
    );
    assert_eq!(delta(before_attempts, attempts(&router).await?), [1, 1, 1]);
    let status = catalog_status(&config)?;
    assert_eq!(status["generation"], 2);
    assert_eq!(status["groups"], serde_json::json!([ports]));
    assert_eq!(status["objects"], 1);
    assert_eq!(status["repairs"], 0);

    assert!(router.terminate(START)?.status.success());
    assert!(spool.read_dir()?.next().is_none());
    for mut owner in owners {
        assert!(owner.terminate(START)?.status.success());
    }
    for voter in voters {
        voter.kill().await;
    }
    Ok(())
}
