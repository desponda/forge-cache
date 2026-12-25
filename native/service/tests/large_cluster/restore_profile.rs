//! An ordinary placement file cannot restore an authority from the large profile.

use super::*;
use sha2::Digest as _;
use std::process::Command;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn standard_current_refuses_large_authority_with_restored_standard_manifest() {
    let root = TestRoot::new().unwrap();
    let authority = root.store("authority").unwrap();
    let spool = root.store("scratch").unwrap().canonicalize().unwrap();
    let owners: [Service; 3] = std::array::from_fn(|slot| {
        let dir = root.store(&format!("owner-{slot}")).unwrap();
        owner(&root, &dir, 0, 32 << 20, false)
    });
    let ports = owners.each_ref().map(|owner| owner.ready.address.port());
    let large = router(&root, &authority, &spool, 0, ports, false);
    let channel = connect(large.ready.address).await;
    check_router_limit(channel.clone()).await;

    let size = 37;
    let digest = large_digest(size);
    let blob = format!("blobs/{}/{}", digest.hash, digest.size_bytes);
    let upload = format!("uploads/mixed-restore/{blob}");
    let mut client = Streams::new(channel);
    let reply = client
        .write(request(upload_frames(upload.clone(), size), None))
        .await
        .expect("seed through the large authority");
    assert_eq!(reply.into_inner().committed_size, digest.size_bytes);
    drop(client);
    stop(large);

    // Use the canonical standard v1 manifest and checksum for the exact
    // ordered base ports. Leave the large membership and action DB intact.
    let placement = authority.join("placement.v1");
    let members = authority.join("members.v1");
    let original = fs::read(&placement).unwrap();
    let pinned = fs::read(&members).unwrap();
    let [a, b, c] = ports;
    let body = format!("forge-static-v1\n[[{a},{b},{c}]]\n");
    let standard = format!("{body}{:x}\n", Sha256::digest(body.as_bytes()));
    assert_ne!(original.as_slice(), standard.as_bytes());
    fs::write(&placement, standard.as_bytes()).unwrap();

    let mut current = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    current
        .env_clear()
        .env("FORGE_REQUIRE_EXISTING_STORE", "1")
        .env("FORGE_MIRROR_ACKS", "3")
        .arg("cluster-current")
        .arg(&authority)
        .arg("0");
    let error = match root.start(current, START) {
        Err(error) => error,
        Ok(ready) => {
            stop(ready);
            panic!(
                "standard cluster-current reached readiness with large membership and action DB"
            );
        }
    };
    assert!(error.cleanup_error.is_none(), "{error}");
    let exit = error
        .exit
        .expect("mixed restore must exit before readiness");
    assert_eq!(exit.status.code(), Some(1), "{exit:?}");
    assert!(
        exit.stdout.is_empty(),
        "mixed restore announced readiness: {exit:?}"
    );
    assert!(
        ["profile", "membership", "placement"]
            .into_iter()
            .any(|word| exit.stderr.contains(word)),
        "expected a durable layout or profile refusal: {exit:?}"
    );
    assert_eq!(fs::read(&placement).unwrap(), standard.as_bytes());
    assert_eq!(fs::read(&members).unwrap(), pinned);

    fs::write(&placement, &original).unwrap();
    let large = router(&root, &authority, &spool, 0, ports, true);
    let channel = connect(large.ready.address).await;
    check_router_limit(channel.clone()).await;
    let mut client = Streams::new(channel);
    check_status(&mut client, None, &upload, Some(digest.size_bytes)).await;
    read_exact(&mut client, None, &blob, 0, 0, size).await;
    drop(client);
    stop(large);
    assert_eq!(fs::read(&placement).unwrap(), original);
    assert_eq!(fs::read(&members).unwrap(), pinned);
    assert_empty_spool(&spool);
    owners.into_iter().for_each(stop);
}
