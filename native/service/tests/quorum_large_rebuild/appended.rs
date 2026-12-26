use super::*;

const SLOT: usize = 4;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires Linux, three local voters, and FORGE_TEST_QUORUM_LARGE_REBUILD=1"]
async fn replaces_appended_owner_at_its_original_port() -> Result<()> {
    assert_eq!(
        std::env::var("FORGE_TEST_QUORUM_LARGE_REBUILD").as_deref(),
        Ok("1")
    );
    timeout(TRIAL, exercise()).await?
}

fn active(config: &Path, groups: [[u16; 3]; 2], generation: u64) -> Result<i64> {
    let report: Value = serde_json::from_slice(&run(service("quorum-status").arg(config), START)?)?;
    assert_eq!(report["state"], "active", "{report}");
    assert_eq!(report["generation"], generation, "{report}");
    assert_eq!(report["groups"], json!(groups), "{report}");
    for (name, expected) in [
        ("objects", 2),
        ("actions", 1),
        ("acks", 2),
        ("repairs", 0),
        ("aborts", 0),
    ] {
        assert_eq!(report[name], expected, "{report}");
    }
    assert!(report.get("rebuilding_slot").is_none(), "{report}");
    assert!(report["worker_revision"].is_null(), "{report}");
    Ok(revision(&report, "revision"))
}

async fn exercise() -> Result<()> {
    let root = TestRoot::new()?;
    let space = rustix::fs::statvfs(root.path())?;
    assert!(space.f_bavail.saturating_mul(space.f_frsize) >= 1 << 30);
    let voters = Voters::start(&root).await?;
    let mut owners = Vec::with_capacity(6);
    let mut pins = Vec::with_capacity(6);
    let mut volumes = Vec::with_capacity(6);
    for slot in 0..6 {
        let dir = root.store(&format!("owner-{slot}"))?;
        let member = root.start(owner(&root, &dir, 0, false), START)?;
        let pin = owner_pin(connect(member.ready.address).await, None).await;
        assert!(!pins.contains(&pin));
        owners.push(member);
        pins.push(pin);
        volumes.push(dir);
    }
    let groups = std::array::from_fn(|group| {
        std::array::from_fn(|slot| owners[group * 3 + slot].ready.address.port())
    });
    let config = root.path().join("quorum.conf");
    assert!(
        run(
            service("quorum-init-large")
                .arg(&config)
                .args([voters.ports(), triple(groups[0])]),
            START
        )?
        .is_empty()
    );
    let bootstrap = fs::read(&config)?;
    assert!((1..=MAX_CONFIG).contains(&bootstrap.len()));
    let spool_a = root.store("router-a")?.canonicalize()?;
    let spool_b = root.store("router-b")?.canonicalize()?;
    let coordinator = root.store("coordinator")?.canonicalize()?;
    let first = root.start(router(&config, &spool_a, 0), START)?;
    let second = root.start(router(&config, &spool_b, 0), START)?;
    let a = connect(first.ready.address).await;
    let b = connect(second.ready.address).await;

    let file = Blob::new(2, SIZE);
    let sidecar = Blob::new(12, 101);
    let placement = placement_oracle::Placement::initial(1)?.append(1)?;
    assert_eq!(
        (placement.route(&file.key), placement.route(&sidecar.key)),
        (1, 0)
    );
    let action_key = Blob::new(83, 43);
    let key = checks::digest(&action_key);
    let action = checks::action(&file, &sidecar);
    for blob in [&file, &sidecar] {
        write(&mut client(a.clone()), blob).await;
    }
    checks::publish(a.clone(), &key, &action).await;
    checks::hit(b.clone(), &key, &action).await;
    let seed = Cut::read(&voters)?;
    seed.check(&[&file, &sidecar], None, &[&action_key], &bootstrap)?;

    let expanded = run(
        service("quorum-grow")
            .arg(&config)
            .args(["1", "1", &triple(groups[1])])
            .env("FORGE_CLUSTER_SPOOL_DIR", &coordinator),
        Duration::from_secs(65),
    )?;
    assert_eq!(
        String::from_utf8(expanded)?.trim(),
        format!(
            "state=active generation=2 covered=2 scanned=2 moving=1 logical_bytes={}",
            file.size
        )
    );
    let expanded_revision = active(&config, groups, 2)?;
    let expanded_cut = Cut::read(&voters)?;
    let retired_pin = pins[SLOT].clone();
    let port = groups[1][1];
    let retired_store = root.path().join("retired-appended");
    let lost = owners.remove(SLOT);
    assert_eq!(lost.ready.address.port(), port);
    let channel = connect(lost.ready.address).await;
    checks::owner_inventory(channel.clone(), &retired_pin, Some(&file)).await;
    read(&mut client(channel), Some(&retired_pin), &file).await;
    stop(lost).await?;
    fs::rename(&volumes[SLOT], &retired_store)?;
    refused_start(&root, owner(&root, &volumes[SLOT], port, true));
    assert!(!volumes[SLOT].try_exists()?);

    read(&mut client(b.clone()), None, &file).await;
    checks::hit(b.clone(), &key, &action).await;
    let dir = root.store("candidate")?;
    let candidate = root.start(owner(&root, &dir, port, false), START)?;
    let channel = connect(candidate.ready.address).await;
    let new_pin = owner_pin(channel.clone(), None).await;
    assert!(!pins.contains(&new_pin));
    checks::owner_inventory(channel, &new_pin, None).await;
    let replace = |generation: &str, old: &Pin, new: &Pin| -> Result<Command> {
        let mut command = service("quorum-replace");
        command
            .arg(&config)
            .args([generation, &port.to_string(), old.to_str()?, new.to_str()?])
            .env("FORGE_CLUSTER_SPOOL_DIR", &coordinator);
        Ok(command)
    };
    let rebuilt = run(
        &mut replace("2", &retired_pin, &new_pin)?,
        Duration::from_secs(65),
    )?;
    assert_eq!(
        String::from_utf8(rebuilt)?.trim(),
        format!(
            "state=active generation=3 covered=2 scanned=2 verified=1 logical_bytes={}",
            file.size
        )
    );
    assert!(active(&config, groups, 3)? > expanded_revision);
    let complete = Cut::read(&voters)?;
    for blob in [&file, &sidecar] {
        assert_eq!(expanded_cut.receipt(blob), seed.receipt(blob));
        assert_eq!(complete.receipt(blob), seed.receipt(blob));
    }
    assert_eq!(expanded_cut.action(&action_key), seed.action(&action_key));
    assert_eq!(complete.action(&action_key), seed.action(&action_key));
    checks::hit(a.clone(), &key, &action).await;
    read(&mut client(b.clone()), None, &file).await;

    drop(b);
    let cold_port = second.ready.address.port();
    stop(second).await?;
    stop(candidate).await?;
    let retired = root.start(owner(&root, &retired_store, port, true), START)?;
    let stale = connect(retired.ready.address).await;
    owner_pin(stale.clone(), Some(&retired_pin)).await;
    verify_stale_rejection(stale, &new_pin).await?;
    let refusal = refused_without_change(
        &mut replace("3", &new_pin, &retired_pin)?,
        &voters,
        &complete,
    )?;
    assert!(
        refusal.contains("catalog route reuses a member pin"),
        "{refusal}"
    );
    let refusal = refused_start(&root, router(&config, &spool_b, cold_port));
    assert!(refusal.contains("large catalog owner"), "{refusal}");
    stop(retired).await?;

    let candidate = root.start(owner(&root, &dir, port, true), START)?;
    owners.insert(SLOT, candidate);
    pins[SLOT] = new_pin;
    let cold = root.start(router(&config, &spool_b, cold_port), START)?;
    let c = connect(cold.ready.address).await;
    checks::hit(c.clone(), &key, &action).await;
    for blob in [&file, &sidecar] {
        read(&mut client(c.clone()), None, blob).await;
    }
    for (slot, (member, pin)) in owners.iter().zip(&pins).enumerate() {
        let channel = connect(member.ready.address).await;
        owner_pin(channel.clone(), Some(pin)).await;
        let expected = if slot < 3 { &sidecar } else { &file };
        if slot >= 3 {
            checks::owner_inventory(channel.clone(), pin, Some(expected)).await;
        }
        read(&mut client(channel), Some(pin), expected).await;
    }
    // The original owners still have historical copies of the moved file.
    // Isolate the installed group after cold startup to force routed proof.
    for source in owners.drain(..3) {
        stop(source).await?;
    }
    read(&mut client(c.clone()), None, &file).await;
    assert_eq!(Cut::read(&voters)?, complete);
    assert_eq!(fs::read(&config)?, bootstrap);

    drop((a, c));
    stop(cold).await?;
    stop(first).await?;
    for member in owners {
        stop(member).await?;
    }
    voters.stop().await;
    Ok(())
}

// Exercise admission against the actual retired volume still listening at
// the selected port. A valid write under the current pin must leave it empty
// for this digest and must never return a committed size.
async fn verify_stale_rejection(channel: tonic::transport::Channel, new_pin: &Pin) -> Result<()> {
    use api::{GetCapabilitiesRequest, capabilities_client::CapabilitiesClient};
    use sha2::{Digest, Sha256};
    use tonic::{Code, Request};
    use wire::google::bytestream::{QueryWriteStatusRequest, WriteRequest};

    let pin: Pin = format!("large-v1.{}", new_pin.to_str()?).parse()?;
    let mut probe = Request::new(GetCapabilitiesRequest::default());
    probe.set_timeout(RPC);
    probe
        .metadata_mut()
        .insert("x-forge-static-replica-v1", pin.clone());
    let error = CapabilitiesClient::new(channel.clone())
        .get_capabilities(probe)
        .await
        .expect_err("retired store accepted the current pin");
    assert_eq!(error.code(), Code::Unavailable);
    assert_eq!(error.message(), "wrong storage member");

    let bytes = b"must not appear on retired disk";
    let hash = format::hex(Sha256::digest(bytes).into());
    let name = format!("uploads/retired-proof/blobs/{hash}/{}", bytes.len());
    let mut direct = client(channel);
    let mut write = Request::new(tokio_stream::iter([WriteRequest {
        resource_name: name.clone(),
        write_offset: 0,
        finish_write: true,
        data: bytes.to_vec(),
    }]));
    write.set_timeout(RPC);
    write
        .metadata_mut()
        .insert("x-forge-static-replica-v1", pin);
    let error = direct
        .write(write)
        .await
        .expect_err("retired store acknowledged a write");
    assert_eq!(error.code(), Code::Unavailable);
    assert_eq!(error.message(), "wrong storage member");
    let mut query = Request::new(QueryWriteStatusRequest {
        resource_name: name,
    });
    query.set_timeout(RPC);
    let missing = direct
        .query_write_status(query)
        .await
        .expect_err("retired store wrote the blob");
    assert_eq!(missing.code(), Code::NotFound);
    Ok(())
}
