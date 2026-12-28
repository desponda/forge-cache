//! Local Cycle route evidence through a single loopback namespace.
use super::*;
use expand::enrollment::{
    Link,
    core::{Counts, Epoch, Error, Mapping, Owner, Scope, Step},
    parse_digest, parse_member,
};
use std::{os::unix::fs::MetadataExt, process::Command};
use tonic::{Request, transport::Endpoint};
use wire::{
    build::bazel::remote::execution::v2::{
        capabilities_client::CapabilitiesClient,
        content_addressable_storage_client::ContentAddressableStorageClient,
    },
    forge::migration::v1::{CapacityRequest, CapacityResponse, migration_client::MigrationClient},
};

const PIN_HEADER: &str = "x-forge-static-replica-v1";
const PROFILE: &str = "x-forge-cycle-replica-v1";
const INVENTORY: &str = "x-forge-large-inventory-v1";

fn limits() -> Command {
    let mut cli = command();
    cli.env("FORGE_MAX_OBJECTS", "64")
        .env("FORGE_MAX_BYTES", (16 << 20).to_string())
        .env("FORGE_MAX_PARTS", "1024");
    cli
}

fn uid(n: usize) -> String {
    format!("10000000-0000-0000-0000-{n:012x}")
}

fn direct(verb: &str, control: &Path, media: &Path, pod: &str) -> Command {
    let mut cli = limits();
    cli.arg(format!("pod-cycle-direct-{verb}"))
        .arg(control)
        .arg(media)
        .arg(pod);
    cli
}

fn disk(media: &Path) -> [u8; 16] {
    let info = fs::symlink_metadata(media).unwrap();
    assert!(info.is_dir());
    let mut id = [0; 16];
    id[..8].copy_from_slice(&info.dev().to_be_bytes());
    id[8..].copy_from_slice(&info.ino().to_be_bytes());
    id
}

fn channel(service: &Service) -> tonic::transport::Channel {
    Endpoint::from_shared(format!("http://{}", service.ready.address))
        .unwrap()
        .connect_timeout(RPC)
        .timeout(RPC)
        .connect_lazy()
}

fn pinned<T>(pin: &str, body: T) -> Request<T> {
    let mut request = Request::new(body);
    request.set_timeout(RPC);
    request
        .metadata_mut()
        .insert(PIN_HEADER, format!("cycle-v1.{pin}").parse().unwrap());
    request
}

async fn capacity(service: &Service, pin: &str) -> Result<CapacityResponse, tonic::Status> {
    let mut request = pinned(pin, CapacityRequest::default());
    request
        .metadata_mut()
        .insert(INVENTORY, "1".parse().unwrap());
    let response = MigrationClient::new(channel(service))
        .get_capacity(request)
        .await?;
    let ids = response.metadata().get_all(PIN_HEADER);
    let mut ids = ids.iter();
    assert_eq!(
        ids.next().unwrap().as_encoded_bytes(),
        format!("cycle-v1.{pin}").as_bytes()
    );
    assert!(ids.next().is_none());
    assert_eq!(
        response
            .metadata()
            .get(INVENTORY)
            .unwrap()
            .as_encoded_bytes(),
        b"1"
    );
    Ok(response.into_inner())
}

async fn observed(service: &Service, expected_pin: &str, empty: bool) -> [u8; 32] {
    let response = CapabilitiesClient::new(channel(service))
        .get_capabilities(api::GetCapabilitiesRequest::default())
        .await
        .unwrap();
    let values = response.metadata().get_all(PROFILE);
    let mut values = values.iter();
    let raw = values.next().unwrap().to_str().unwrap();
    assert_eq!(raw, expected_pin);
    assert!(values.next().is_none());
    for other in [
        PIN_HEADER,
        "x-forge-large-replica-v1",
        "x-forge-disposable-replica-v1",
    ] {
        assert!(!response.metadata().contains_key(other));
    }
    let caps = response.get_ref().cache_capabilities.as_ref().unwrap();
    assert_eq!(caps.max_cas_blob_size_bytes, 128 << 20);
    assert!(caps.digest_functions.contains(&1));
    let sample = capacity(service, raw).await.unwrap();
    assert!(sample.segment_writable);
    if empty {
        assert_eq!(
            (
                sample.committed_end_bytes,
                sample.reserved_tail_bytes,
                sample.action_result_bytes
            ),
            (0, 0, 0)
        );
        assert!(
            [sample.bytes, sample.objects, sample.parts]
                .iter()
                .all(|quota| quota.as_ref().is_some_and(|quota| quota.used == 0))
        );
    }
    parse_digest(raw).unwrap()
}

async fn direct_read(service: &Service, pin: &str, blob: &Blob, code: Code) {
    let response = ContentAddressableStorageClient::new(channel(service))
        .batch_read_blobs(pinned(
            pin,
            api::BatchReadBlobsRequest {
                digests: vec![digest(&blob.data)],
                digest_function: 1,
                ..Default::default()
            },
        ))
        .await
        .unwrap();
    let headers = response.metadata().get_all(PIN_HEADER);
    let mut headers = headers.iter();
    assert_eq!(
        headers.next().unwrap().as_encoded_bytes(),
        format!("cycle-v1.{pin}").as_bytes()
    );
    assert!(headers.next().is_none());
    let response = response.into_inner();
    let [row] = response.responses.as_slice() else {
        panic!("expected one CAS row")
    };
    assert_eq!(row.digest.as_ref(), Some(&digest(&blob.data)));
    assert_eq!(
        row.status.as_ref().map_or(0, |status| status.code),
        code as i32
    );
    if code == Code::Ok {
        assert_eq!(row.compressor, 0);
        assert_eq!(row.data.as_ref(), blob.data.as_slice());
    } else {
        assert!(row.data.is_empty());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "isolated Cycle route and local media fixture"]
async fn typed_cycle_route_witness_checks_live_media_and_restore() {
    timeout(Duration::from_secs(150), exercise()).await.unwrap();
}

async fn exercise() {
    let root = TestRoot::new().unwrap();
    let map = root.path().join("cycle.layout");
    let [initial @ .., append, left, right] = restart_ports::reserve::<11>().unwrap();
    let mut members = Vec::new();
    let mut owners = Vec::new();
    let mut bindings = Vec::new();
    let mut proofs = Vec::new();
    for (i, socket) in initial.into_iter().enumerate() {
        let pod = uid(i + 1);
        let media = root.store(&format!("media-{i}")).unwrap();
        let pin = prepared_pin(setup(limits().arg("pod-cycle-init").arg(&media).arg(&pod)));
        let alias = restart_ports::release(socket);
        let service = root
            .start(
                limits()
                    .arg("pod-cycle-owner")
                    .arg(&media)
                    .args([pod.as_str(), &pin])
                    .arg(alias.to_string()),
                START,
            )
            .unwrap();
        let owner = Owner {
            uid: pod_id(i + 1),
            alias: service.ready.address.port(),
            pin: observed(&service, &pin, true).await,
        };
        assert_eq!(owner.alias, alias);
        members.push(format!("{alias}={pin}"));
        bindings.push(owner);
        proofs.push((disk(&media), [owner; 3]));
        owners.push(service);
    }

    let control = root.store("grant").unwrap();
    let media = root.store("new-media").unwrap();
    let foreign = root.store("foreign-media").unwrap();
    let pod = uid(9);
    let alias = restart_ports::release(append);
    let start = |media: &Path, uid: &str| {
        let mut cli = direct("owner", &control, media, uid);
        cli.arg(alias.to_string());
        cli
    };
    let record = control.join("first-use.v1");
    // The real grant is issued only after the missing-grant refusal.
    let missing = process::output(&mut start(&media, &pod), START, 4096).unwrap();
    assert_eq!(missing.status.code(), Some(1));
    assert!(missing.stdout.is_empty());
    assert!(!record.exists());
    assert!(fs::read_dir(&media).unwrap().next().is_none());
    let staged = control.join(".first-use.v1");
    fs::write(&staged, b"unpublished fixture grant").unwrap();
    reject(
        &mut direct("init", &control, &media, &pod),
        "incomplete or unexpected first-use control record",
    );
    assert!(!record.exists());
    assert!(fs::read_dir(&media).unwrap().next().is_none());
    fs::remove_file(staged).unwrap();
    assert!(setup(&mut direct("authorize", &control, &media, &pod)).is_empty());
    let pin = prepared_pin(setup(&mut direct("init", &control, &media, &pod)));
    let committed = fs::read_to_string(&record).unwrap();
    assert!(committed.ends_with(&format!("committed {pin}\n")));
    let media_id = disk(&media);
    for (attempt_media, attempt_uid) in [(&media, uid(10)), (&foreign, pod.clone())] {
        reject(
            &mut start(attempt_media, &attempt_uid),
            "identity or quotas changed",
        );
        assert_eq!(fs::read_to_string(&record).unwrap(), committed);
        assert_eq!(disk(&media), media_id);
        assert!(fs::read_dir(&foreign).unwrap().next().is_none());
        let service = root.start(start(&media, &pod), START).unwrap();
        observed(&service, &pin, true).await;
        stop(service);
    }
    // The same numeric alias can serve a different, independently granted
    // store. A check using the saved pin must refuse that real peer.
    let foreign_control = root.store("foreign-grant").unwrap();
    let foreign_uid = uid(10);
    assert!(
        setup(&mut direct(
            "authorize",
            &foreign_control,
            &foreign,
            &foreign_uid
        ))
        .is_empty()
    );
    let foreign_pin = prepared_pin(setup(&mut direct(
        "init",
        &foreign_control,
        &foreign,
        &foreign_uid,
    )));
    assert_ne!(foreign_pin, pin);
    let foreign_service = root
        .start(
            direct("owner", &foreign_control, &foreign, &foreign_uid).arg(alias.to_string()),
            START,
        )
        .unwrap();
    let wrong = capacity(&foreign_service, &pin).await.unwrap_err();
    assert_eq!(wrong.code(), Code::Unavailable);
    observed(&foreign_service, &foreign_pin, true).await;
    stop(foreign_service);
    let mut candidate = root.start(start(&media, &pod), START).unwrap();
    assert_eq!(candidate.ready.address.port(), alias);
    let owner = Owner {
        uid: pod_id(9),
        alias,
        pin: observed(&candidate, &pin, true).await,
    };
    members.push(format!("{alias}={pin}"));
    bindings.push(owner);
    // One observed store, represented in the fixture compatibility shape.
    // This is not independent route/authority evidence.
    proofs.push((media_id, [owner; 3]));

    let action_ports = [
        left.local_addr().unwrap().port(),
        right.local_addr().unwrap().port(),
    ];
    let action_dirs = ["action-a", "action-b"].map(|name| root.store(name).unwrap());
    let action_pins = action_dirs.each_ref().map(|dir| prepare(dir));
    let action_members = member_list(action_ports, &action_pins);
    setup(
        command()
            .arg("disposable-turnover-layout")
            .arg(&map)
            .arg(members[..8].join(","))
            .arg(&action_members),
    );
    assert!(
        fs::read(&map)
            .unwrap()
            .starts_with(b"forge-disposable-cycle-layout-v1\n")
    );
    let actions = [left, right]
        .into_iter()
        .zip(&action_dirs)
        .map(|(socket, dir)| {
            let port = restart_ports::release(socket);
            setup(
                command()
                    .arg("disposable-bind")
                    .arg(&map)
                    .arg(port.to_string())
                    .arg(dir),
            );
            authority(&root, &map, port, dir)
        })
        .collect::<Vec<_>>();
    let fleet = Fleet::enroll(
        &map,
        ["root-a", "root-b"].map(|name| root.path().join(name)),
    );
    let edges = [0, 1].map(|i| {
        let spool = root
            .store(&format!("spool-{i}"))
            .unwrap()
            .canonicalize()
            .unwrap();
        root.start(fleet.edge_command(i, 0).arg("--spool").arg(spool), START)
            .unwrap()
    });
    let clients = edges.each_ref().map(Client::new);
    let old = Blob::new(b"retained Cycle action dependency");
    let action_key = digest(b"Cycle route witness action");
    let action = action_result(&[&old], None);
    clients[0].put(&[&old]).await;
    assert_eq!(
        clients[0].update(&action_key, &action).await.unwrap(),
        action
    );

    let genesis = rows(&fleet);
    let grab =
        |row: &serde_json::Value, field: &str| parse_digest(row[field].as_str().unwrap()).unwrap();
    let scope = Scope {
        deployment: [21; 16],
        replica_set: [31; 16],
        fleet: parse_digest(&fleet.digest).unwrap(),
        roots: genesis.each_ref().map(|row| grab(row, "root_id")),
        layout: grab(&genesis[0], "base_sha256"),
    };
    let mapping = Mapping {
        scope,
        epoch: Epoch {
            head: grab(&genesis[0], "head_sha256"),
            generation: 0,
        },
        enrolled: bindings[..8].to_vec(),
        observation: 0,
    };
    let authorities = action_members
        .split(',')
        .map(|row| parse_member(row).unwrap())
        .collect::<Vec<_>>();
    let initial =
        enrollment::observed_snapshot(&mapping, &bindings[..8], &proofs[..8], &authorities, 1);
    let state = root.store("controller").unwrap();
    let link = Link::new(
        env!("CARGO_BIN_EXE_forge-service"),
        &map,
        &fleet.roots,
        &state,
        scope,
    )
    .unwrap();
    let journal = link.journal(&mapping.epoch.head);
    let mut writer = link.initialize(mapping.clone(), &initial).unwrap();
    let before = root_records(&fleet);
    let mut stale = proofs.clone();
    stale[8].1[0].pin = [255; 32];
    let rejected = enrollment::try_observed_snapshot(&mapping, &bindings, &stale, &authorities, 2);
    assert!(matches!(rejected, Err(Error::RouteMismatch)));
    assert_eq!(root_records(&fleet), before);
    assert!(!journal.exists());
    assert_eq!(observed(&candidate, &pin, true).await, owner.pin);
    let snapshot = enrollment::observed_snapshot(&mapping, &bindings, &proofs, &authorities, 2);
    let counts = Counts {
        desired: 9,
        enrolled: 8,
        available: 9,
    };
    assert_eq!(
        link.tick(&mut writer, &snapshot, |_, _| Ok(())).unwrap(),
        Step::Submitted(counts)
    );
    assert_eq!(
        link.tick(&mut writer, &snapshot, |_, _| panic!(
            "promotion wrote a transition"
        ))
        .unwrap(),
        Step::Promoted(Counts {
            desired: 9,
            enrolled: 9,
            available: 9
        })
    );
    let enrolled = rows(&fleet);
    assert_eq!(enrolled[0]["generation"], 1);
    assert_eq!(enrolled[0]["head_sha256"], enrolled[1]["head_sha256"]);
    let head = enrolled[0]["head_sha256"].as_str().unwrap();
    for (i, status) in enrolled.iter().enumerate() {
        assert_eq!(status["cas_count"], 9);
        let page = report(&setup(
            fleet.command(i, "capacity").args(["--page", head, "8"]),
        ));
        for field in [
            "phase",
            "generation",
            "head_sha256",
            "root_id",
            "fleet_sha256",
            "base_sha256",
        ] {
            assert_eq!(page[field], status[field]);
        }
        assert_eq!(page["edge_adoption"], "unobserved");
        assert_eq!(page["owner_count"], 9);
        assert_eq!(page["start_slot"], 8);
        assert_eq!(page["end_slot"], 9);
        let entries = page["owners"].as_array().unwrap();
        let [entry] = entries.as_slice() else {
            panic!("candidate page should contain one row")
        };
        assert_eq!(entry["slot"], 8);
        assert_eq!(entry["port"], alias);
        assert_eq!(entry["status"], "ok");
        assert_eq!(entry["capacity"]["segment_writable"], true);
        assert_eq!(entry["capacity"]["objects"]["used"], "0");
    }

    let cut = wide_oracle::cut(&[8, 9]);
    let on_new = |key: &[u8; 32]| cut.active[u16::from_le_bytes([key[0], key[1]]) as usize].0 == 8;
    // Seed a separate adoption marker directly. Until an edge has adopted
    // slot eight, its only possible lookup targets lack this digest.
    let marker = witness("Cycle adoption marker", on_new);
    let response = ContentAddressableStorageClient::new(channel(&candidate))
        .batch_update_blobs(pinned(
            &pin,
            api::BatchUpdateBlobsRequest {
                requests: vec![api::batch_update_blobs_request::Request {
                    digest: Some(digest(&marker.data)),
                    data: marker.data.to_vec(),
                    ..Default::default()
                }],
                digest_function: 1,
                ..Default::default()
            },
        ))
        .await
        .unwrap();
    assert_eq!(
        response
            .metadata()
            .get(PIN_HEADER)
            .unwrap()
            .as_encoded_bytes(),
        format!("cycle-v1.{pin}").as_bytes()
    );
    let reply = response.into_inner();
    let [ack] = reply.responses.as_slice() else {
        panic!("expected one adoption marker acknowledgement")
    };
    assert_eq!(ack.digest.as_ref(), Some(&digest(&marker.data)));
    assert!(ack.status.is_none());
    for client in &clients {
        timeout(Duration::from_secs(15), async {
            loop {
                match client.find(&[&marker]).await {
                    Ok(missing) if missing.is_empty() => break,
                    Ok(missing) => assert_eq!(missing, [digest(&marker.data)]),
                    Err(error) => assert_eq!(error.code(), Code::Unavailable),
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        })
        .await
        .expect("Cycle edge adoption deadline");
    }

    let blob = witness("typed edge write", on_new);
    direct_read(&candidate, &pin, &blob, Code::NotFound).await;
    clients[0].put(&[&blob]).await;
    direct_read(&candidate, &pin, &blob, Code::Ok).await;
    clients[1].read(&[&blob], &[Code::Ok]).await;

    assert!(!candidate.crash(START).unwrap().status.success());
    reject(&mut start(&media, &uid(10)), "identity or quotas changed");
    candidate = root.start(start(&media, &pod), START).unwrap();
    assert_eq!(candidate.ready.address.port(), alias);
    assert_eq!(observed(&candidate, &pin, false).await, owner.pin);
    assert_eq!(disk(&media), media_id);
    assert_eq!(fs::read_to_string(&record).unwrap(), committed);
    direct_read(&candidate, &pin, &blob, Code::Ok).await;
    for client in &clients {
        client.ready_for(&[&blob], &[]).await;
        client.read(&[&old, &blob], &[Code::Ok; 2]).await;
        assert_eq!(client.action(&action_key).await.unwrap(), action);
    }
    assert_eq!(rows(&fleet), enrolled);
    stop(candidate);
    for service in edges.into_iter().chain(actions).chain(owners) {
        stop(service);
    }
}

fn pod_id(n: usize) -> [u8; 16] {
    let mut id = [0; 16];
    id[0] = 0x10;
    id[15] = n.try_into().unwrap();
    id
}
