//! Replace and append typed one-copy CAS owners without losing healthy hits.
use super::large_fixture::{inventory_owner, prepare_large};
use super::rolling_support::{Fleet, report};
use super::*;
use api::content_addressable_storage_client::ContentAddressableStorageClient;
use placement_oracle::Placement;
use sha2::{Digest as _, Sha256};
use std::fs;
use tonic::{Request, transport::Endpoint};

const BLOCK: usize = 4096;

pub(super) fn prepare_cas(dir: &Path) -> String {
    prepared_pin(setup(
        command().args(["prepare-member", "--disposable"]).arg(dir),
    ))
}

pub(super) fn turnover_owner(root: &TestRoot, dir: &Path, port: u16, blocks: usize) -> Service {
    let mut cmd = command();
    cmd.arg("disposable-owner").arg(dir).args([
        port.to_string(),
        (blocks * BLOCK).to_string(),
        blocks.to_string(),
        "16".to_owned(),
    ]);
    let service = root.start(cmd, START).expect("typed turnover owner");
    assert_eq!(service.ready.address.port(), port);
    service
}

fn artifact(label: u8, belongs: impl Fn(&[u8; 32]) -> bool) -> Blob {
    for nonce in 0u32..256 {
        let mut data = [label; BLOCK];
        data[..4].copy_from_slice(&nonce.to_le_bytes());
        if belongs(&Sha256::digest(data).into()) {
            return Blob::new(&data);
        }
    }
    panic!("no placement witness for {label}");
}

pub(super) async fn direct_presence(
    service: &Service,
    pin: &str,
    item: &Blob,
    present: Option<bool>,
) {
    let endpoint = Endpoint::from_shared(format!("http://{}", service.ready.address))
        .unwrap()
        .connect_timeout(RPC)
        .timeout(RPC);
    let key = digest(&item.data);
    let mut request = Request::new(api::FindMissingBlobsRequest {
        blob_digests: vec![key.clone()],
        digest_function: 1,
        ..Default::default()
    });
    // Exercise the wire contract independently of the edge's connector.
    request.metadata_mut().insert(
        "x-forge-static-replica-v1",
        format!("disposable-v1-{pin}").parse().unwrap(),
    );
    let response = ContentAddressableStorageClient::new(endpoint.connect_lazy())
        .find_missing_blobs(request)
        .await;
    let Some(present) = present else {
        let error = response.unwrap_err();
        assert_eq!(error.code(), Code::Unavailable);
        assert_eq!(error.message(), "wrong storage member");
        return;
    };
    assert_eq!(
        response.unwrap().into_inner().missing_blob_digests,
        if present { vec![] } else { vec![key] }
    );
}

struct Cut {
    files: [PathBuf; 2],
    head: String,
}

fn save_cut(
    fleet: &Fleet<'_>,
    generation: u64,
    phase: &str,
    mut command: impl FnMut(usize, &[PathBuf; 2]) -> Command,
) -> Cut {
    let files = [0, 1].map(|i| {
        fleet
            .map
            .with_file_name(format!("{generation}-{phase}-{i}.json"))
    });
    let [first, second] = [0, 1].map(|i| {
        let text = setup(&mut command(i, &files));
        let row = fleet.save(i, &text, phase, generation, &files[i]);
        assert_eq!(setup(&mut fleet.command(i, "status")), text);
        row["head_sha256"].as_str().unwrap().to_owned()
    });
    assert_eq!(first, second);
    Cut { files, head: first }
}

pub(super) fn reject(cmd: &mut Command, diagnostic: &str) {
    let result = process::output(cmd, START, 4096).expect("bounded turnover refusal");
    assert_eq!(result.status.code(), Some(1), "{cmd:?}: {result:?}");
    assert!(result.stdout.is_empty(), "{cmd:?}: {result:?}");
    assert!(
        String::from_utf8_lossy(&result.stderr).contains(diagnostic),
        "{cmd:?}: {result:?}"
    );
}

fn still_at(fleet: &Fleet<'_>, cut: &Cut) {
    for (i, file) in cut.files.iter().enumerate() {
        assert_eq!(
            setup(&mut fleet.command(i, "status")),
            fs::read_to_string(file).unwrap()
        );
    }
}

fn append(fleet: &Fleet<'_>, generation: u64, active: &Cut, entry: &str) -> Cut {
    save_cut(fleet, generation, "prepared", |i, files| {
        let mut cmd = fleet.command(i, "prepare");
        cmd.arg(&active.head).arg(entry).args(&active.files);
        if i == 1 {
            cmd.arg(&files[0]);
        }
        cmd
    })
}

fn capacity(fleet: &Fleet<'_>, complete: bool, count: u64) -> serde_json::Value {
    let status = report(&setup(&mut fleet.command(0, "capacity")));
    let owners = &status["read_owners"];
    assert_eq!(owners["complete"], complete);
    assert_eq!(owners["observed_owners"], count);
    let mut strict = fleet.command(0, "capacity");
    strict.arg("--require-writable");
    let result = process::output(&mut strict, START, 8192).expect("bounded capacity report");
    assert_eq!(result.status.success(), complete, "{result:?}");
    let observed = report(&String::from_utf8(result.stdout).unwrap());
    assert_eq!(observed["placement"], status["placement"]);
    assert_eq!(observed["read_owners"]["complete"], complete);
    assert_eq!(observed["read_owners"]["observed_owners"], count);
    if !complete {
        for value in owners["totals"].as_object().unwrap().values() {
            assert!(value.is_null());
        }
    }
    status
}

fn activate(fleet: &Fleet<'_>, generation: u64, prepared: &Cut) -> Cut {
    let active = save_cut(fleet, generation, "active", |i, files| {
        let mut cmd = fleet.command(i, "activate");
        let leader = if i == 0 {
            &prepared.files[0]
        } else {
            &files[0]
        };
        cmd.arg(&prepared.head).args([leader, &prepared.files[1]]);
        cmd
    });
    assert_eq!(active.head, prepared.head);
    for (i, file) in active.files.iter().enumerate() {
        let text = setup(
            fleet
                .command(i, "verify")
                .arg(&active.head)
                .args(&active.files),
        );
        assert_eq!(text, fs::read_to_string(file).unwrap());
    }
    active
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rolling_turnover_replaces_and_appends_typed_owners() {
    timeout(Duration::from_secs(120), exercise())
        .await
        .expect("rolling turnover deadline");
}

async fn exercise() {
    let root = TestRoot::new().unwrap();
    let map = root.path().join("turnover.layout");
    let [
        old_dir,
        survivor_dir,
        replacement_dir,
        added_dir,
        last_dir,
        refill_dir,
        wrong_dir,
        large_dir,
        ac_a,
        ac_b,
    ] = [
        "old",
        "survivor",
        "replacement",
        "added",
        "last",
        "refill",
        "wrong",
        "large",
        "ac-a",
        "ac-b",
    ]
    .map(|name| root.store(name).unwrap());
    let [
        old_pin,
        survivor_pin,
        replacement_pin,
        added_pin,
        last_pin,
        refill_pin,
    ] = [
        &old_dir,
        &survivor_dir,
        &replacement_dir,
        &added_dir,
        &last_dir,
        &refill_dir,
    ]
    .map(|dir| prepare_cas(dir));
    let action_pins = [&ac_a, &ac_b].map(|dir| prepare(dir));
    let [
        old,
        survivor,
        replacement,
        added,
        last,
        refill,
        wrong,
        action_a,
        action_b,
    ] = restart_ports::reserve().unwrap();
    let port = |listener: &TcpListener| listener.local_addr().unwrap().port();
    let action_ports = [&action_a, &action_b].map(port);
    let cas_ports = [&old, &survivor].map(port);
    let old = turnover_owner(&root, &old_dir, restart_ports::release(old), 1);
    let survivor = turnover_owner(&root, &survivor_dir, restart_ports::release(survivor), 2);
    let survivor_entry = format!("{}={survivor_pin}", cas_ports[1]);
    setup(
        command()
            .arg("disposable-turnover-layout")
            .arg(&map)
            .arg(member_list(
                cas_ports,
                &[old_pin.clone(), survivor_pin.clone()],
            ))
            .arg(member_list(action_ports, &action_pins)),
    );
    let layout_bytes = fs::read(&map).unwrap();
    let actions = [(action_a, &ac_a), (action_b, &ac_b)].map(|(listener, dir)| {
        let port = restart_ports::release(listener);
        setup(
            command()
                .arg("disposable-bind")
                .arg(&map)
                .arg(port.to_string())
                .arg(dir),
        );
        authority(&root, &map, port, dir)
    });

    for options in [&[][..], &["--fleet", "2"][..]] {
        let rejected = root.path().join("nonrolling");
        reject(
            fleet_command("init", &map, &rejected).args(options),
            "turnover CAS growth requires --rolling enrollment",
        );
        assert!(!rejected.exists());
    }

    let fleet = Fleet::enroll(
        &map,
        ["root-a", "root-b"].map(|name| root.path().join(name)),
    );
    let genesis = save_cut(&fleet, 0, "active", |i, _| fleet.command(i, "status"));
    let start = |i| {
        root.start(fleet.edge_command(i, 0), START)
            .expect("rolling turnover edge")
    };
    let handoff_error = "FORGE_DISPOSABLE_HANDOFF is unsupported on turnover layouts";
    reject(
        command()
            .arg("disposable-edge")
            .arg(&map)
            .arg("0")
            .env("FORGE_DISPOSABLE_HANDOFF", "1"),
        handoff_error,
    );
    reject(
        fleet
            .edge_command(0, 0)
            .env("FORGE_DISPOSABLE_HANDOFF", "1"),
        handoff_error,
    );
    let [left, right] = [0, 1].map(start);
    let [a, b] = [&left, &right].map(Client::new);

    let base = Placement::initial(2).unwrap();
    let expanded = base.append(1).unwrap();
    let widest = expanded.append(1).unwrap();
    let stays = |slot, key: &[u8; 32]| {
        base.route(key) == slot && expanded.route(key) == slot && widest.route(key) == slot
    };
    let moved_twice =
        |key: &[u8; 32]| base.route(key) == 1 && expanded.route(key) == 2 && widest.route(key) == 3;
    let affected = artifact(11, |key| stays(0, key));
    let pressure = artifact(22, |key| stays(0, key));
    let healthy = artifact(33, |key| stays(1, key));
    let historical = artifact(44, moved_twice);
    let added_blob = artifact(55, moved_twice);
    let latest = artifact(66, moved_twice);
    let added_pressure = artifact(77, |key| expanded.route(key) == 2 && widest.route(key) == 2);
    let added_key = digest(b"intermediate action");
    let latest_key = digest(b"latest action");
    let added_result = action_result(&[&added_blob], None);
    let latest_result = action_result(&[&latest], None);
    let keys = [
        b"affected action".as_slice(),
        b"healthy action",
        b"historical action",
    ]
    .map(digest);
    let results = [&affected, &healthy, &historical].map(|blob| action_result(&[blob], None));
    a.put(&[&affected, &healthy, &historical]).await;
    for (key, result) in keys.iter().zip(&results) {
        assert_eq!(&a.update(key, result).await.unwrap(), result);
        assert_eq!(&b.action(key).await.unwrap(), result);
    }
    lose(old).await;

    // An empty ordinary owner offers the correct pin for its own role.
    // That valid proof must not enroll it as an evicting destination.
    let wrong_pin = prepare(&wrong_dir);
    let wrong_port = restart_ports::release(wrong);
    let wrong = owner(&root, &wrong_dir, wrong_port);
    let wrong_entry = format!("{wrong_port}={wrong_pin}");
    let replacement_port = restart_ports::release(replacement);
    let replacement = turnover_owner(&root, &replacement_dir, replacement_port, 1);
    let replacement_entry = format!("{replacement_port}={replacement_pin}");
    let replace = |i, entry: &str| {
        let mut cmd = fleet.command(i, "replace");
        cmd.arg(&genesis.head)
            .arg("0")
            .arg(&old_pin)
            .arg(entry)
            .args(&genesis.files);
        cmd
    };
    reject(&mut replace(0, &wrong_entry), "wrong storage member");
    still_at(&fleet, &genesis);
    stop(wrong);

    let prepared = save_cut(&fleet, 1, "prepared", |i, files| {
        let mut cmd = replace(i, &replacement_entry);
        if i == 1 {
            cmd.arg(&files[0]);
        }
        cmd
    });
    for client in [&a, &b] {
        assert_eq!(client.action(&keys[1]).await.unwrap(), results[1]);
        miss(client, &keys[0]).await;
        assert_eq!(
            client.upload(&affected).await.unwrap_err().code(),
            Code::Unavailable
        );
    }
    let active = activate(&fleet, 1, &prepared);
    a.put(&[&affected]).await;
    assert_eq!(b.action(&keys[0]).await.unwrap(), results[0]);
    // The one-block replacement has exactly one possible victim.
    b.put(&[&pressure]).await;
    direct_presence(&replacement, &replacement_pin, &affected, Some(false)).await;
    direct_presence(&replacement, &replacement_pin, &pressure, Some(true)).await;
    direct_presence(&replacement, &old_pin, &pressure, None).await;
    for client in [&a, &b] {
        miss(client, &keys[0]).await;
        assert_eq!(client.action(&keys[1]).await.unwrap(), results[1]);
    }

    let added_port = restart_ports::release(added);
    let added = turnover_owner(&root, &added_dir, added_port, 1);
    let added_entry = format!("{added_port}={added_pin}");
    let prepared = append(&fleet, 2, &active, &added_entry);
    let first_active = map.with_file_name("append-leader-active.json");
    let leader = setup(
        fleet
            .command(0, "activate")
            .arg(&prepared.head)
            .args(&prepared.files),
    );
    let row = fleet.save(0, &leader, "active", 2, &first_active);
    assert_eq!(row["head_sha256"], prepared.head);
    assert_eq!(
        setup(&mut fleet.command(1, "status")),
        fs::read_to_string(&prepared.files[1]).unwrap()
    );

    a.put(&[&added_blob]).await;
    assert_eq!(
        a.update(&added_key, &added_result).await.unwrap(),
        added_result
    );
    direct_presence(&survivor, &survivor_pin, &historical, Some(true)).await;
    direct_presence(&added, &added_pin, &historical, Some(false)).await;
    direct_presence(&added, &added_pin, &added_blob, Some(true)).await;
    direct_presence(&survivor, &survivor_pin, &added_blob, Some(false)).await;
    for client in [&a, &b] {
        client
            .read(&[&historical, &added_blob], &[Code::Ok; 2])
            .await;
        assert_eq!(client.action(&keys[2]).await.unwrap(), results[2]);
    }

    let second_active = map.with_file_name("append-follower-active.json");
    let follower = setup(
        fleet
            .command(1, "activate")
            .arg(&prepared.head)
            .args([&first_active, &prepared.files[1]]),
    );
    let row = fleet.save(1, &follower, "active", 2, &second_active);
    assert_eq!(row["head_sha256"], prepared.head);

    let active = Cut {
        files: [first_active, second_active],
        head: prepared.head,
    };

    // An actual large owner cannot join a turnover fleet even with its valid
    // large pin and capacity endpoint. A failed proposal leaves both heads.
    let large_pin = prepare_large(&large_dir);
    let large = inventory_owner(&root, &large_dir, wrong_port);
    reject(
        fleet
            .command(0, "prepare")
            .arg(&active.head)
            .arg(format!("{wrong_port}={large_pin}"))
            .args(&active.files),
        "wrong storage member",
    );
    still_at(&fleet, &active);
    stop(large);

    let last_port = restart_ports::release(last);
    let last = turnover_owner(&root, &last_dir, last_port, 1);
    let last_entry = format!("{last_port}={last_pin}");
    let prepared = append(&fleet, 3, &active, &last_entry);
    stop(last);
    let wrong = owner(&root, &wrong_dir, last_port);
    reject(
        fleet
            .command(0, "activate")
            .arg(&prepared.head)
            .args(&prepared.files),
        "wrong storage member",
    );
    still_at(&fleet, &prepared);
    // The newest eligible alternate is reachable but presents the wrong
    // role. Older bytes cannot turn that identity failure into a hit.
    let error = a.action(&keys[2]).await.unwrap_err();
    assert_eq!(error.code(), Code::Unavailable);
    assert_eq!(error.message(), "wrong storage member");
    stop(wrong);
    let last = turnover_owner(&root, &last_dir, last_port, 1);
    let active = activate(&fleet, 3, &prepared);
    assert_eq!(a.upload(&latest).await.unwrap(), BLOCK as i64);
    assert_eq!(
        a.update(&latest_key, &latest_result).await.unwrap(),
        latest_result
    );

    for (service, pin, resident) in [
        (&survivor, &survivor_pin, 0),
        (&added, &added_pin, 1),
        (&last, &last_pin, 2),
    ] {
        for (i, blob) in [&historical, &added_blob, &latest].into_iter().enumerate() {
            direct_presence(service, pin, blob, Some(i == resident)).await;
        }
    }
    let before = capacity(&fleet, true, 4);
    assert_eq!(
        before["read_owners"]["owners"][2]["capacity"]["objects"]["remaining"],
        "0"
    );
    for client in [&a, &b] {
        assert_eq!(client.action(&keys[2]).await.unwrap(), results[2]);
        assert_eq!(client.action(&added_key).await.unwrap(), added_result);
        assert_eq!(client.action(&latest_key).await.unwrap(), latest_result);
        assert!(
            client
                .find(&[&historical, &added_blob, &latest])
                .await
                .unwrap()
                .is_empty()
        );
        client
            .read(&[&historical, &added_blob, &latest], &[Code::Ok; 3])
            .await;
        client.stream(&historical, 19, 127, Code::Ok).await;
        client.stream(&added_blob, 0, 0, Code::Ok).await;
    }

    let after = capacity(&fleet, true, 4);
    for (slot, blocks) in [1, 2, 1, 1].into_iter().enumerate() {
        let stats = &after["read_owners"]["owners"][slot]["capacity"];
        assert_eq!(stats["objects"]["used"], blocks.to_string());
        assert_eq!(stats["payload_file_bytes"], (blocks * BLOCK).to_string());
    }

    // The intermediate owner is at both its physical and object limit.
    // Refill the sole slot with a public write after both appends. The old
    // action must miss even though its record remains on a separate shard.
    a.put(&[&added_pressure]).await;
    assert_eq!(
        fs::metadata(added_dir.join("payload.v1.seg"))
            .unwrap()
            .len(),
        BLOCK as u64
    );
    direct_presence(&added, &added_pin, &added_blob, Some(false)).await;
    direct_presence(&added, &added_pin, &added_pressure, Some(true)).await;
    for client in [&a, &b] {
        miss(client, &added_key).await;
        client
            .missing(&[&added_blob, &added_pressure], &[&added_blob])
            .await;
        client.stream(&added_blob, 0, 0, Code::NotFound).await;
        assert_eq!(client.action(&keys[2]).await.unwrap(), results[2]);
    }

    // Lose the sole current copy, then replace only that slot without
    // dropping either historical home from the persisted route history.
    lose(last).await;
    capacity(&fleet, false, 3);
    for client in [&a, &b] {
        miss(client, &latest_key).await;
        assert_eq!(client.action(&keys[2]).await.unwrap(), results[2]);
    }
    let refill_port = restart_ports::release(refill);
    let refill = turnover_owner(&root, &refill_dir, refill_port, 1);
    let refill_entry = format!("{refill_port}={refill_pin}");
    let prepared = save_cut(&fleet, 4, "prepared", |i, files| {
        let mut cmd = fleet.command(i, "replace");
        cmd.arg(&active.head)
            .args(["3", &last_pin, &refill_entry])
            .args(&active.files);
        if i == 1 {
            cmd.arg(&files[0]);
        }
        cmd
    });
    assert_eq!(
        b.upload(&latest).await.unwrap_err().code(),
        Code::Unavailable
    );
    let active = activate(&fleet, 4, &prepared);
    assert_eq!(b.upload(&latest).await.unwrap(), BLOCK as i64);
    assert_eq!(a.action(&latest_key).await.unwrap(), latest_result);
    direct_presence(&refill, &refill_pin, &latest, Some(true)).await;

    drop((a, b));
    for service in [left, right, survivor, replacement, added, refill]
        .into_iter()
        .chain(actions)
    {
        stop(service);
    }
    let survivor = turnover_owner(&root, &survivor_dir, cas_ports[1], 2);
    let replacement = turnover_owner(&root, &replacement_dir, replacement_port, 1);
    let added = turnover_owner(&root, &added_dir, added_port, 1);
    let refill = turnover_owner(&root, &refill_dir, refill_port, 1);
    let actions = [ac_a, ac_b]
        .iter()
        .zip(action_ports)
        .map(|(dir, port)| authority(&root, &map, port, dir))
        .collect::<Vec<_>>();
    let [left, right] = [0, 1].map(start);
    let roster = serde_json::json!([replacement_entry, survivor_entry, added_entry, refill_entry]);
    for (i, service) in [&left, &right].into_iter().enumerate() {
        let verified = report(&setup(
            fleet
                .command(i, "verify")
                .arg(&active.head)
                .args(&active.files),
        ));
        assert_eq!(fleet.check(i, &verified, "active", 4), active.head);
        assert_eq!(verified["cas"], roster);
        let client = Client::new(service);
        assert_eq!(client.action(&keys[1]).await.unwrap(), results[1]);
        assert_eq!(client.action(&keys[2]).await.unwrap(), results[2]);
        assert_eq!(client.action(&latest_key).await.unwrap(), latest_result);
        miss(&client, &keys[0]).await;
        miss(&client, &added_key).await;
        client
            .read(
                &[&healthy, &historical, &added_pressure, &latest, &pressure],
                &[Code::Ok; 5],
            )
            .await;
    }
    capacity(&fleet, true, 4);
    assert_eq!(fs::read(&map).unwrap(), layout_bytes);
    for service in [left, right, survivor, replacement, added, refill]
        .into_iter()
        .chain(actions)
    {
        stop(service);
    }
}

#[path = "rolling_turnover/pressure.rs"]
mod pressure;
