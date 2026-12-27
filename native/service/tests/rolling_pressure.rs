//! See docs/DISPOSABLE_ROLLING_PRESSURE.md for the trial, commands and limits.
#![cfg(target_os = "linux")]

#[allow(dead_code)]
#[path = "../examples/prefill-load/oracle.rs"]
mod placement;
#[allow(dead_code, unsafe_code)]
#[path = "../examples/forge-verify/process.rs"]
mod process;
#[path = "support/restart_ports.rs"]
mod restart_ports;
#[allow(dead_code)]
#[path = "disposable_edges/rolling_support.rs"]
mod rolling_support;
#[allow(dead_code)]
mod support;
#[allow(dead_code, clippy::doc_lazy_continuation)]
mod wire {
    tonic::include_proto!("api");
}
mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}
#[allow(dead_code)]
#[path = "cluster_contract/wire_client.rs"]
mod wire_client;

use placement::Placement;
use rolling_support::Fleet;
use sha2::{Digest, Sha256};
use std::{
    fs,
    path::{Path, PathBuf},
    process::Command,
    time::Duration,
};
use support::{Service, TestRoot};
use tonic::Code;
use wire_client::{Blob, Client, action_result, digest};

const START: Duration = Duration::from_secs(10);
const RPC: Duration = Duration::from_secs(20);
const LARGE: usize = (16 << 20) + 37;
const SIDE: usize = 4096;
const QUOTA: usize = LARGE + SIDE;

fn command() -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    cmd.env_clear().env("TOKIO_WORKER_THREADS", "2");
    cmd
}

fn fleet_command(verb: &str, map: &Path, root: &Path) -> Command {
    let mut cmd = command();
    cmd.arg(format!("disposable-live-{verb}"))
        .arg(map)
        .arg(root);
    cmd
}

fn setup(command: &mut Command) -> String {
    let output = process::output(command, START, 4096).expect("bounded CLI command");
    assert!(output.status.success(), "{command:?}: {output:?}");
    String::from_utf8(output.stdout).unwrap()
}

fn prepare(dir: &Path, large: bool) -> String {
    let mut cmd = command();
    cmd.arg("prepare-member");
    if large {
        cmd.arg("--large");
    }
    let pin = setup(cmd.arg(dir));
    rolling_support::hex(pin.strip_suffix('\n').expect("member pin")).to_owned()
}

fn start(root: &TestRoot, cmd: Command, port: u16) -> Service {
    let service = root.start(cmd, START).expect("strict service startup");
    assert_eq!(service.ready.address.port(), port);
    service
}

fn stop(mut service: Service) {
    let exit = service.terminate(START).expect("stop and reap service");
    assert!(exit.status.success(), "{exit:?}");
}

fn blob(placement: &Placement, seed: u64, length: usize, slot: usize) -> Blob {
    let mut data = vec![0; length];
    let mut state = seed;
    for chunk in data.chunks_mut(8) {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        chunk.copy_from_slice(&state.to_le_bytes()[..chunk.len()]);
    }

    // Vary only the last two bytes to find a fixed witness independently of
    // service placement, without hashing the whole 16 MiB per attempt.
    let tail = length - 2;
    let prefix = Sha256::new_with_prefix(&data[..tail]);
    for nonce in 0..128u16 {
        let suffix = nonce.to_le_bytes();
        let mut hash = prefix.clone();
        hash.update(suffix);
        if placement.route(&hash.finalize().into()) == slot {
            data[tail..].copy_from_slice(&suffix);
            return Blob::new(&data);
        }
    }
    panic!("no digest for slot {slot}");
}

fn segment(dir: &Path) -> usize {
    let bytes = fs::metadata(dir.join("payload.v1.seg")).unwrap().len();
    usize::try_from(bytes).unwrap()
}

fn empty_spool(dir: &Path) {
    assert!(fs::read_dir(dir).unwrap().next().is_none(), "{dir:?}");
}

fn append(fleet: &Fleet<'_>, before: &str, after: &str) {
    let rows = |phase: &str| [0, 1].map(|i| fleet.map.with_file_name(format!("{phase}-{i}.json")));
    let active = rows("genesis");
    let prepared = rows("prepared");
    let final_rows = rows("active");

    let capture = |i, cmd: &mut Command, paths: &[PathBuf; 2], phase, generation| {
        let stdout = setup(cmd);
        let row = fleet.save(i, &stdout, phase, generation, &paths[i]);
        let expected = if generation == 0 {
            vec![before]
        } else {
            vec![before, after]
        };
        assert_eq!(row["cas"], serde_json::json!(expected));
        fleet.check(i, &row, phase, generation).to_owned()
    };
    let genesis = [0, 1].map(|i| capture(i, &mut fleet.command(i, "status"), &active, "active", 0));
    assert_eq!(genesis[0], genesis[1]);
    let staged = [0, 1].map(|i| {
        let mut cmd = fleet.command(i, "prepare");
        cmd.arg(&genesis[0]).arg(after).args(&active);
        if i == 1 {
            cmd.arg(&prepared[0]);
        }
        capture(i, &mut cmd, &prepared, "prepared", 1)
    });
    assert_eq!(staged[0], staged[1]);
    assert_ne!(staged[0], genesis[0]);
    for i in 0..2 {
        let mut cmd = fleet.command(i, "activate");
        let first = if i == 0 { &prepared[0] } else { &final_rows[0] };
        cmd.arg(&staged[0]).arg(first).arg(&prepared[1]);
        assert_eq!(capture(i, &mut cmd, &final_rows, "active", 1), staged[0]);
    }
    for (i, receipt) in final_rows.iter().enumerate() {
        assert_eq!(
            setup(fleet.command(i, "verify").arg(&staged[0]).args(&final_rows)),
            fs::read_to_string(receipt).unwrap()
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rolling_large_pressure_adds_capacity_for_moved_keys() {
    let root = TestRoot::new().unwrap();
    let map = root.path().join("layout");
    let owners = ["cas-old", "cas-added"].map(|name| root.store(name).unwrap());
    let actions = ["actions-a", "actions-b"].map(|name| root.store(name).unwrap());
    let spools =
        ["spool-a", "spool-b"].map(|name| root.store(name).unwrap().canonicalize().unwrap());
    let owner_pins = owners.each_ref().map(|dir| prepare(dir, true));
    let action_pins = actions.each_ref().map(|dir| prepare(dir, false));
    let [old_socket, added_socket, ac_a, ac_b, edge_a, edge_b] = restart_ports::reserve().unwrap();
    let ports = [&old_socket, &added_socket, &ac_a, &ac_b, &edge_a, &edge_b]
        .map(|socket| socket.local_addr().unwrap().port());
    let members = [0, 1].map(|i| format!("{}={}", ports[i], owner_pins[i]));
    let launch_owner = |i: usize| {
        let mut cmd = command();
        cmd.arg(&owners[i])
            .arg(ports[i].to_string())
            .env("FORGE_LARGE_BLOBS", "1")
            .env("FORGE_LARGE_INVENTORY", "1")
            .env("FORGE_REQUIRE_EXISTING_STORE", "1")
            .env("FORGE_MAX_BYTES", QUOTA.to_string());
        start(&root, cmd, ports[i])
    };
    restart_ports::release(old_socket);
    let old = launch_owner(0);
    let authorities = [0, 1]
        .map(|i| format!("{}={}", ports[2 + i], action_pins[i]))
        .join(",");
    setup(
        command()
            .arg("disposable-large-layout")
            .arg(&map)
            .arg(&members[0])
            .arg(authorities),
    );
    let immutable_map = fs::read(&map).unwrap();
    let launch_action = |i: usize| {
        let mut cmd = command();
        cmd.arg("disposable-actions")
            .arg(&map)
            .arg(ports[2 + i].to_string())
            .arg(&actions[i]);
        start(&root, cmd, ports[2 + i])
    };
    let action_services = [ac_a, ac_b]
        .into_iter()
        .enumerate()
        .map(|(i, socket)| {
            setup(
                command()
                    .arg("disposable-bind")
                    .arg(&map)
                    .arg(ports[2 + i].to_string())
                    .arg(&actions[i]),
            );
            restart_ports::release(socket);
            launch_action(i)
        })
        .collect::<Vec<_>>();
    let fleet = Fleet::enroll(
        &map,
        ["root-a", "root-b"].map(|name| root.path().join(name)),
    );
    let launch_edge = |i: usize| {
        empty_spool(&spools[i]);
        let mut cmd = fleet.edge_command(i, ports[4 + i]);
        cmd.arg("--spool").arg(&spools[i]);
        start(&root, cmd, ports[4 + i])
    };
    let edges = [edge_a, edge_b]
        .into_iter()
        .enumerate()
        .map(|(i, socket)| {
            restart_ports::release(socket);
            launch_edge(i)
        })
        .collect::<Vec<_>>();
    let a = Client::new(&edges[0]);
    let b = Client::new(&edges[1]);

    let placement = Placement::initial(1).unwrap().append(1).unwrap();
    let old_file = blob(&placement, 11, LARGE, 1);
    let old_side = blob(&placement, 12, SIDE, 0);
    let new_file = blob(&placement, 13, LARGE, 1);
    let new_side = blob(&placement, 14, SIDE, 1);
    let rejected = blob(&placement, 15, SIDE, 0);
    let old_key = digest(b"old mixed action");
    let new_key = digest(b"new mixed action");
    let old_action = action_result(&[&old_file], Some(&old_side));
    let new_action = action_result(&[&new_file], Some(&new_side));

    assert_eq!(a.upload(&old_file).await.unwrap(), LARGE as i64);
    a.put(&[&old_side]).await;
    assert_eq!(segment(&owners[0]), QUOTA);
    assert_eq!(a.update(&old_key, &old_action).await.unwrap(), old_action);
    assert_eq!(b.action(&old_key).await.unwrap(), old_action);

    let full = a.upload(&new_file).await.unwrap_err();
    assert_eq!(full.code(), Code::ResourceExhausted);
    assert_eq!(full.message(), "cache full");
    a.write(&[&new_side, &rejected], &[Code::ResourceExhausted; 2])
        .await
        .unwrap();
    assert_eq!(
        b.update(&new_key, &new_action).await.unwrap_err().code(),
        Code::FailedPrecondition
    );
    assert_eq!(b.action(&new_key).await.unwrap_err().code(), Code::NotFound);
    b.stream(&new_file, 0, 0, Code::NotFound).await;
    b.missing(
        &[&old_file, &old_side, &new_file, &new_side, &rejected],
        &[&new_file, &new_side, &rejected],
    )
    .await;
    assert_eq!(segment(&owners[0]), QUOTA);
    println!(
        "full: segment_bytes={QUOTA}, moved_file=ResourceExhausted, sidecars=ResourceExhausted, action_update=FailedPrecondition, new_action=NotFound"
    );

    restart_ports::release(added_socket);
    let added = launch_owner(1);
    append(&fleet, &members[0], &members[1]);
    assert_eq!(
        segment(&owners[1]),
        0,
        "append must not copy existing bytes"
    );
    assert_eq!(b.action(&old_key).await.unwrap(), old_action);
    b.stream(&old_file, 0, 0, Code::Ok).await;
    assert_eq!(a.upload(&new_file).await.unwrap(), LARGE as i64);
    assert_eq!(owners.each_ref().map(|dir| segment(dir)), [QUOTA, LARGE]);
    // Put the added owner's item first, opposite the roster order. The
    // client helper checks the original digest and status at both positions.
    a.write(
        &[&new_side, &rejected],
        &[Code::Ok, Code::ResourceExhausted],
    )
    .await
    .unwrap();
    assert_eq!(owners.each_ref().map(|dir| segment(dir)), [QUOTA; 2]);
    let old_direct = Client::new(&old);
    let added_direct = Client::new(&added);
    old_direct
        .read(
            &[&old_side, &new_side, &rejected],
            &[Code::Ok, Code::NotFound, Code::NotFound],
        )
        .await;
    added_direct
        .read(
            &[&old_side, &new_side, &rejected],
            &[Code::NotFound, Code::Ok, Code::NotFound],
        )
        .await;
    assert_eq!(a.update(&new_key, &new_action).await.unwrap(), new_action);
    assert_eq!(b.action(&new_key).await.unwrap(), new_action);
    b.stream(&new_file, 0, 0, Code::Ok).await;
    b.read(
        &[&old_side, &new_side, &rejected],
        &[Code::Ok, Code::Ok, Code::NotFound],
    )
    .await;
    old_direct.stream(&new_file, 0, 0, Code::NotFound).await;
    added_direct.stream(&old_file, 0, 0, Code::NotFound).await;
    assert_eq!(fs::read(&map).unwrap(), immutable_map);
    println!(
        "active: old_action=Ok, moved_file=Ok, mixed_batch=[Ok,ResourceExhausted], added_segment_growth={SIDE}, original_segment_growth=0, new_action=Ok"
    );

    drop((a, b));
    edges
        .into_iter()
        .chain(action_services)
        .chain([old, added])
        .for_each(stop);
    spools.iter().for_each(|dir| empty_spool(dir));
    let action_services = [0, 1].map(launch_action);
    let added = launch_owner(1);
    let edge = launch_edge(0);
    let cold = Client::new(&edge);
    assert_eq!(
        cold.action(&old_key).await.unwrap_err().code(),
        Code::NotFound
    );
    assert_eq!(cold.action(&new_key).await.unwrap(), new_action);
    cold.stream(&new_file, 0, 0, Code::Ok).await;
    cold.read(&[&new_side], &[Code::Ok]).await;
    drop(cold);
    stop(edge);
    println!("cold without old owner: old_action=NotFound, new_action=Ok");

    let old = launch_owner(0);
    let edges = [0, 1].map(launch_edge);
    for edge in &edges {
        let client = Client::new(edge);
        assert_eq!(client.action(&old_key).await.unwrap(), old_action);
        assert_eq!(client.action(&new_key).await.unwrap(), new_action);
        for file in [&old_file, &new_file] {
            client.complete(file).await;
            client.stream(file, 0, 0, Code::Ok).await;
        }
        client
            .read(
                &[&old_side, &new_side, &rejected],
                &[Code::Ok, Code::Ok, Code::NotFound],
            )
            .await;
    }
    assert_eq!(owners.each_ref().map(|dir| segment(dir)), [QUOTA; 2]);
    edges
        .into_iter()
        .chain(action_services)
        .chain([old, added])
        .for_each(stop);
    spools.iter().for_each(|dir| empty_spool(dir));
    println!(
        "strict reopen: both actions=Ok, file bytes and sidecars exact, rejected sidecar=NotFound, empty spools"
    );
}
