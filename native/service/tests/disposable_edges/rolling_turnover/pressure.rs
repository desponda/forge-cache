//! A one-block owner retains the last acknowledged distinct upload. A
//! two-record action shard retains the hot entry and the last cold publication.
use super::*;
use forge_service::store::{STORE_SEGMENT_FILE, Store};
use std::os::unix::fs::MetadataExt;

const ROUNDS: u8 = 66;
const ACTION_BYTES: u64 = 4096;

fn key(slot: u16, label: &str) -> (api::Digest, Vec<u8>) {
    let bytes = on_slot(slot, |nonce| {
        format!("pressure {label} {nonce}").into_bytes()
    });
    (digest(&bytes), bytes)
}

fn shard(map: &Path, port: u16, dir: &Path, count: &str) -> Command {
    let mut cmd = command();
    cmd.arg("disposable-actions")
        .arg(map)
        .arg(port.to_string())
        .arg(dir)
        .args(["--turnover", count, &ACTION_BYTES.to_string()]);
    cmd
}

fn assert_capacity(fleet: &Fleet<'_>, dirs: &[PathBuf]) {
    let view = capacity(fleet, true, dirs.len() as u64);
    let report = &view["read_owners"];
    let used = (BLOCK * dirs.len()).to_string();
    assert_eq!(report["totals"]["indexed_chunk_bytes"], used);
    for (i, dir) in dirs.iter().enumerate() {
        let stats = &report["owners"][i]["capacity"];
        assert_eq!(stats["objects"]["used"], "1");
        assert_eq!(stats["objects"]["limit"], "1");
        assert_eq!(stats["committed_end_bytes"], BLOCK.to_string());
        assert_eq!(stats["reserved_tail_bytes"], "0");
        let file = fs::metadata(dir.join(STORE_SEGMENT_FILE)).unwrap();
        assert_eq!(file.len(), BLOCK as u64);
        assert_eq!(stats["payload_file_bytes"], file.len().to_string());
        // The allocation sample describes blocks reserved by the filesystem.
        // It does not count writes or flushes.
        assert_eq!(
            stats["payload_allocated_bytes"],
            (file.blocks() * 512).to_string()
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rolling_turnover_under_combined_pressure() {
    timeout(Duration::from_secs(120), exercise())
        .await
        .expect("combined turnover deadline");
}

async fn exercise() {
    let root = TestRoot::new().unwrap();
    let map = root.path().join("pressure.layout");
    let cas_dirs = ["cas0", "cas1", "cas2"].map(|name| root.store(name).unwrap());
    let action_dirs = ["ac0", "ac1"].map(|name| root.store(name).unwrap());
    let pins = cas_dirs.each_ref().map(|dir| prepare_cas(dir));
    let action_pins = action_dirs.each_ref().map(|dir| prepare(dir));
    let [cas0, cas1, cas2, ac0, ac1] = restart_ports::reserve().unwrap();
    let [port0, port1, port2, ac_port0, ac_port1] =
        [&cas0, &cas1, &cas2, &ac0, &ac1].map(|s| s.local_addr().unwrap().port());
    let action_ports = [ac_port0, ac_port1];
    let mut owners = [cas0, cas1]
        .into_iter()
        .enumerate()
        .map(|(i, socket)| turnover_owner(&root, &cas_dirs[i], restart_ports::release(socket), 1))
        .collect::<Vec<_>>();
    setup(
        command()
            .arg("disposable-turnover-layout")
            .arg(&map)
            .arg(member_list(
                [port0, port1],
                &[pins[0].clone(), pins[1].clone()],
            ))
            .arg(member_list(action_ports, &action_pins)),
    );
    for (i, socket) in [ac0, ac1].into_iter().enumerate() {
        setup(
            command()
                .arg("disposable-bind")
                .arg(&map)
                .arg(restart_ports::release(socket).to_string())
                .arg(&action_dirs[i]),
        );
    }
    let start_shards = || {
        [0, 1].map(|i| {
            root.start(shard(&map, action_ports[i], &action_dirs[i], "2"), START)
                .unwrap()
        })
    };
    let actions = start_shards();
    let fleet = Fleet::enroll(&map, ["a", "b"].map(|name| root.path().join(name)));
    let start_edges = || [0, 1].map(|i| root.start(fleet.edge_command(i, 0), START).unwrap());
    let edges = start_edges();
    let clients = edges.each_ref().map(Client::new);
    let genesis = save_cut(&fleet, 0, "active", |i, _| fleet.command(i, "status"));
    let base = Placement::initial(2).unwrap();
    let next = base.append(1).unwrap();
    let stable = artifact(250, |hash| base.route(hash) == 1 && next.route(hash) == 1);
    let hot_result = action_result(&[&stable], None);
    let (hot, _) = key(0, "hot");
    let (mut cold, _) = key(0, "metadata-only victim");
    let (witness, witness_bytes) = key(1, "stale payload witness");
    clients[0].put(&[&stable]).await;
    for row in [&hot, &cold] {
        assert_eq!(
            clients[0].update(row, &hot_result).await.unwrap(),
            hot_result
        );
    }

    // Every churn key moves from CAS0 to CAS2. The last pre-append key
    // remains solely on CAS0 after activation and throughout later churn.
    let payloads = (0..ROUNDS)
        .map(|i| artifact(i, |hash| base.route(hash) == 0 && next.route(hash) == 2))
        .collect::<Vec<_>>();
    let witness_result = action_result(&[&payloads[0]], None);
    let mut latest_result = hot_result.clone();
    let mut offered_action_bytes = 0;
    let mut active = genesis;
    let half = ROUNDS as usize / 2;
    let mut cas2 = Some(cas2);
    for (i, blob) in payloads.iter().enumerate() {
        if i == half {
            assert_capacity(&fleet, &cas_dirs[..2]);
            owners.push(turnover_owner(
                &root,
                &cas_dirs[2],
                restart_ports::release(cas2.take().unwrap()),
                1,
            ));
            let pending = append(&fleet, 1, &active, &format!("{port2}={}", pins[2]));
            active = activate(&fleet, 1, &pending);
        }
        let writer = &clients[i % 2];
        let reader = &clients[1 - i % 2];
        assert_eq!(reader.action(&hot).await.unwrap(), hot_result);
        if i % 2 == 0 {
            assert_eq!(writer.upload(blob).await.unwrap(), BLOCK as i64);
        } else {
            writer.put(&[blob]).await;
        }
        let new = key(0, &format!("row {i}")).0;
        latest_result = action_result(&[blob], None);
        let component = "output".repeat(32);
        latest_result.output_files[0].path = format!("{component}/{component}/{component}/{i}.out");
        offered_action_bytes += latest_result.encoded_len() as u64;
        assert_eq!(
            writer.update(&new, &latest_result).await.unwrap(),
            latest_result
        );
        miss(reader, &cold).await;
        cold = new;
        reader.read(&[blob, &stable], &[Code::Ok; 2]).await;
        if i == 0 {
            // The retired action had a healthy dependency. Its miss is
            // from action eviction and unrelated to missing CAS data.
            assert_eq!(
                writer.update(&witness, &witness_result).await.unwrap(),
                witness_result
            );
        }
        if i == 1 {
            miss(reader, &witness).await;
            reader.read(&[&payloads[0]], &[Code::NotFound]).await;
            let refused = key(1, "dangling publication").0;
            assert_eq!(
                writer
                    .update(&refused, &witness_result)
                    .await
                    .unwrap_err()
                    .code(),
                Code::FailedPrecondition
            );
        }
        if i >= half {
            reader.stream(&payloads[half - 1], 19, 127, Code::Ok).await;
        }
        let dir = &cas_dirs[if i < half { 0 } else { 2 }];
        assert_eq!(
            fs::metadata(dir.join(STORE_SEGMENT_FILE)).unwrap().len(),
            BLOCK as u64
        );
    }
    assert!(offered_action_bytes > 8 * ACTION_BYTES);
    println!(
        "turnover: {} acknowledged writes, {} replacements, {} submitted CAS bytes",
        ROUNDS,
        ROUNDS - 2,
        usize::from(ROUNDS) * BLOCK
    );
    let last = payloads.last().unwrap();
    let historical = &payloads[half - 1];
    direct_presence(&owners[0], &pins[0], historical, Some(true)).await;
    direct_presence(&owners[2], &pins[2], historical, Some(false)).await;
    direct_presence(&owners[2], &pins[2], last, Some(true)).await;
    assert_capacity(&fleet, &cas_dirs);
    for client in &clients {
        assert_eq!(client.action(&cold).await.unwrap(), latest_result);
        client.stream(last, 0, 0, Code::Ok).await;
        miss(client, &witness).await;
    }

    let mut oversized = hot_result.clone();
    let file = oversized.output_files.pop().unwrap();
    oversized.output_files = (0..32)
        .map(|i| api::OutputFile {
            path: format!("{i:02}-{}.out", "x".repeat(160)),
            ..file.clone()
        })
        .collect();
    assert_eq!(
        clients[0]
            .update(&hot, &oversized)
            .await
            .unwrap_err()
            .code(),
        Code::ResourceExhausted
    );
    assert_eq!(clients[1].action(&hot).await.unwrap(), hot_result);
    assert_eq!(clients[1].action(&cold).await.unwrap(), latest_result);

    drop(clients);
    for node in edges.into_iter().chain(actions).chain(owners) {
        stop(node);
    }
    reject(
        &mut shard(&map, ac_port0, &action_dirs[0], "1"),
        "existing actions exceed turnover limits",
    );
    for (i, dir) in action_dirs.iter().enumerate() {
        let store = Store::open_existing(dir, 16 << 20, 1024, 4096).unwrap();
        let usage = store.inventory_summary().unwrap();
        assert_eq!(usage.actions, [2, 1][i]);
        assert!(usage.action_bytes > 0 && usage.action_bytes <= ACTION_BYTES);
        assert_eq!((usage.objects, usage.committed_end), (0, 0));
        if i == 1 {
            let digest = Sha256::digest(&witness_bytes).into();
            assert!(
                store
                    .get_action(digest, witness_bytes.len() as u64)
                    .unwrap()
                    .is_some()
            );
        }
    }

    let owners = [port0, port1, port2]
        .into_iter()
        .enumerate()
        .map(|(i, port)| turnover_owner(&root, &cas_dirs[i], port, 1))
        .collect::<Vec<_>>();
    let actions = start_shards();
    let edges = start_edges();
    let clients = edges.each_ref().map(Client::new);
    still_at(&fleet, &active);
    for client in &clients {
        assert_eq!(client.action(&hot).await.unwrap(), hot_result);
        assert_eq!(client.action(&cold).await.unwrap(), latest_result);
        miss(client, &witness).await;
        client
            .read(&[historical, last, &stable], &[Code::Ok; 3])
            .await;
        client
            .read(&[&payloads[0], &payloads[half]], &[Code::NotFound; 2])
            .await;
        miss(client, &key(0, "metadata-only victim").0).await;
    }
    assert_capacity(&fleet, &cas_dirs);
    // Restoring bytes revives the retained record without republishing it.
    clients[0].put(&[&payloads[0]]).await;
    assert_eq!(clients[1].action(&witness).await.unwrap(), witness_result);
    miss(&clients[1], &cold).await;
    assert_eq!(clients[1].action(&hot).await.unwrap(), hot_result);
    assert_capacity(&fleet, &cas_dirs);
    drop(clients);
    for node in edges.into_iter().chain(actions).chain(owners) {
        stop(node);
    }
}
