//! A second CAS rotation separates pending failures without revoking verified RAM bytes.
use super::{
    hot_phase::{Gate, read},
    rolling_growth::Reports,
    rolling_support::Fleet,
    *,
};
use tonic::transport::Endpoint;

const HELD_READ: Duration = Duration::from_secs(22);

fn replace(
    fleet: &Fleet<'_>,
    generation: u64,
    active: &Reports,
    previous_pin: &str,
    port: u16,
    pin: &str,
) -> Reports {
    let destination = format!("{port}={pin}");
    // Keep status/verify round trips outside the held owner's proof budget.
    let capture = |phase: &str, run: &mut dyn FnMut(usize, &[PathBuf; 2]) -> String| {
        let paths = [0, 1].map(|i| {
            fleet
                .map
                .with_file_name(format!("rotation-{generation}-{phase}-{i}.json"))
        });
        let heads = [0, 1].map(|i| {
            let output = run(i, &paths);
            let row = fleet.save(i, &output, phase, generation, &paths[i]);
            row["head_sha256"].as_str().unwrap().to_owned()
        });
        let [head, follower] = heads;
        assert_eq!(head, follower);
        Reports { paths, head }
    };
    let prepared = capture("prepared", &mut |index, receipts| {
        let mut cmd = fleet.command(index, "replace");
        cmd.args([
            active.head.as_str(),
            "1",
            previous_pin,
            destination.as_str(),
        ])
        .args(&active.paths);
        if index == 1 {
            cmd.arg(&receipts[0]);
        }
        setup(&mut cmd)
    });
    assert_ne!(active.head, prepared.head);
    let next = capture("active", &mut |index, _| {
        setup(
            fleet
                .command(index, "activate")
                .arg(&prepared.head)
                .args(&prepared.paths),
        )
    });
    assert_eq!(next.head, prepared.head);
    next
}

async fn exercise() {
    let Shards {
        root,
        layout,
        cas_dirs,
        cas_ports,
        cas_pins,
        cas: [survivor, original],
        actions,
        ..
    } = start_shards();
    let fleet = Fleet::enroll(
        &layout,
        ["first-root", "second-root"].map(|name| root.path().join(name)),
    );
    let genesis = fleet.capture_pair(0, "active", |index, _| fleet.command(index, "status"));
    let [hot, cold] = [0, 1].map(|index| {
        let mut cmd = fleet.edge_command(index, 0);
        if index == 0 {
            cmd.env("FORGE_DISPOSABLE_HANDOFF", "1")
                .env("FORGE_FRONTEND_RAM_BYTES", "65536")
                .env("FORGE_FRONTEND_RAM_ADMISSION", "second-hit")
                .env("FORGE_FRONTEND_RAM_COALESCE", "1");
        }
        root.start(cmd, START).expect("rolling edge")
    });
    let [hot_rpc, cold_rpc] = [&hot, &cold].map(Client::new);
    let blob = |label| {
        Blob::new(&on_slot(1, |nonce| {
            format!("rolling RAM {label} {nonce}").into_bytes()
        }))
    };
    let resident = blob("original output");
    let fresh = blob("second replacement output");
    let key = digest(b"rolling RAM original action");
    let result = action_result(&[&resident], None);
    cold_rpc.put(&[&resident]).await;
    assert_eq!(cold_rpc.update(&key, &result).await.unwrap(), result);
    assert_eq!(cold_rpc.action(&key).await.unwrap(), result);
    for _ in 0..2 {
        hot_rpc.stream(&resident, 0, 0, Code::Ok).await;
    }
    stop(original);

    let [first_socket, newest_socket] = restart_ports::reserve().unwrap();
    let [(first_owner, first_pin), (newest, newest_pin)] = [
        ("first-replacement", first_socket),
        ("second-replacement", newest_socket),
    ]
    .map(|(name, socket)| {
        let dir = root.store(name).unwrap();
        let pin = prepare(&dir);
        let service = owner(&root, &dir, restart_ports::release(socket));
        (service, pin)
    });
    let mut gate = Gate::start(first_owner.ready.address, first_pin.clone(), HELD_READ).await;
    let first_active = replace(&fleet, 1, &genesis, &cas_pins[1], gate.port, &first_pin);

    let id = digest(&fresh.data);
    let name = format!("blobs/{}/{}", id.hash, id.size_bytes);
    let channel = Endpoint::from_shared(format!("http://{}", hot.ready.address))
        .unwrap()
        .connect_timeout(RPC)
        .connect_lazy();
    let old = read(channel.clone(), &name, fresh.data.len(), HELD_READ);
    tokio::pin!(old);
    tokio::select! {
        response = &mut old => panic!("first replacement did not hold the miss: {response:?}"),
        arrived = timeout(RPC, &mut gate.arrived) => arrived.unwrap().unwrap(),
    }

    // The proxy holds a genuine reply that was obtained before fencing.
    // Stop its backing owner before either root accepts the new pin.
    lose(first_owner).await;
    let newest_active = replace(
        &fleet,
        2,
        &first_active,
        &first_pin,
        newest.ready.address.port(),
        &newest_pin,
    );
    assert_eq!(cold_rpc.upload(&fresh).await.unwrap(), id.size_bytes);

    let post_ack = read(channel, &name, fresh.data.len(), RPC);
    tokio::select! {
        response = &mut old => panic!("retired read completed before release: {response:?}"),
        response = timeout(RPC, post_ack) => {
            assert_eq!(
                response.expect("fresh read waited on the old miss").unwrap(),
                fresh.data
            );
        }
    }
    gate.release();
    assert_eq!(
        timeout(RPC, &mut old).await.unwrap().unwrap_err().code(),
        Code::NotFound
    );

    Client::new(&newest).read(&[&fresh], &[Code::Ok]).await;
    for (index, receipt) in newest_active.paths.iter().enumerate() {
        let verified = setup(
            fleet
                .command(index, "verify")
                .arg(&newest_active.head)
                .args(&newest_active.paths),
        );
        assert_eq!(verified, std::fs::read_to_string(receipt).unwrap());
    }

    // Bring the original pin back with its verified bytes. It is still
    // retired from the current routes, even while reachable on loopback.
    let retired = owner(&root, &cas_dirs[1], cas_ports[1]);
    Client::new(&retired)
        .read(&[&resident, &fresh], &[Code::Ok, Code::NotFound])
        .await;
    hot_rpc.stream(&resident, 0, 0, Code::Ok).await;
    cold_rpc.stream(&resident, 0, 0, Code::NotFound).await;
    for client in [&hot_rpc, &cold_rpc] {
        client.missing(&[&resident, &fresh], &[&resident]).await;
        miss(client, &key).await;
    }
    assert_eq!(
        hot_rpc.action(&key).await.unwrap_err().code(),
        Code::NotFound
    );
    // Same digest and action metadata only recover with a fresh copy at
    // the current pin. The retired disk's bytes never authorize another hit.
    cold_rpc.put(&[&resident]).await;
    for client in [&hot_rpc, &cold_rpc] {
        assert_eq!(client.action(&key).await.unwrap(), result);
    }
    Client::new(&newest).read(&[&resident], &[Code::Ok]).await;
    assert_eq!(gate.reads(), 1, "a request revisited the first replacement");
    drop((hot_rpc, cold_rpc));
    for service in [hot, cold, survivor, retired, newest]
        .into_iter()
        .chain(actions)
    {
        stop(service);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rolling_hot_read_after_second_replacement_uses_the_new_pin() {
    timeout(Duration::from_secs(120), exercise())
        .await
        .expect("rolling RAM fixture deadline");
}
