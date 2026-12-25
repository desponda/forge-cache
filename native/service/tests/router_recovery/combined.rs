//! Two independent RAM endpoints each use a live edge as their upstream.
use super::{
    BLOB_BYTES, Blob, Client, RECONNECT, TestRoot, await_action, call, check_persisted_actions,
    crash, frontend, key, owners_agree, start, stop, strict, unavailable,
};
use std::{fs::File, process::Command, time::Duration};
use tokio::time::{interval, timeout};
use tonic::Code;

async fn isolated(client: &Client, hot: &Blob, other: &Blob) {
    tokio::join!(
        call(
            "local RAM hit while edge must delegate",
            client.stream(hot, 17, 113)
        ),
        unavailable(
            "other frontend's resident key must reach its live edge",
            client.stream(other, 17, 113),
        ),
    );
}

async fn mixed_reads(client: &Client, hot: &Blob, cold: &Blob) {
    // The cold range bypasses RAM admission, so it exercises the edge on
    // every pass without replacing the exact-fit resident object.
    tokio::join!(
        call(
            "resident range during combined outage",
            client.stream(hot, 17, 113)
        ),
        call(
            "uncached range from a surviving owner",
            client.stream(cold, 23, 137)
        ),
    );
    client.verify_batch(&[(cold, true), (hot, true)]).await;
}

async fn await_absence(client: &Client, missing: &Blob) {
    timeout(RECONNECT, async {
        let mut retry = interval(Duration::from_millis(40));
        loop {
            retry.tick().await;
            match client.stream(missing, 0, 1).await {
                Err(error) if error.code() == Code::NotFound => break,
                Err(error) if error.code() == Code::Unavailable => (),
                reply => panic!("expected a verified miss after owner reopen, got {reply:?}"),
            }
        }
    })
    .await
    .expect("live edge did not reconnect to the reopened owner while authority was down");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_edges_and_disjoint_ram_hits_survive_overlapping_authority_and_owner_loss() {
    timeout(Duration::from_secs(70), exercise())
        .await
        .expect("combined live-edge recovery deadline");
}

async fn exercise() {
    let root = TestRoot::new().unwrap();
    let action_dir = root.store("combined-authority").unwrap();
    let paths = std::array::from_fn::<_, 3, _>(|slot| {
        root.store(&format!("combined-owner-{slot}")).unwrap()
    });
    let mut owners = paths
        .each_ref()
        .map(|path| start(&root, root.owner(path, 0)));
    let ports = owners.each_ref().map(|owner| owner.ready.address.port());
    let mut command = root.router(&action_dir, 0, &[ports]);
    strict(&mut command);
    let mut authority = start(&root, command);
    let port = authority.ready.address.port();
    let mut edges = std::array::from_fn::<_, 2, _>(|_| {
        let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
        command
            .env_clear()
            .arg("cluster-live-edge")
            .arg(&action_dir)
            .arg("0")
            .arg(port.to_string());
        strict(&mut command);
        start(&root, command)
    });
    let mut proxies = edges
        .each_ref()
        .map(|edge| frontend(&root, edge.ready.address.port(), BLOB_BYTES));
    let first = Client::connect_once(proxies[0].ready.address).await;
    let second = Client::connect_once(proxies[1].ready.address).await;
    let clients = [&first, &second];

    let left = Blob::new("first RAM frontend's resident object", 21, 0);
    let right = Blob::new("second RAM frontend's resident object", 22, 0);
    let cold = Blob::new("acknowledged object kept out of both RAM caches", 23, 0);
    let missing = Blob::new("never written", 24, 0);
    let present = [&left, &right, &cold];
    let (action, action_key) = key("combined recovery action");
    let original = left.action(31);
    let refused = right.action(32);
    let recovered = cold.action(33);

    call("strict seed through live edge", first.put_batch(&present)).await;
    call(
        "record action before authority loss",
        first.update(&action, &original),
    )
    .await;
    tokio::join!(
        call("warm only the first RAM cache", first.stream(&left, 0, 0)),
        call(
            "warm only the second RAM cache",
            second.stream(&right, 0, 0)
        ),
    );

    crash(&mut authority);
    crash(&mut owners[1]);
    {
        // Simulate publisher admission intent without changing membership.
        // Each live edge must delegate misses to the stopped authority.
        let intent = File::open(&action_dir).unwrap();
        intent
            .try_lock()
            .expect("hold placement publication intent");
        tokio::join!(
            isolated(&first, &left, &right),
            isolated(&second, &right, &left)
        );
    }

    tokio::join!(
        mixed_reads(&first, &left, &cold),
        mixed_reads(&second, &right, &cold)
    );
    for client in clients {
        unavailable(
            "an unavailable replica leaves the miss unproven",
            client.stream(&missing, 0, 1),
        )
        .await;
        unavailable(
            "presence is delegated to the stopped authority",
            client.missing(&cold),
        )
        .await;
        unavailable(
            "action read is delegated to the stopped authority",
            client.action(&action),
        )
        .await;
    }
    unavailable(
        "overwrite during authority loss",
        second.update(&action, &refused),
    )
    .await;

    let mut command = root.owner(&paths[1], ports[1]);
    command.env("FORGE_REQUIRE_EXISTING_STORE", "1");
    owners[1] = start(&root, command);
    assert_eq!(owners[1].ready.address.port(), ports[1]);
    let reopened = Client::connect(owners[1].ready.address).await;
    owners_agree(&[(0, reopened)], &present, &[&missing]).await;
    // The authority is still absent. A definitive miss now requires the
    // original edge transports to reconnect to the returning pinned owner.
    tokio::join!(
        await_absence(&first, &missing),
        await_absence(&second, &missing)
    );
    tokio::join!(
        mixed_reads(&first, &left, &cold),
        mixed_reads(&second, &right, &cold)
    );

    let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    strict(
        command
            .env_clear()
            .arg("cluster-current")
            .arg(&action_dir)
            .arg(port.to_string()),
    );
    authority = start(&root, command);
    assert_eq!(authority.ready.address.port(), port);
    tokio::join!(
        await_action(&first, &action, &original),
        await_action(&second, &action, &original)
    );
    call(
        "replace action after strict reopen",
        second.update(&action, &recovered),
    )
    .await;
    for client in clients {
        assert_eq!(
            call("read exact replacement action", client.action(&action)).await,
            recovered
        );
        assert!(
            call("present digest after reconnect", client.missing(&cold))
                .await
                .is_empty()
        );
        assert_eq!(
            call("absent digest after reconnect", client.missing(&missing)).await,
            std::slice::from_ref(&missing.digest),
        );
    }

    drop((first, second));
    for process in proxies.iter_mut().chain(&mut edges) {
        stop(process);
    }
    stop(&mut authority);
    check_persisted_actions(&action_dir, &[(&action_key, &action, Some(&recovered))]);
    for owner in &mut owners {
        stop(owner);
    }
}
