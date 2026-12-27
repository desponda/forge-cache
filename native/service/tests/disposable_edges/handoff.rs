//! A live edge can finish an admitted download after its only copy is lost.
use super::*;
use placement_oracle::Placement;
use serde_json::Value;
use sha2::{Digest as _, Sha256};

fn moved_output() -> Blob {
    let original = Placement::initial(2).unwrap();
    let active = original.append(1).unwrap();
    for nonce in 0..256 {
        let data = format!("old-only handoff output {nonce}");
        let key = Sha256::digest(data.as_bytes()).into();
        if original.route(&key) == 0 && active.route(&key) == 2 {
            return Blob::new(data.as_bytes());
        }
    }
    panic!("no output witness moving from CAS slot 0 to CAS slot 2");
}

async fn exercise(hot_enabled: bool) {
    let Shards {
        root,
        layout,
        cas: [old, surviving],
        actions,
        ..
    } = start_shards();
    let state = root.path().join("handoff-live");
    let live = |verb| fleet_command(verb, &layout, &state);
    setup(&mut live("init"));
    let [handoff, plain] = [true, false].map(|enabled| {
        let mut cmd = live("edge");
        cmd.arg("0");
        if enabled {
            cmd.env("FORGE_DISPOSABLE_HANDOFF", "1");
            if hot_enabled {
                cmd.env("FORGE_FRONTEND_RAM_BYTES", "65536")
                    .env("FORGE_FRONTEND_RAM_COALESCE", "1");
            }
        }
        root.start(cmd, START).expect("start live edge")
    });

    let output = moved_output();
    let key = digest(b"handoff during live append");
    let expected = action_result(&[&output], None);
    let writer = Client::new(&plain);
    writer.put(&[&output]).await;
    assert_eq!(writer.update(&key, &expected).await.unwrap(), expected);
    Client::new(&old).read(&[&output], &[Code::Ok]).await;
    Client::new(&surviving)
        .read(&[&output], &[Code::NotFound])
        .await;
    drop(writer);

    let new_dir = root.store("handoff-candidate").unwrap();
    let pin = prepare(&new_dir);
    let [new_port] = restart_ports::reserve().unwrap();
    let new_port = restart_ports::release(new_port);
    let candidate = owner(&root, &new_dir, new_port);
    let prepared: Value =
        serde_json::from_str(&setup(live("prepare").arg(format!("{new_port}={pin}")))).unwrap();
    assert_eq!(prepared["phase"], "prepared");
    assert_eq!(prepared["original_owners"], 2);
    assert_eq!(prepared["target_owners"], 3);
    Client::new(&candidate)
        .read(&[&output], &[Code::NotFound])
        .await;
    let stage = prepared["stage_sha256"].as_str().unwrap();
    let activate = || {
        let active: Value = serde_json::from_str(&setup(live("activate").arg(stage))).unwrap();
        let mut expected_active = prepared.clone();
        expected_active["phase"] = Value::from("active");
        assert_eq!(active, expected_active);
    };
    if !hot_enabled {
        activate();
    }
    timeout(Duration::from_secs(5), async {
        let admitted = Client::new(&handoff);
        assert_eq!(admitted.action(&key).await.unwrap(), expected);
        drop(admitted);

        // With both modes on, the read follows a cutover that happened
        // after the hit. No client has warmed the recency cache.
        if hot_enabled {
            activate();
        }

        let mut old = old;
        let address = old.ready.address;
        let stopped = old
            .crash(Duration::from_secs(1))
            .expect("kill and reap the sole copy");
        assert_eq!(stopped.status.signal(), Some(9));
        assert_eq!(
            TcpStream::connect(address).await.unwrap_err().kind(),
            ErrorKind::ConnectionRefused
        );

        // Even a new connection to this edge can consume the reservation.
        // The other edge has never requested the action.
        let fresh = Client::new(&handoff);
        let other = Client::new(&plain);
        tokio::join!(fresh.stream(&output, 0, 0, Code::Ok), async {
            other.ready_for(&[&output], &[&output]).await;
            other.stream(&output, 0, 0, Code::NotFound).await;
        },);
        fresh.read(&[&output, &output], &[Code::Ok; 2]).await;
        fresh.ready_for(&[&output], &[&output]).await;
        miss(&fresh, &key).await;
    })
    .await
    .expect("cut and read within the handoff window");

    for service in [handoff, plain, surviving, candidate]
        .into_iter()
        .chain(actions)
    {
        stop(service);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn disposable_live_handoff_survives_loss_of_old_only_copy() {
    timeout(Duration::from_secs(90), exercise(false))
        .await
        .expect("live handoff fixture deadline");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn disposable_live_hot_cache_does_not_bypass_handoff_on_owner_loss() {
    timeout(Duration::from_secs(90), exercise(true))
        .await
        .expect("combined cache fixture deadline");
}

#[test]
fn disposable_large_edge_refuses_handoff() {
    use super::large_fixture::{assert_empty, edge_command, large_owner, prepare_large};

    let root = TestRoot::new().unwrap();
    let layout = root.path().join("large.layout");
    let cas = root.store("large-cas").unwrap();
    let spool = root.store("large-spool").unwrap();
    let action_pins = ["ac-a", "ac-b"].map(|name| prepare(&root.store(name).unwrap()));
    let cas_pin = prepare_large(&cas);
    let [cas_port, ac_a, ac_b] = restart_ports::reserve().unwrap();
    let action_ports = [&ac_a, &ac_b].map(|socket| socket.local_addr().unwrap().port());
    let cas_port = restart_ports::release(cas_port);
    let serving = large_owner(&root, &cas, cas_port);
    setup(
        command()
            .arg("disposable-large-layout")
            .arg(&layout)
            .arg(format!("{cas_port}={cas_pin}"))
            .arg(member_list(action_ports, &action_pins)),
    );
    let mut cli = edge_command(&layout, Some(&spool));
    let result = process::output(cli.env("FORGE_DISPOSABLE_HANDOFF", "1"), START, 8192)
        .expect("bounded handoff refusal");
    assert_eq!(result.status.code(), Some(1), "{result:?}");
    assert!(result.stdout.is_empty(), "{result:?}");
    assert!(
        String::from_utf8_lossy(&result.stderr)
            .contains("disposable handoff requires a standard layout"),
        "{result:?}"
    );
    assert_empty(&spool);
    stop(serving);
}
