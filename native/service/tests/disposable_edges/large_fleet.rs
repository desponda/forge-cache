//! A large fleet carries exact CAS data across mixed prepared and active roots.
use super::{large_fixture::*, *};
use placement_oracle::Placement;
use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};
use std::fs;
use tonic::transport::Endpoint;
use wire::build::bazel::remote::execution::v2::capabilities_client::CapabilitiesClient;

fn hex(text: &str) -> &str {
    assert_eq!(text.len(), 64, "{text:?}");
    assert!(text.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')));
    assert!(text.bytes().any(|b| b != b'0'));
    text
}

fn id(command: &mut Command) -> String {
    let text = setup(command);
    hex(text.strip_suffix('\n').expect("one LF-terminated ID")).to_owned()
}

fn receipt(command: &mut Command, file: Option<&Path>) -> Value {
    let text = setup(command);
    let row: Value = serde_json::from_str(&text).expect("one fleet receipt");
    assert_eq!(text, format!("{row}\n"));
    if let Some(file) = file {
        fs::write(file, text).unwrap();
    }
    row
}

fn moved(placement: &Placement, label: &str) -> Blob {
    for nonce in 0..128 {
        let bytes = format!("large fleet {label} {nonce}");
        if placement.route(&Sha256::digest(bytes.as_bytes()).into()) == 1 {
            return Blob::new(bytes.as_bytes());
        }
    }
    panic!("no moved digest for {label}");
}

async fn check_large_profile(edge: &Service) {
    let endpoint = Endpoint::from_shared(format!("http://{}", edge.ready.address))
        .unwrap()
        .connect_timeout(RPC)
        .timeout(RPC);
    let reply = CapabilitiesClient::new(endpoint.connect_lazy())
        .get_capabilities(api::GetCapabilitiesRequest::default())
        .await
        .expect("edge capabilities")
        .into_inner();
    assert_eq!(
        reply.cache_capabilities.unwrap().max_cas_blob_size_bytes,
        128 << 20
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn large_fleet_keeps_both_directions_readable_in_mixed_placement() {
    timeout(Duration::from_secs(120), exercise())
        .await
        .expect("large fleet append deadline");
}

async fn exercise() {
    let root = TestRoot::new().unwrap();
    let map = root.path().join("large.layout");
    let states = ["left-state", "right-state"].map(|name| root.path().join(name));
    let spools =
        ["left-spool", "right-spool"].map(|name| root.store(name).unwrap().canonicalize().unwrap());
    let [base_dir, candidate_dir, ac_a, ac_b] =
        ["base", "candidate", "ac-a", "ac-b"].map(|name| root.store(name).unwrap());
    let [base_pin, candidate_pin] = [&base_dir, &candidate_dir].map(|dir| prepare_large(dir));
    let pins = [&ac_a, &ac_b].map(|dir| prepare(dir));
    let [base_socket, candidate_socket, a_socket, b_socket] = restart_ports::reserve().unwrap();
    let ac_ports = [&a_socket, &b_socket].map(|socket| socket.local_addr().unwrap().port());
    let base = inventory_owner(&root, &base_dir, restart_ports::release(base_socket));
    setup(
        command()
            .arg("disposable-large-layout")
            .arg(&map)
            .arg(format!("{}={base_pin}", base.ready.address.port()))
            .arg(member_list(ac_ports, &pins)),
    );
    let original_map = fs::read(&map).unwrap();
    let base_sha = digest(&original_map).hash;
    for (port, dir) in ac_ports.into_iter().zip([&ac_a, &ac_b]) {
        setup(
            command()
                .arg("disposable-bind")
                .arg(&map)
                .arg(port.to_string())
                .arg(dir),
        );
    }
    let authorities = [
        authority(&root, &map, restart_ports::release(a_socket), &ac_a),
        authority(&root, &map, restart_ports::release(b_socket), &ac_b),
    ];

    let cli = |i: usize, verb: &str| fleet_command(verb, &map, &states[i]);
    let ids = [0, 1].map(|i| id(cli(i, "init").args(["--fleet", "2"])));
    assert_ne!(ids[0], ids[1]);
    let roster = ids.join(",");
    let fleet = id(cli(0, "bind").arg(&roster));
    assert_eq!(id(cli(1, "bind").arg(&roster)), fleet);
    let expected = |i: usize, phase: &str, stage: Option<&str>| {
        json!({
            "phase": phase,
            "base_sha256": base_sha,
            "stage_sha256": stage,
            "original_owners": 1,
            "target_owners": if stage.is_some() { 2 } else { 1 },
            "moved_buckets": if stage.is_some() { 32_768 } else { 0 },
            "total_buckets": 65_536,
            "root_id": ids[i],
            "fleet_sha256": fleet,
        })
    };
    let edges = [0, 1].map(|i| {
        assert_eq!(
            receipt(&mut cli(i, "status"), None),
            expected(i, "base", None)
        );
        let mut command = cli(i, "edge");
        command
            .args(["0", "--fleet", &fleet, "--spool"])
            .arg(&spools[i]);
        root.start(command, START)
            .expect("large fleet edge with private spool")
    });
    for edge in &edges {
        check_large_profile(edge).await;
    }
    let [left, right] = edges.each_ref().map(Client::new);
    let from_base = Client::new(&base);
    let placement = Placement::initial(1).unwrap().append(1).unwrap();
    let [before, prepared_write, active_write, after] =
        ["before", "prepared writer", "active writer", "after"]
            .map(|label| moved(&placement, label));

    assert_eq!(
        left.upload(&before).await.unwrap(),
        before.data.len() as i64
    );
    let action_key = digest(b"retained large fleet action");
    let action = action_result(&[&before], None);
    assert_eq!(left.update(&action_key, &action).await.unwrap(), action);
    assert_eq!(right.action(&action_key).await.unwrap(), action);
    right.stream(&before, 7, 11, Code::Ok).await;

    let port = restart_ports::release(candidate_socket);
    let candidate = inventory_owner(&root, &candidate_dir, port);
    let from_candidate = Client::new(&candidate);
    let addition = format!("{port}={candidate_pin}");
    let paths = |label| [0, 1].map(|i| root.path().join(format!("{label}-{i}.json")));
    let prepared = paths("prepared");
    let proposal = receipt(cli(0, "prepare").arg(&addition), Some(&prepared[0]));
    let stage = hex(proposal["stage_sha256"].as_str().unwrap());
    assert_eq!(proposal, expected(0, "prepared", Some(stage)));
    assert_eq!(
        receipt(cli(1, "prepare").arg(&addition), Some(&prepared[1])),
        expected(1, "prepared", Some(stage))
    );

    let active = paths("active");
    assert_eq!(
        receipt(
            cli(0, "activate").arg(stage).args(&prepared),
            Some(&active[0])
        ),
        expected(0, "active", Some(stage))
    );
    assert_eq!(
        receipt(&mut cli(1, "status"), None),
        expected(1, "prepared", Some(stage))
    );
    refused(cli(0, "verify").arg(stage).args([&active[0], &prepared[1]]));

    // Both digests move under the independent oracle. Prepared writes
    // still go to the base while active writes go to the candidate.
    assert_eq!(
        right.upload(&prepared_write).await.unwrap(),
        prepared_write.data.len() as i64
    );
    assert_eq!(
        left.upload(&active_write).await.unwrap(),
        active_write.data.len() as i64
    );
    left.stream(&prepared_write, 7, 11, Code::Ok).await;
    right.stream(&active_write, 7, 11, Code::Ok).await;
    left.complete(&prepared_write).await;
    right.complete(&active_write).await;
    let mixed = [&before, &prepared_write, &active_write];
    let [ok, missing] = [Code::Ok, Code::NotFound];
    from_base.read(&mixed, &[ok, ok, missing]).await;
    from_candidate.read(&mixed, &[missing, missing, ok]).await;
    left.read(&mixed, &[ok; 3]).await;
    right.read(&mixed, &[ok; 3]).await;

    // Use the real active receipt for the left root together with the
    // right root's original prepared receipt to finish the same stage.
    assert_eq!(
        receipt(
            cli(1, "activate")
                .arg(stage)
                .args([&active[0], &prepared[1]]),
            Some(&active[1])
        ),
        expected(1, "active", Some(stage))
    );
    for i in 0..2 {
        assert_eq!(
            receipt(cli(i, "verify").arg(stage).args(&active), None),
            expected(i, "active", Some(stage))
        );
    }
    assert_eq!(right.upload(&after).await.unwrap(), after.data.len() as i64);
    let all = [&before, &prepared_write, &active_write, &after];
    for client in [&left, &right] {
        client.read(&all, &[ok; 4]).await;
        client.stream(&after, 0, 0, ok).await;
        assert_eq!(client.action(&action_key).await.unwrap(), action);
    }
    from_base.read(&all, &[ok, ok, missing, missing]).await;
    from_candidate.read(&all, &[missing, missing, ok, ok]).await;
    assert_eq!(fs::read(&map).unwrap(), original_map);

    drop((left, right, from_base, from_candidate));
    edges
        .into_iter()
        .chain(authorities)
        .chain([base, candidate])
        .for_each(stop);
    for spool in &spools {
        assert_empty(spool);
    }
}
