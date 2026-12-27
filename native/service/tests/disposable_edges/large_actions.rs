//! Large one-copy CAS closures remain action-shard independent across edges.
use super::{large_fixture::*, *};

const LARGE_SIZE: usize = (16 << 20) + 1;
const LARGE_LIMIT: i64 = 128 << 20;
const DEADLINE: Duration = Duration::from_secs(120);

fn large_blob_on_slot(slot: u16) -> Blob {
    let mut data: Vec<_> = (0..LARGE_SIZE)
        .map(|offset| (offset.wrapping_mul(31).wrapping_add(offset >> 12)) as u8)
        .collect();
    for nonce in 0u32..128 {
        data[..4].copy_from_slice(&nonce.to_le_bytes());
        let hash = digest(&data).hash;
        let prefix = [0, 2].map(|index| u8::from_str_radix(&hash[index..index + 2], 16).unwrap());
        if u16::from_le_bytes(prefix) % 2 == slot {
            return Blob::new(&data);
        }
    }
    panic!("no large fixture digest for CAS slot {slot}");
}

struct LargeShards {
    layout: PathBuf,
    cas_dirs: [PathBuf; 2],
    action_dirs: [PathBuf; 2],
    spool_dirs: [PathBuf; 2],
    cas_ports: [u16; 2],
    action_ports: [u16; 2],
    cas: [Service; 2],
    actions: [Service; 2],
}

fn large_layout(root: &TestRoot) -> LargeShards {
    let layout = root.path().join("large.layout");
    let cas_dirs = ["large-cas-a", "large-cas-b"].map(|name| root.store(name).unwrap());
    let action_dirs = ["large-ac-a", "large-ac-b"].map(|name| root.store(name).unwrap());
    let spool_dirs = ["large-spool-a", "large-spool-b"].map(|name| root.store(name).unwrap());
    let cas_pins = cas_dirs.each_ref().map(|dir| prepare_large(dir));
    let action_pins = action_dirs.each_ref().map(|dir| prepare(dir));

    let [cas_left, cas_right, ac_left, ac_right] = restart_ports::reserve().unwrap();
    let port = |socket: &TcpListener| socket.local_addr().unwrap().port();
    let cas_ports = [&cas_left, &cas_right].map(port);
    let action_ports = [&ac_left, &ac_right].map(port);

    assert_eq!(restart_ports::release(cas_left), cas_ports[0]);
    let cas_left = configured_owner(root, &cas_dirs[0], cas_ports[0], true);
    assert_eq!(restart_ports::release(cas_right), cas_ports[1]);
    let cas_right = configured_owner(root, &cas_dirs[1], cas_ports[1], true);

    setup(
        command()
            .arg("disposable-large-layout")
            .arg(&layout)
            .arg(member_list(cas_ports, &cas_pins))
            .arg(member_list(action_ports, &action_pins)),
    );
    for (port, dir) in action_ports.into_iter().zip(&action_dirs) {
        setup(
            command()
                .arg("disposable-bind")
                .arg(&layout)
                .arg(port.to_string())
                .arg(dir),
        );
    }

    assert_eq!(restart_ports::release(ac_left), action_ports[0]);
    let ac_left = authority(root, &layout, action_ports[0], &action_dirs[0]);
    assert_eq!(restart_ports::release(ac_right), action_ports[1]);
    let ac_right = authority(root, &layout, action_ports[1], &action_dirs[1]);
    LargeShards {
        layout,
        cas_dirs,
        action_dirs,
        spool_dirs,
        cas_ports,
        action_ports,
        cas: [cas_left, cas_right],
        actions: [ac_left, ac_right],
    }
}

fn large_edge(root: &TestRoot, layout: &Path, spool: &Path, verify: bool) -> Service {
    let mut start = edge_command(layout, Some(spool));
    start.env("FORGE_DIRECTORY_OUTPUTS", "1");
    if verify {
        start.env("FORGE_LOCAL_VERIFY", "1");
    }
    root.start(start, START).expect("large disposable edge")
}

async fn exercise_large_action_closure() {
    let root = TestRoot::new().unwrap();
    let LargeShards {
        layout,
        cas_dirs,
        action_dirs,
        spool_dirs,
        cas_ports,
        action_ports,
        cas: [cas_zero, cas_one],
        actions: [ac_zero, ac_one],
    } = large_layout(&root);
    // Publish through the streaming edge. The other edge checks receipts, including after restart.
    let left = large_edge(&root, &layout, &spool_dirs[0], false);
    let right = large_edge(&root, &layout, &spool_dirs[1], true);
    let a = Client::new(&left);
    let b = Client::new(&right);

    let large = large_blob_on_slot(0);
    let small = Blob::new(&on_slot(1, |nonce| {
        format!("surviving output {nonce}").into_bytes()
    }));
    let large_key = digest(&on_slot(0, |nonce| {
        format!("large action {nonce}").into_bytes()
    }));
    let small_key = digest(&on_slot(1, |nonce| {
        format!("independent action {nonce}").into_bytes()
    }));
    let large_result = action_result(&[&large], None);
    let small_result = action_result(&[&small], None);

    assert_eq!(a.upload(&large).await.unwrap(), LARGE_SIZE as i64);
    a.put(&[&small]).await;
    let cas_zero_client = Client::new(&cas_zero);
    let cas_one_client = Client::new(&cas_one);
    assert!(cas_zero_client.find(&[&large]).await.unwrap().is_empty());
    assert_eq!(
        cas_one_client.find(&[&large]).await.unwrap(),
        [digest(&large.data)]
    );
    assert_eq!(
        cas_zero_client.find(&[&small]).await.unwrap(),
        [digest(&small.data)]
    );
    assert!(cas_one_client.find(&[&small]).await.unwrap().is_empty());

    assert_eq!(
        a.update(&large_key, &large_result).await.unwrap(),
        large_result
    );
    assert_eq!(
        a.update(&small_key, &small_result).await.unwrap(),
        small_result
    );
    assert_eq!(b.action(&large_key).await.unwrap(), large_result);
    b.stream(&large, 0, 0, Code::Ok).await;
    assert_eq!(b.action(&small_key).await.unwrap(), small_result);
    b.stream(&small, 0, 0, Code::Ok).await;

    let oversized_key = digest(&on_slot(0, |nonce| {
        format!("oversized action {nonce}").into_bytes()
    }));
    let oversized = api::ActionResult {
        output_files: vec![api::OutputFile {
            path: "oversized.bin".into(),
            digest: Some(api::Digest {
                hash: "01".repeat(32),
                size_bytes: LARGE_LIMIT + 1,
            }),
            ..Default::default()
        }],
        ..Default::default()
    };
    assert!(a.update(&oversized_key, &oversized).await.is_err());
    miss(&b, &oversized_key).await;

    drop((a, b, cas_zero_client, cas_one_client));
    stop(left);
    stop(right);
    stop(cas_zero);

    // Reopen the same pinned data without its verifier. Fresh edges dial
    // the restarted owner, so the refusal cannot come from a stale channel.
    let cas_zero = configured_owner(&root, &cas_dirs[0], cas_ports[0], false);
    let left = large_edge(&root, &layout, &spool_dirs[0], false);
    let right = large_edge(&root, &layout, &spool_dirs[1], true);
    let streaming = Client::new(&left);
    let proof = Client::new(&right);
    assert_eq!(streaming.action(&large_key).await.unwrap(), large_result);
    assert_eq!(
        proof.action(&large_key).await.unwrap_err().code(),
        Code::Unimplemented
    );
    proof.stream(&large, 0, 0, Code::Ok).await;
    assert_eq!(proof.action(&small_key).await.unwrap(), small_result);

    lose(cas_zero).await;
    drop((streaming, proof));
    stop(left);
    stop(right);
    let offline_left = large_edge(&root, &layout, &spool_dirs[0], false);
    let offline_right = large_edge(&root, &layout, &spool_dirs[1], true);
    let offline = Client::new(&offline_right);
    miss(&offline, &large_key).await;
    assert_eq!(offline.action(&small_key).await.unwrap(), small_result);
    offline.stream(&small, 0, 0, Code::Ok).await;
    drop(offline);
    stop(offline_left);
    stop(offline_right);

    stop(ac_zero);
    stop(ac_one);
    stop(cas_one);
    let cas_zero = configured_owner(&root, &cas_dirs[0], cas_ports[0], true);
    let cas_one = configured_owner(&root, &cas_dirs[1], cas_ports[1], true);
    let ac_zero = authority(&root, &layout, action_ports[0], &action_dirs[0]);
    let ac_one = authority(&root, &layout, action_ports[1], &action_dirs[1]);
    let left = large_edge(&root, &layout, &spool_dirs[0], false);
    let right = large_edge(&root, &layout, &spool_dirs[1], true);
    let cold = Client::new(&right);
    assert_eq!(cold.action(&large_key).await.unwrap(), large_result);
    cold.stream(&large, 0, 0, Code::Ok).await;
    assert_eq!(cold.action(&small_key).await.unwrap(), small_result);

    drop(cold);
    for service in [left, right, ac_zero, ac_one, cas_zero, cas_one] {
        stop(service);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn disposable_large_action_closure_isolated_across_edges_and_owner_loss() {
    timeout(DEADLINE, exercise_large_action_closure())
        .await
        .expect("large disposable action fixture deadline");
}
