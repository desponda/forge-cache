//! A durable active record can precede a successful adoption receipt.
use super::*;
use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};
use std::fs::{self, File};

fn live(verb: &str, map: &Path, state: &Path) -> Command {
    let mut cmd = command();
    cmd.arg(format!("disposable-live-{verb}"))
        .arg(map)
        .arg(state);
    cmd
}

fn receipt(cmd: &mut Command) -> Value {
    let output = setup(cmd);
    let line = output.strip_suffix('\n').expect("LF-terminated receipt");
    assert!(!line.contains('\n'), "{output:?}");
    serde_json::from_str(line).expect("one receipt")
}

fn adoption_pending(cmd: &mut Command) {
    let output = process::output(cmd, START, 4096).expect("bounded adoption refusal");
    assert_eq!(output.status.code(), Some(1), "{cmd:?}: {output:?}");
    assert!(output.stdout.is_empty(), "{cmd:?}: {output:?}");
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(
        stderr.contains("published growth has unconfirmed edges, check disposable-live-status"),
        "{cmd:?}: {stderr}"
    );
}

async fn exercise_adoption() {
    let root = TestRoot::new().unwrap();
    let map = root.path().join("layout");
    let state = root.path().join("live");
    let [old_dir, new_dir, ac_a_dir, ac_b_dir] =
        ["base", "candidate", "ac-a", "ac-b"].map(|name| root.store(name).unwrap());
    let [old_pin, new_pin, ac_a_pin, ac_b_pin] =
        [&old_dir, &new_dir, &ac_a_dir, &ac_b_dir].map(|dir| prepare(dir));

    let [old_socket, new_socket, ac_a_socket, ac_b_socket] = restart_ports::reserve().unwrap();
    let port = |socket: &TcpListener| socket.local_addr().unwrap().port();
    let action_ports = [&ac_a_socket, &ac_b_socket].map(port);
    let added = format!("{}={new_pin}", port(&new_socket));
    setup(
        command()
            .arg("disposable-layout")
            .arg(&map)
            .arg(format!("{}={old_pin}", port(&old_socket)))
            .arg(member_list(action_ports, &[ac_a_pin, ac_b_pin])),
    );
    for (port, dir) in action_ports.into_iter().zip([&ac_a_dir, &ac_b_dir]) {
        setup(
            command()
                .arg("disposable-bind")
                .arg(&map)
                .arg(port.to_string())
                .arg(dir),
        );
    }
    let old = owner(&root, &old_dir, restart_ports::release(old_socket));
    let candidate = owner(&root, &new_dir, restart_ports::release(new_socket));
    let ac_a = authority(&root, &map, restart_ports::release(ac_a_socket), &ac_a_dir);
    let ac_b = authority(&root, &map, restart_ports::release(ac_b_socket), &ac_b_dir);

    let map_bytes = fs::read(&map).unwrap();
    let base_sha = format!("{:x}", Sha256::digest(&map_bytes));
    setup(&mut live("init", &map, &state));
    let start_edge = || {
        let mut cmd = live("edge", &map, &state);
        cmd.arg("0");
        root.start(cmd, START)
            .expect("live edge must announce a listener")
    };
    let existing = start_edge();
    let a = Client::new(&existing);
    let origin = Client::new(&old);
    let target = Client::new(&candidate);
    // These independent digest witnesses move in the unit-weight 1-to-2 map.
    let before = Blob::new(b"growth old moved 0");
    let during = Blob::new(b"growth new only 0");
    let after = Blob::new(b"growth failed upload 0");
    a.put(&[&before]).await;

    let prepared = receipt(live("prepare", &map, &state).arg(&added));
    let stage_bytes = fs::read(state.join("stage")).unwrap();
    let stage_sha = format!("{:x}", Sha256::digest(&stage_bytes));
    let mut expected = json!({
        "phase": "prepared",
        "base_sha256": base_sha,
        "stage_sha256": stage_sha,
        "original_owners": 1,
        "target_owners": 2,
        "moved_buckets": 32768,
        "total_buckets": 65536,
    });
    assert_eq!(prepared, expected);
    assert!(!state.join("active").try_exists().unwrap());

    // Hold the same stage inode a prepared edge would hold. This guard
    // permits the durable activation write but prevents an adoption receipt.
    let stage_guard = File::open(state.join("stage")).unwrap();
    stage_guard.try_lock_shared().expect("shared stage guard");
    adoption_pending(live("activate", &map, &state).arg(&stage_sha));
    let body = format!("forge-disposable-live-active-v1\nbase {base_sha}\nstage {stage_sha}\n");
    let active_bytes = format!("{body}sha256 {:x}\n", Sha256::digest(body.as_bytes()));
    assert_eq!(
        fs::read(state.join("active")).unwrap(),
        active_bytes.as_bytes()
    );

    // Start a cold edge in the published but unconfirmed interval. Its
    // first write must use the target even while old adoption is fenced.
    let joining = start_edge();
    let b = Client::new(&joining);
    b.put(&[&during]).await;
    target.read(&[&during], &[Code::Ok]).await;
    origin.read(&[&during], &[Code::NotFound]).await;
    b.read(&[&before], &[Code::Ok]).await;
    a.read(&[&during], &[Code::Ok]).await;
    adoption_pending(&mut live("status", &map, &state));

    drop(stage_guard);
    expected["phase"] = json!("active");
    assert_eq!(receipt(&mut live("status", &map, &state)), expected);
    a.put(&[&after]).await;
    b.read(&[&after], &[Code::Ok]).await;
    origin
        .read(
            &[&before, &during, &after],
            &[Code::Ok, Code::NotFound, Code::NotFound],
        )
        .await;
    target
        .read(
            &[&before, &during, &after],
            &[Code::NotFound, Code::Ok, Code::Ok],
        )
        .await;
    assert_eq!(fs::read(&map).unwrap(), map_bytes);
    assert_eq!(fs::read(state.join("stage")).unwrap(), stage_bytes);
    assert_eq!(
        fs::read(state.join("active")).unwrap(),
        active_bytes.as_bytes()
    );

    drop((a, b, origin, target));
    for service in [joining, existing, ac_a, ac_b, candidate, old] {
        stop(service);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_growth_publishes_before_adoption_and_cold_join_uses_active_routes() {
    timeout(Duration::from_secs(90), exercise_adoption())
        .await
        .expect("live adoption fixture deadline");
}
