//! Fleet promotion requires one admissible receipt for every enrolled root.
use super::*;
use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};
use std::{collections::BTreeMap, fs};

fn hex_line(cmd: &mut Command) -> String {
    let output = setup(cmd);
    let hex = output.strip_suffix('\n').expect("one LF-terminated ID");
    assert_eq!(hex.len(), 64);
    assert!(hex.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')));
    assert!(hex.bytes().any(|b| b != b'0'));
    hex.to_owned()
}

fn different_id(hex: &str) -> String {
    let digit = if hex.starts_with('1') { '2' } else { '1' };
    format!("{digit}{}", &hex[1..])
}

fn refuses(cmd: &mut Command) {
    let output = process::output(cmd, START, 4096).expect("bounded refusal");
    assert!(
        output.status.code().is_some_and(|n| n != 0),
        "{cmd:?}: {output:?}"
    );
    assert!(output.stdout.is_empty(), "{cmd:?}: {output:?}");
    assert!(!output.stderr.is_empty(), "{cmd:?}: {output:?}");
}

fn snapshot(root: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    let mut files = BTreeMap::new();
    for entry in fs::read_dir(root).unwrap().take(17) {
        let entry = entry.unwrap();
        let meta = entry.metadata().unwrap();
        assert!(meta.is_file() && meta.len() <= 8192, "{entry:?}");
        assert!(
            files
                .insert(entry.file_name().into(), fs::read(entry.path()).unwrap())
                .is_none()
        );
    }
    assert!(files.len() <= 16, "unexpected fleet directory entries");
    files
}

fn capture(cmd: &mut Command, path: &Path) -> Value {
    let stdout = setup(cmd);
    let line = stdout.strip_suffix('\n').expect("LF-terminated receipt");
    assert!(!line.contains('\n'), "{stdout:?}");
    let receipt = serde_json::from_str(line).expect("one receipt object");
    fs::write(path, stdout).unwrap();
    receipt
}

async fn exercise() {
    let scratch = TestRoot::new().unwrap();
    let map = scratch.path().join("layout");
    let [a, b] = ["edge-a", "edge-b"].map(|name| scratch.path().join(name));
    let [base_dir, candidate_dir, ac_a, ac_b] =
        ["base", "candidate", "ac-a", "ac-b"].map(|name| scratch.store(name).unwrap());
    let [base_pin, candidate_pin, pin_a, pin_b] =
        [&base_dir, &candidate_dir, &ac_a, &ac_b].map(|dir| prepare(dir));
    let [base_socket, candidate_socket, ac_left, ac_right] = restart_ports::reserve().unwrap();
    let port = |socket: &TcpListener| socket.local_addr().unwrap().port();
    let action_ports = [&ac_left, &ac_right].map(port);
    let added = format!("{}={candidate_pin}", port(&candidate_socket));
    setup(
        command()
            .arg("disposable-layout")
            .arg(&map)
            .arg(format!("{}={base_pin}", port(&base_socket)))
            .arg(member_list(action_ports, &[pin_a, pin_b])),
    );
    let base = owner(&scratch, &base_dir, restart_ports::release(base_socket));
    let candidate = owner(
        &scratch,
        &candidate_dir,
        restart_ports::release(candidate_socket),
    );
    let map_bytes = fs::read(&map).unwrap();
    let map_sha = format!("{:x}", Sha256::digest(&map_bytes));

    for count in ["1", "9", "02", "+2"] {
        refuses(fleet_command("init", &map, &a).args(["--fleet", count]));
        assert!(!a.try_exists().unwrap());
    }
    let a_id = hex_line(fleet_command("init", &map, &a).args(["--fleet", "2"]));
    let b_id = hex_line(fleet_command("init", &map, &b).args(["--fleet", "2"]));
    assert_ne!(a_id, b_id);
    let unbound = snapshot(&a);
    let foreign = "00".repeat(31) + "ff";
    assert_ne!(foreign, a_id);
    assert_ne!(foreign, b_id);
    refuses(&mut fleet_command("status", &map, &a));
    refuses(fleet_command("prepare", &map, &a).arg(&added));
    refuses(fleet_command("edge", &map, &a).args(["0", "--fleet", &foreign]));
    refuses(fleet_command("bind", &map, &a).arg(&a_id));
    for list in [
        format!("{a_id},{a_id}"),
        format!("{a_id},{b_id},{foreign}"),
        format!("{b_id},{foreign}"),
        format!("{a_id},{}", "00".repeat(32)),
    ] {
        refuses(fleet_command("bind", &map, &a).arg(list));
    }
    assert_eq!(snapshot(&a), unbound);

    let ab = format!("{a_id},{b_id}");
    let ba = format!("{b_id},{a_id}");
    let fleet = hex_line(fleet_command("bind", &map, &a).arg(&ab));
    refuses(fleet_command("edge", &map, &b).args(["0", "--fleet", &fleet]));
    assert_eq!(hex_line(fleet_command("bind", &map, &b).arg(&ba)), fleet);
    let bound = snapshot(&a);
    assert_eq!(hex_line(fleet_command("bind", &map, &a).arg(&ba)), fleet);
    refuses(fleet_command("bind", &map, &a).arg(format!("{a_id},{foreign}")));
    refuses(fleet_command("edge", &map, &a).arg("0"));
    refuses(fleet_command("edge", &map, &a).args(["0", "--fleet", &different_id(&fleet)]));
    assert_eq!(snapshot(&a), bound);

    let proof = |name| scratch.path().join(name);
    let [a_prepared, b_prepared, b_base] = ["a-prepared", "b-prepared", "b-base"].map(proof);
    let [a_active, b_active] = ["a-active", "b-active"].map(proof);
    let [bad, alias, result] = ["bad", "alias", "result"].map(proof);
    let expected = |phase: &str, root_id: &str, stage: Option<&str>| {
        json!({
            "phase": phase, "root_id": root_id, "fleet_sha256": fleet, "base_sha256": map_sha,
            "stage_sha256": stage, "original_owners": 1, "target_owners": if stage.is_some() { 2 } else { 1 },
            "moved_buckets": if stage.is_some() { 32768 } else { 0 }, "total_buckets": 65536,
        })
    };
    assert_eq!(
        capture(&mut fleet_command("status", &map, &b), &b_base),
        expected("base", &b_id, None)
    );
    let prepared_a = capture(fleet_command("prepare", &map, &a).arg(&added), &a_prepared);
    let stage = prepared_a["stage_sha256"].as_str().unwrap();
    assert_eq!(stage.len(), 64);
    assert!(
        stage
            .bytes()
            .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
    );
    assert_eq!(prepared_a, expected("prepared", &a_id, Some(stage)));
    let promotion = |verb: &str, root: &Path, id: &str, files: &[&Path]| {
        let mut cmd = fleet_command(verb, &map, root);
        cmd.arg(id).args(files);
        cmd
    };
    let a_saved = snapshot(&a);
    let b_saved = snapshot(&b);
    refuses(&mut promotion(
        "activate",
        &a,
        stage,
        &[&a_prepared, &b_base],
    ));
    assert_eq!(snapshot(&a), a_saved);
    assert_eq!(snapshot(&b), b_saved);

    let prepared_b = capture(fleet_command("prepare", &map, &b).arg(&added), &b_prepared);
    assert_eq!(prepared_b, expected("prepared", &b_id, Some(stage)));
    let b_saved = snapshot(&b);
    fs::hard_link(&a_prepared, &alias).unwrap();
    for receipts in [
        vec![],
        vec![a_prepared.as_path()],
        vec![&a_prepared, &alias],
        vec![&a_prepared, &b_prepared, &alias],
        vec![&a_prepared, &bad],
    ] {
        refuses(&mut promotion("activate", &a, stage, &receipts));
    }
    for (field, wrong) in [
        ("root_id", json!(foreign)),
        ("fleet_sha256", json!(different_id(&fleet))),
        ("base_sha256", json!(different_id(&map_sha))),
        ("stage_sha256", json!(different_id(stage))),
        ("moved_buckets", json!(0)),
    ] {
        let mut malformed = prepared_b.clone();
        malformed[field] = wrong;
        fs::write(&bad, format!("{malformed}\n")).unwrap();
        refuses(&mut promotion("activate", &a, stage, &[&a_prepared, &bad]));
    }
    fs::write(&bad, b"{\"phase\":\"prepared\"\n").unwrap();
    refuses(&mut promotion("activate", &a, stage, &[&a_prepared, &bad]));
    refuses(&mut promotion(
        "activate",
        &a,
        &different_id(stage),
        &[&a_prepared, &b_prepared],
    ));
    assert_eq!(snapshot(&a), a_saved);
    assert_eq!(snapshot(&b), b_saved);
    assert_eq!(
        capture(&mut fleet_command("status", &map, &a), &result),
        prepared_a
    );

    // This digest moves from owner zero to owner one. A failed promotion
    // must leave a fresh write on the original owner.
    let mut start = fleet_command("edge", &map, &a);
    start.args(["0", "--fleet", &fleet]);
    let edge = scratch.start(start, START).expect("prepared fleet edge");
    let witness = Blob::new(b"growth old moved 0");
    Client::new(&edge).put(&[&witness]).await;
    Client::new(&base).read(&[&witness], &[Code::Ok]).await;
    Client::new(&candidate)
        .read(&[&witness], &[Code::NotFound])
        .await;

    assert_eq!(
        capture(
            &mut promotion("activate", &a, stage, &[&b_prepared, &a_prepared]),
            &a_active,
        ),
        expected("active", &a_id, Some(stage))
    );
    let active_a_saved = snapshot(&a);
    refuses(&mut promotion(
        "verify",
        &a,
        stage,
        &[&a_active, &b_prepared],
    ));
    assert_eq!(snapshot(&a), active_a_saved);
    assert_eq!(snapshot(&b), b_saved);
    assert_eq!(
        capture(
            &mut promotion("activate", &b, stage, &[&a_active, &b_prepared]),
            &b_active,
        ),
        expected("active", &b_id, Some(stage))
    );

    let active_b_saved = snapshot(&b);
    refuses(&mut promotion("verify", &a, stage, &[&a_active, &a_active]));
    let mut conflicting: Value = serde_json::from_slice(&fs::read(&b_active).unwrap()).unwrap();
    conflicting["stage_sha256"] = json!(different_id(stage));
    fs::write(&bad, format!("{conflicting}\n")).unwrap();
    refuses(&mut promotion("verify", &a, stage, &[&a_active, &bad]));
    assert_eq!(
        capture(
            &mut promotion("verify", &a, stage, &[&b_active, &a_active]),
            &result,
        ),
        expected("active", &a_id, Some(stage))
    );
    assert_eq!(snapshot(&a), active_a_saved);
    assert_eq!(snapshot(&b), active_b_saved);
    assert_eq!(fs::read(&map).unwrap(), map_bytes);
    for service in [edge, candidate, base] {
        stop(service);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fleet_refuses_incomplete_conflicting_or_aliased_enrollment_and_receipts() {
    timeout(Duration::from_secs(90), exercise())
        .await
        .expect("fleet refusal deadline");
}

#[test]
fn fleet_recovers_root_id_without_mutating_enrollment() {
    let scratch = TestRoot::new().unwrap();
    let [map, foreign, a, b, local, missing, alias] = [
        "layout",
        "foreign.layout",
        "a",
        "b",
        "local",
        "missing",
        "alias",
    ]
    .map(|name| scratch.path().join(name));
    let cas_pin = "11".repeat(32);
    let action_pins = ["22".repeat(32), "33".repeat(32)];
    for (file, port) in [(&map, 19101), (&foreign, 19102)] {
        setup(
            command()
                .arg("disposable-layout")
                .arg(file)
                .arg(format!("{port}={cas_pin}"))
                .arg(member_list([19201, 19202], &action_pins)),
        );
    }
    let map_bytes = fs::read(&map).unwrap();

    refuses(&mut fleet_command("id", &map, &missing));
    assert!(!missing.exists());
    setup(&mut fleet_command("init", &map, &local));
    let local_saved = snapshot(&local);
    refuses(&mut fleet_command("id", &map, &local));
    assert_eq!(snapshot(&local), local_saved);

    let id = hex_line(fleet_command("init", &map, &a).args(["--fleet", "2"]));
    let other = hex_line(fleet_command("init", &map, &b).args(["--fleet", "2"]));
    assert_ne!(id, other);
    let unbound = snapshot(&a);
    // The initializer reply could have been lost. A new process can
    // recover the ID without publishing a roster or a replacement root.
    assert_eq!(hex_line(&mut fleet_command("id", &map, &a)), id);
    refuses(&mut fleet_command("id", &foreign, &a));
    refuses(command().arg("disposable-live-id").arg(&map));
    refuses(fleet_command("id", &map, &a).arg("extra"));
    std::os::unix::fs::symlink(&a, &alias).unwrap();
    refuses(&mut fleet_command("id", &map, &alias));
    assert_eq!(snapshot(&a), unbound);

    let identity = a.join("identity");
    let original = fs::read(&identity).unwrap();
    let mut damaged = original.clone();
    damaged[0] ^= 1;
    for bytes in [&original[..original.len() - 1], &damaged[..]] {
        fs::write(&identity, bytes).unwrap();
        let saved = snapshot(&a);
        refuses(&mut fleet_command("id", &map, &a));
        assert_eq!(snapshot(&a), saved);
    }
    fs::remove_file(&identity).unwrap();
    refuses(&mut fleet_command("id", &map, &a));
    assert!(snapshot(&a).is_empty());
    fs::write(&identity, original).unwrap();

    let roots = format!("{id},{other}");
    for root in [&a, &b] {
        hex_line(fleet_command("bind", &map, root).arg(&roots));
    }
    let bound = snapshot(&a);
    assert_eq!(hex_line(&mut fleet_command("id", &map, &a)), id);
    assert_eq!(snapshot(&a), bound);
    fs::write(a.join("members"), b"damaged roster\n").unwrap();
    let damaged = snapshot(&a);
    refuses(&mut fleet_command("id", &map, &a));
    assert_eq!(snapshot(&a), damaged);
    assert_eq!(fs::read(map).unwrap(), map_bytes);
}

#[test]
fn rolling_forecast_cli_checks_routes_without_touching_bound_roots() {
    use super::rolling_support::{Fleet, report};

    let scratch = TestRoot::new().unwrap();
    let map = scratch.path().join("layout");
    // Standard layouts bind the supplied roster offline. No owner or edge
    // process is required for a width-only diagnostic.
    let cas = (1..=8)
        .map(|i| format!("{}={i:064x}", 19100 + i))
        .collect::<Vec<_>>()
        .join(",");
    let actions = [9, 10].map(|i| format!("{i:064x}"));
    setup(
        command()
            .arg("disposable-layout")
            .arg(&map)
            .arg(cas)
            .arg(member_list([19201, 19202], &actions)),
    );
    let fleet = Fleet::enroll(&map, ["a", "b"].map(|name| scratch.path().join(name)));
    let initial = report(&setup(&mut fleet.command(0, "status")));
    let head = fleet.check(0, &initial, "active", 0);
    let before = fleet.roots.each_ref().map(|root| snapshot(root));
    let layout = fs::read(&map).unwrap();
    let forecast = |expected: &str, widths: &str| {
        let mut cmd = command();
        cmd.arg("disposable-live-forecast")
            .arg(&map)
            .args([expected, widths])
            .arg(&fleet.roots[1])
            .arg(&fleet.roots[0]);
        process::output(&mut cmd, START, 4096).expect("bounded forecast")
    };

    for (widths, first, writers, lost) in [
        ("16,19", 16, [32768, 10347], 5176),
        ("11,19", 11, [17872, 27592], 7525),
    ] {
        let result = forecast(head, widths);
        assert!(result.status.success(), "{result:?}");
        assert!(result.stderr.is_empty(), "{result:?}");
        let row = report(std::str::from_utf8(&result.stdout).unwrap());
        assert_eq!(row["schema"], "forge-disposable-route-forecast-v1");
        assert_eq!(row["head_sha256"], head);
        assert_eq!(row["generation"], 0);
        assert_eq!(row["current_width"], 8);
        assert_eq!(row["buckets"], 65536);
        assert_eq!(row["current_initial_home_unreachable_buckets"], 0);
        let [early, final_step] = row["steps"].as_array().unwrap().as_slice() else {
            panic!("expected two forecast steps: {row}");
        };
        for ((step, width), changed) in [early, final_step]
            .into_iter()
            .zip([first, 19])
            .zip(writers)
        {
            assert_eq!(step["width"], width);
            assert_eq!(step["prepared"]["writer_changed_buckets"], 0);
            assert_eq!(step["active"]["writer_changed_buckets"], changed);
        }
        for phase in ["prepared", "active"] {
            assert_eq!(early[phase]["initial_home_unreachable_buckets"], 0);
            assert_eq!(final_step[phase]["initial_home_unreachable_buckets"], lost);
        }
        assert_eq!(fleet.roots.each_ref().map(|root| snapshot(root)), before);
        assert_eq!(fs::read(&map).unwrap(), layout);
    }

    let result = forecast(&different_id(head), "16,19");
    assert!(
        result.status.code().is_some_and(|code| code != 0),
        "{result:?}"
    );
    assert!(result.stdout.is_empty(), "{result:?}");
    assert!(
        String::from_utf8(result.stderr)
            .unwrap()
            .contains("forecast requires the exact active head on every enrolled root")
    );
    assert_eq!(fleet.roots.each_ref().map(|root| snapshot(root)), before);
    assert_eq!(fs::read(map).unwrap(), layout);
}
