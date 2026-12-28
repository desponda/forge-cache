//! Interrupt the companion after an authoritative mutation but before it
//! has saved the reply. The next invocation must use real durable status.
use super::{
    large_fixture,
    rolling_support::{Fleet, report},
    rolling_turnover::{direct_presence, prepare_cas, reject, turnover_owner},
    *,
};
use placement_oracle::Placement;
use std::fs;

#[path = "../../examples/rolling-expand.rs"]
pub(super) mod expand;

#[path = "expandcli/enrollment.rs"]
mod enrollment;

#[path = "expandcli/cycle_witness.rs"]
mod cycle_witness;

fn path(path: &Path) -> String {
    path.to_str().unwrap().into()
}

fn invoke(args: &[String]) -> Result<serde_json::Value, String> {
    expand::run(args, |_, _| Ok(()))
        .map(|text| serde_json::from_str(&text).unwrap())
        .map_err(|error| error.to_string())
}

fn rows(fleet: &Fleet<'_>) -> [serde_json::Value; 2] {
    [0, 1].map(|i| report(&setup(&mut fleet.command(i, "status"))))
}

// Observe only the service's durable rolling metadata. Locks and edge-local
// observations do not establish durable progress.
fn root_records(fleet: &Fleet<'_>) -> [[Option<Vec<u8>>; 3]; 2] {
    [0, 1].map(|i| {
        ["head", "identity", "members"].map(|name| match fs::read(fleet.roots[i].join(name)) {
            Ok(bytes) => Some(bytes),
            Err(error) if name == "head" && error.kind() == std::io::ErrorKind::NotFound => None,
            Err(error) => panic!("cannot read root {i} {name}: {error}"),
        })
    })
}

fn witness(label: &str, belongs: impl Fn(&[u8; 32]) -> bool) -> Blob {
    use sha2::{Digest as _, Sha256};
    for i in 0..128 {
        let bytes = format!("{label}-{i}");
        if belongs(&Sha256::digest(bytes.as_bytes()).into()) {
            return Blob::new(bytes.as_bytes());
        }
    }
    panic!("missing fixture witness");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rolling_expand_cli_resumes_two_live_appends() {
    timeout(Duration::from_secs(100), exercise(Profile::Standard))
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rolling_expand_cli_large_layout() {
    timeout(Duration::from_secs(100), exercise(Profile::Large))
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rolling_expand_cli_turnover_layout() {
    timeout(Duration::from_secs(100), exercise(Profile::Turnover))
        .await
        .unwrap();
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Profile {
    Standard,
    Large,
    Turnover,
}

async fn exercise(profile: Profile) {
    let root = TestRoot::new().unwrap();
    let map = root.path().join("layout");
    let cas = ["cas0", "cas1", "cas2"].map(|name| root.store(name).unwrap());
    let ac = ["ac0", "ac1"].map(|name| root.store(name).unwrap());
    let pins = cas.each_ref().map(|dir| match profile {
        Profile::Standard => prepare(dir),
        Profile::Large => large_fixture::prepare_large(dir),
        Profile::Turnover => prepare_cas(dir),
    });
    let ac_pins = ac.each_ref().map(|dir| prepare(dir));
    let [a, b, c, left, right] = restart_ports::reserve().unwrap();
    let ports = [&left, &right].map(|s| s.local_addr().unwrap().port());
    let start_owner = |i: usize, socket| {
        let port = restart_ports::release(socket);
        let service = match profile {
            Profile::Standard => owner(&root, &cas[i], port),
            Profile::Large => large_fixture::inventory_owner(&root, &cas[i], port),
            Profile::Turnover => turnover_owner(&root, &cas[i], port, 4),
        };
        (service, format!("{port}={}", pins[i]))
    };
    let (initial, first) = start_owner(0, a);
    setup(
        command()
            .arg(match profile {
                Profile::Standard => "disposable-layout",
                Profile::Large => "disposable-large-layout",
                Profile::Turnover => "disposable-turnover-layout",
            })
            .arg(&map)
            .arg(&first)
            .arg(member_list(ports, &ac_pins)),
    );
    let actions = [left, right]
        .into_iter()
        .enumerate()
        .map(|(i, socket)| {
            let port = restart_ports::release(socket);
            setup(
                command()
                    .arg("disposable-bind")
                    .arg(&map)
                    .arg(port.to_string())
                    .arg(&ac[i]),
            );
            authority(&root, &map, port, &ac[i])
        })
        .collect::<Vec<_>>();
    let fleet = Fleet::enroll(&map, ["root-a", "root-b"].map(|n| root.path().join(n)));
    let spools = ["spool-a", "spool-b"].map(|n| root.store(n).unwrap().canonicalize().unwrap());
    let edges = [0, 1].map(|i| {
        let mut start = fleet.edge_command(i, 0);
        if profile == Profile::Large {
            start.arg("--spool").arg(&spools[i]);
        }
        root.start(start, START).unwrap()
    });
    let endpoints = edges.each_ref().map(|edge| edge.ready.address);
    let clients = edges.each_ref().map(Client::new);
    let mut owners = vec![initial];
    let mut placement = Placement::initial(1).unwrap();
    let first_map = placement.append(1).unwrap();
    let second_map = first_map.append(1).unwrap();
    let initial_blob = witness("old", |key| {
        first_map.route(key) == 1 && second_map.route(key) == 2
    });
    clients[0].put(&[&initial_blob]).await;
    let action_key = digest(b"keep this pre-append action");
    let action = action_result(&[&initial_blob], None);
    assert_eq!(
        clients[0].update(&action_key, &action).await.unwrap(),
        action
    );
    let mut corpus = vec![initial_blob];
    let mut prior = rows(&fleet);
    let first_op = root.path().join("op-1");

    for (i, socket) in [b, c].into_iter().enumerate() {
        if profile != Profile::Standard && i == 1 {
            break;
        }
        let (candidate, addition) = start_owner(i + 1, socket);
        let op = root.path().join(format!("op-{}", i + 1));
        let args = |mode: &str, head: &str, add: &str, path_arg: &Path| {
            [
                mode.into(),
                env!("CARGO_BIN_EXE_forge-service").into(),
                path(&map),
                head.into(),
                add.into(),
                path(path_arg),
                path(&fleet.roots[1]),
                path(&fleet.roots[0]),
            ]
        };
        placement = placement.append(1).unwrap();
        let new = witness(&format!("new-{i}"), |key| placement.route(key) == i + 1);
        let head = prior[0]["head_sha256"].as_str().unwrap();
        let resume = ["resume".into(), path(&op)];
        let before = root_records(&fleet);
        let preview = invoke(&args("preview", head, &addition, &op)).unwrap();
        assert_eq!(preview["phase"], "preview");
        assert_eq!(preview["generation"], (i + 1) as u64);
        assert!(!op.exists());
        assert_eq!(rows(&fleet), prior);
        assert_eq!(root_records(&fleet), before);
        let apply = args("apply", head, &addition, &op);

        if profile == Profile::Standard && i == 0 {
            let entry = format!("{}={}", ports[0], ac_pins[0]);
            let enrolled = root.path().join("already-enrolled");
            for mode in ["preview", "apply"] {
                let refused = invoke(&args(mode, head, &entry, &enrolled)).unwrap_err();
                assert!(
                    refused.contains("distinct from original CAS and action owners"),
                    "{refused}"
                );
                assert!(!enrolled.exists());
            }
            let prior_receipts = [0, 1].map(|r| {
                let file = root.path().join(format!("enrolled-before-{r}.json"));
                fs::write(&file, setup(&mut fleet.command(r, "status"))).unwrap();
                file
            });
            reject(
                fleet
                    .command(0, "prepare")
                    .args([head, &entry])
                    .args(prior_receipts),
                "CAS ports and pins must be distinct from current and original members",
            );
            assert_eq!(root_records(&fleet), before);
            assert_eq!(rows(&fleet), prior);
        }

        if i == 0 {
            let stale = "aa".repeat(32);
            assert!(invoke(&args("apply", &stale, &addition, &op)).is_err());
            assert!(invoke(&apply[..7]).is_err());
            assert!(!op.exists());

            let failed = root.path().join("failed");
            let port = addition.split_once('=').unwrap().0;
            let wrong_pin = format!("{port}={}", "ab".repeat(32));
            let refused = invoke(&args("apply", head, &wrong_pin, &failed)).unwrap_err();
            assert!(refused.contains("prepare"), "{refused}");
            assert_eq!(rows(&fleet), prior);
            assert!(failed.join("intent").exists());
            assert!(invoke(&args("apply", head, &addition, &failed)).is_err());
            assert!(invoke(&["resume".into(), path(&failed)]).is_err());
            assert_eq!(rows(&fleet), prior);
            assert_eq!(root_records(&fleet), before);

            if profile == Profile::Turnover {
                // This is a responsive owner with its genuine pin, but it
                // does not have the turnover storage profile.
                let dir = root.store("wrong-profile").unwrap();
                let wrong_pin = large_fixture::prepare_large(&dir);
                let [socket] = restart_ports::reserve().unwrap();
                let port = restart_ports::release(socket);
                let wrong_owner = large_fixture::inventory_owner(&root, &dir, port);
                let entry = format!("{port}={wrong_pin}");
                let failed = root.path().join("wrong-profile-op");
                let preview = invoke(&args("preview", head, &entry, &failed)).unwrap();
                assert_eq!(preview["phase"], "preview");
                assert!(!failed.exists());
                let refused = invoke(&args("apply", head, &entry, &failed)).unwrap_err();
                assert!(refused.contains("wrong storage member"), "{refused}");
                assert!(!failed.join("prepared-0.json").exists());
                let retry = invoke(&["resume".into(), path(&failed)]).unwrap_err();
                assert!(retry.contains("wrong storage member"), "{retry}");
                assert_eq!(root_records(&fleet), before);
                assert_eq!(rows(&fleet), prior);
                stop(wrong_owner);
            }

            let mut interrupted = false;
            let error = expand::run(&apply, |verb, index| {
                assert_eq!((verb, index), ("prepare", 0));
                assert!(
                    invoke(&resume)
                        .unwrap_err()
                        .contains("operation directory unavailable")
                );
                interrupted = true;
                Err("dropped prepare response".into())
            })
            .unwrap_err();
            assert!(interrupted && error.to_string().contains("dropped prepare response"));
            assert!(!op.join("prepared-0.json").exists());
            let cut = rows(&fleet);
            assert_eq!(cut[0]["phase"], "prepared");
            assert_eq!(cut[1], prior[1]);
            let prepared = root_records(&fleet);
            assert_ne!(prepared[0][0], before[0][0]);
            assert_eq!(prepared[0][1..], before[0][1..]);
            assert_eq!(prepared[1], before[1]);
            let skew = root.path().join("skew");
            for mode in ["preview", "apply"] {
                let refused = invoke(&args(mode, head, &addition, &skew)).unwrap_err();
                assert!(
                    refused.contains("expected the exact active predecessor"),
                    "{refused}"
                );
                assert!(!skew.exists());
                assert_eq!(root_records(&fleet), prepared);
                assert_eq!(rows(&fleet), cut);
            }
            clients[1].read(&[&corpus[0]], &[Code::Ok]).await;

            let mut interrupted = false;
            let error = expand::run(&resume, |verb, index| {
                if (verb, index) == ("activate", 0) {
                    interrupted = true;
                    return Err("dropped activation response".into());
                }
                Ok(())
            })
            .unwrap_err();
            assert!(interrupted && error.to_string().contains("dropped activation response"));
            assert!(!op.join("active-0.json").exists());
            let cut = rows(&fleet);
            assert_eq!(cut[0]["phase"], "active");
            assert_eq!(cut[1]["phase"], "prepared");
            assert_eq!(cut[0]["head_sha256"], cut[1]["head_sha256"]);
            let mixed = root_records(&fleet);
            assert_ne!(mixed[0][0], prepared[0][0]);
            assert_ne!(mixed[1][0], before[1][0]);
            for r in 0..2 {
                assert_eq!(mixed[r][1..], before[r][1..]);
            }
            clients[0].put(&[&new]).await;
            clients[1].read(&[&corpus[0], &new], &[Code::Ok; 2]).await;
        } else {
            assert_eq!(invoke(&apply).unwrap()["phase"], "verified");
            clients[1].put(&[&new]).await;
        }

        let summary = invoke(&resume).unwrap();
        assert_eq!(summary["phase"], "verified");
        prior = rows(&fleet);
        let after = root_records(&fleet);
        for r in 0..2 {
            assert_ne!(after[r][0], before[r][0]);
            assert_eq!(after[r][1..], before[r][1..]);
        }
        assert_eq!(invoke(&resume).unwrap(), summary);
        assert_eq!(root_records(&fleet), after);
        assert_eq!(summary["head_sha256"], prior[0]["head_sha256"]);
        assert_eq!(prior[0]["head_sha256"], prior[1]["head_sha256"]);
        for r in 0..2 {
            for phase in ["before", "prepared", "active", "verified"] {
                assert!(
                    op.join(format!("{phase}-{r}.json")).is_file(),
                    "{phase} {r}"
                );
            }
            assert_eq!(read_json(&op.join(format!("verified-{r}.json"))), prior[r]);
        }

        if profile == Profile::Turnover {
            direct_presence(&candidate, &pins[i + 1], &new, Some(true)).await;
            direct_presence(&candidate, &pins[i + 1], &corpus[0], Some(false)).await;
        } else {
            Client::new(&candidate).read(&[&new], &[Code::Ok]).await;
        }
        owners.push(candidate);
        corpus.push(new);
        let blobs = corpus.iter().collect::<Vec<_>>();
        for client in &clients {
            client.read(&blobs, &vec![Code::Ok; blobs.len()]).await;
            assert_eq!(client.action(&action_key).await.unwrap(), action);
        }
    }
    if profile == Profile::Standard {
        let stale = invoke(&["resume".into(), path(&first_op)]).unwrap_err();
        assert!(stale.contains("different head"), "{stale}");
        assert_eq!(rows(&fleet), prior);
    }
    assert_eq!(edges.each_ref().map(|edge| edge.ready.address), endpoints);
    for node in edges.into_iter().chain(actions).chain(owners) {
        stop(node);
    }
}

fn read_json(path: &Path) -> serde_json::Value {
    serde_json::from_slice(&fs::read(path).unwrap()).unwrap()
}

#[path = "rolling_scale/model.rs"]
mod wide_oracle;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rolling_expand_cli_crosses_eight_and_resumes_from_compact_predecessor() {
    timeout(Duration::from_secs(100), exercise_wide())
        .await
        .unwrap();
}

fn capacity_page(
    fleet: &Fleet<'_>,
    head: &str,
    start: &str,
    extra: &[&str],
) -> std::process::Output {
    process::output(
        fleet
            .command(0, "capacity")
            .args(["--page", head, start])
            .args(extra),
        START,
        16 * 1024,
    )
    .expect("bounded capacity page response")
}

fn page_refused(fleet: &Fleet<'_>, head: &str, start: &str, extra: &[&str], want: &str) {
    let output = capacity_page(fleet, head, start, extra);
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    assert!(output.stdout.is_empty(), "{output:?}");
    assert!(
        String::from_utf8_lossy(&output.stderr).contains(want),
        "{output:?}"
    );
}

fn page(
    fleet: &Fleet<'_>,
    receipt: &serde_json::Value,
    start: usize,
    end: usize,
    members: &[String],
) -> serde_json::Value {
    let output = capacity_page(
        fleet,
        receipt["head_sha256"].as_str().unwrap(),
        &start.to_string(),
        &[],
    );
    assert!(output.status.success(), "{output:?}");
    let view = report(std::str::from_utf8(&output.stdout).unwrap());
    for key in [
        "base_sha256",
        "fleet_sha256",
        "root_id",
        "generation",
        "head_sha256",
        "phase",
    ] {
        assert_eq!(view[key], receipt[key], "{key}");
    }
    assert_eq!(view["schema"], "forge-disposable-capacity-page-v1");
    assert_eq!(view["edge_adoption"], "unobserved");
    assert_eq!(view["owner_count"], receipt["cas_count"]);
    assert_eq!(view["start_slot"], start);
    assert_eq!(view["end_slot"], end);
    assert!(view.get("totals").is_none() && view.get("complete").is_none());
    let rows = view["owners"].as_array().unwrap();
    assert_eq!(rows.len(), end - start);
    for (slot, row) in (start..end).zip(rows) {
        let (port, pin) = members[slot].split_once('=').unwrap();
        assert_eq!(row["slot"], slot);
        assert_eq!(row["port"], port.parse::<u16>().unwrap());
        assert!(!std::str::from_utf8(&output.stdout).unwrap().contains(pin));
    }
    view
}

async fn exercise_wide() {
    let root = TestRoot::new().unwrap();
    let map = root.path().join("layout");
    let [cas @ .., left, right] = restart_ports::reserve::<12>().unwrap();
    let ac_ports = [&left, &right].map(|slot| slot.local_addr().unwrap().port());
    let mut members = Vec::new();
    let mut owners = Vec::new();
    for (i, socket) in cas.into_iter().enumerate() {
        let store = root.store(&format!("cas-{i}")).unwrap();
        let pin = prepare(&store);
        let port = restart_ports::release(socket);
        members.push(format!("{port}={pin}"));
        owners.push(owner(&root, &store, port));
    }
    let ac = [root.store("ac-0").unwrap(), root.store("ac-1").unwrap()];
    let pins = ac.each_ref().map(|dir| prepare(dir));
    setup(
        command()
            .arg("disposable-layout")
            .arg(&map)
            .arg(members[..8].join(","))
            .arg(member_list(ac_ports, &pins)),
    );
    let actions = [left, right]
        .into_iter()
        .zip(&ac)
        .map(|(socket, store)| {
            let port = restart_ports::release(socket);
            setup(
                command()
                    .arg("disposable-bind")
                    .arg(&map)
                    .arg(port.to_string())
                    .arg(store),
            );
            authority(&root, &map, port, store)
        })
        .collect::<Vec<_>>();
    let fleet = Fleet::enroll(&map, ["root-a", "root-b"].map(|n| root.path().join(n)));
    let edges = [0, 1].map(|i| root.start(fleet.edge_command(i, 0), START).unwrap());
    let endpoints = edges.each_ref().map(|edge| edge.ready.address);
    let clients = edges.each_ref().map(Client::new);
    let initial = Blob::new(b"wide original bytes");
    clients[1].put(&[&initial]).await;
    let mut prior = rows(&fleet);
    let genesis_head = prior[0]["head_sha256"].as_str().unwrap().to_owned();
    for width in [9, 10] {
        let history = if width == 9 {
            &[8, 9][..]
        } else {
            &[8, 9, 10][..]
        };
        let expected = wide_oracle::cut(history);
        let new = witness(&format!("append-{width}"), |key| {
            let bucket = u16::from_le_bytes([key[0], key[1]]) as usize;
            usize::from(expected.active[bucket].0) == width - 1
        });
        let op = root.path().join(format!("op-{width}"));
        let resume = ["resume".into(), path(&op)];
        let mut args = [
            "preview".into(),
            env!("CARGO_BIN_EXE_forge-service").into(),
            path(&map),
            prior[0]["head_sha256"].as_str().unwrap().into(),
            members[width - 1].clone(),
            path(&op),
            path(&fleet.roots[1]),
            path(&fleet.roots[0]),
        ];
        assert_eq!(
            invoke(&args).unwrap()["cas"],
            serde_json::json!(members[..width])
        );
        assert!(!op.exists());
        assert_eq!(rows(&fleet), prior);
        if width == 10 {
            args[0] = "reconcile".into();
            args[4] = members[..width].join(",");
        } else {
            args[0] = "apply".into();
        }
        let retry = if width == 10 { &args[..] } else { &resume[..] };
        let first_cut = expand::run(&args, |verb, i| {
            assert_eq!((verb, i), ("prepare", 0));
            Err("lost compact prepare reply".into())
        })
        .unwrap_err();
        assert_eq!(
            first_cut.to_string(),
            format!(
                "lost compact prepare reply; preserve evidence, correct the reported issue and run rolling-expand resume {}",
                op.display()
            ),
        );
        assert!(!op.join("prepared-0.json").exists());
        let cut = rows(&fleet);
        assert_eq!(cut[0]["phase"], "prepared");
        assert_eq!(cut[0]["cas_count"], width);
        assert_eq!(cut[1], prior[1]);
        page_refused(
            &fleet,
            cut[0]["head_sha256"].as_str().unwrap(),
            "0",
            &[],
            "requires an active",
        );
        if width == 10 {
            assert_eq!(read_json(&op.join("before-0.json")), prior[0]);
        }
        if width == 10 {
            let mut changed = args.clone();
            changed[4].push_str(&format!(",1={}", "a5".repeat(32)));
            let error = invoke(&changed).unwrap_err();
            assert!(
                error.contains("saved reconciliation intent differs"),
                "{error}"
            );
            assert_eq!(rows(&fleet), cut);
        }
        let second_cut = expand::run(retry, |verb, i| {
            if (verb, i) == ("activate", 0) {
                return Err("lost compact active reply".into());
            }
            Ok(())
        })
        .unwrap_err();
        assert_eq!(
            second_cut.to_string(),
            format!(
                "lost compact active reply; preserve evidence, correct the reported issue and run rolling-expand resume {}",
                op.display()
            ),
        );
        assert!(!op.join("active-0.json").exists());
        let cut = rows(&fleet);
        assert_eq!(cut[0]["phase"], "active");
        assert_eq!(cut[1]["phase"], "prepared");
        assert_eq!(cut[0]["head_sha256"], cut[1]["head_sha256"]);
        clients[0].put(&[&new]).await;
        clients[1].read(&[&initial, &new], &[Code::Ok; 2]).await;
        Client::new(&owners[width - 1])
            .read(&[&new], &[Code::Ok])
            .await;
        let verified = invoke(retry).unwrap();
        assert_eq!(verified["phase"], "verified");
        assert_eq!(verified["cas"], serde_json::json!(members[..width]));
        assert_eq!(invoke(retry).unwrap(), verified);
        if width == 10 {
            assert_eq!(verified["desired_count"], 10);
            assert_eq!(verified["remaining"], 0);
            let absent = root.path().join("op-unchanged");
            let mut unchanged = args.clone();
            unchanged[3] = verified["head_sha256"].as_str().unwrap().into();
            unchanged[5] = path(&absent);
            let before = rows(&fleet);
            let same = invoke(&unchanged).unwrap();
            assert_eq!(same["phase"], "unchanged");
            assert_eq!(same["head_sha256"], verified["head_sha256"]);
            assert_eq!(same["cas"], verified["cas"]);
            assert_eq!(same["remaining"], 0);
            assert!(!absent.exists());
            unchanged[3] = genesis_head.clone();
            let error = invoke(&unchanged).unwrap_err();
            assert!(error.contains("exact active predecessor"), "{error}");
            assert!(!absent.exists());
            unchanged[3] = verified["head_sha256"].as_str().unwrap().into();
            unchanged[4] = members[..9].join(",");
            let error = invoke(&unchanged).unwrap_err();
            assert!(error.contains("exact active CAS roster"), "{error}");
            assert!(!absent.exists());
            assert_eq!(rows(&fleet), before);
        }
        prior = rows(&fleet);
        for (i, row) in prior.iter().enumerate() {
            assert_eq!(row["cas_count"], width);
            assert_eq!(row["phase"], "active");
            assert!(row.get("cas").is_none());
            assert_eq!(row["head_sha256"], verified["head_sha256"]);
            assert_eq!(
                fs::read(op.join(format!("verified-{i}.json"))).unwrap(),
                format!("{row}\n").as_bytes(),
            );
        }
        if width == 9 {
            let head = prior[0]["head_sha256"].as_str().unwrap();
            for (expected, start, extra, message) in [
                (
                    genesis_head.clone(),
                    "0",
                    &[][..],
                    "expected the current rolling CAS head",
                ),
                (head.into(), "01", &[][..], "invalid capacity page start"),
                (head.into(), "1", &[][..], "invalid capacity page start"),
                (head.into(), "16", &[][..], "invalid capacity page start"),
                (
                    head.into(),
                    "0",
                    &["--require-writable"][..],
                    "invalid rolling CAS command",
                ),
            ] {
                page_refused(&fleet, &expected, start, extra, message);
            }
            for (start, end) in [(0, 8), (8, 9)] {
                let view = page(&fleet, &prior[0], start, end, &members);
                for row in view["owners"].as_array().unwrap() {
                    assert_eq!(row["status"], "ok", "{row}");
                    assert_eq!(row["capacity"]["segment_writable"], true);
                }
            }
            assert_eq!(rows(&fleet), prior);
        }
        clients[0].read(&[&initial, &new], &[Code::Ok; 2]).await;
    }
    let stale = invoke(&["resume".into(), path(&root.path().join("op-9"))]).unwrap_err();
    assert!(stale.contains("different head"), "{stale}");
    assert_eq!(rows(&fleet), prior);
    assert_eq!(edges.each_ref().map(|edge| edge.ready.address), endpoints);
    let last = owners.pop().unwrap();
    let port = last.ready.address.port();
    stop(last);
    let impostor = root.store("wrong-capacity-member").unwrap();
    assert_ne!(prepare(&impostor), members[9].split_once('=').unwrap().1);
    let wrong = owner(&root, &impostor, port);
    let view = page(&fleet, &prior[0], 8, 10, &members);
    assert_eq!(view["owners"][0]["status"], "ok");
    assert_eq!(view["owners"][1]["status"], "identity_mismatch");
    assert!(view["owners"][1]["capacity"].is_null());
    assert_eq!(rows(&fleet), prior);
    stop(wrong);
    for node in edges.into_iter().chain(actions).chain(owners) {
        stop(node);
    }
}

fn step_evidence(path: &Path) -> std::collections::BTreeMap<std::ffi::OsString, Vec<u8>> {
    fs::read_dir(path)
        .unwrap()
        .map(|entry| {
            let entry = entry.unwrap();
            (entry.file_name(), fs::read(entry.path()).unwrap())
        })
        .collect()
}

#[path = "expandcli/foreground.rs"]
mod foreground;

async fn acknowledge_tranche(
    client: &Client,
    history: &[usize],
    owner: &Service,
    member: &str,
) -> foreground::Acknowledged {
    let slot = history.last().unwrap() - 1;
    let cut = wide_oracle::cut(history);
    let item = witness(&format!("convergence tranche {slot}"), |key| {
        let bucket = u16::from_le_bytes([key[0], key[1]]) as usize;
        usize::from(cut.active[bucket].0) == slot
    });
    let pin = member.split_once('=').unwrap().1;
    pinned_presence(owner, PresencePin::Turnover(pin), &item, None).await;
    pinned_presence(owner, PresencePin::Standard(pin), &item, Some(false)).await;
    client.put(&[&item]).await;
    pinned_presence(owner, PresencePin::Standard(pin), &item, Some(true)).await;
    Client::new(owner).read(&[&item], &[Code::Ok]).await;
    foreground::Acknowledged {
        blob: item,
        home: slot,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "wide process fixture, run in isolation"]
async fn rolling_expand_cli_converges_eight_to_nineteen_with_retry() {
    // Keep only one fleet live at a time.
    for interrupt in [false, true] {
        converge_wide(interrupt).await;
    }
}

fn progress(
    args: &[String],
    fleet: &Fleet<'_>,
    (phase, reason): (&str, &str),
    (desired, enrolled): (u64, u64),
    receipt: &serde_json::Value,
) {
    fn records(dir: &Path) -> std::collections::BTreeMap<std::path::PathBuf, Option<Vec<u8>>> {
        if !dir.exists() {
            return Default::default();
        }
        let mut result = std::collections::BTreeMap::new();
        let mut dirs = vec![dir.to_path_buf()];
        while let Some(path) = dirs.pop() {
            result.insert(path.clone(), None);
            for entry in fs::read_dir(path).unwrap() {
                let entry = entry.unwrap();
                let ty = entry.file_type().unwrap();
                if ty.is_dir() {
                    dirs.push(entry.path());
                } else {
                    assert!(ty.is_file());
                    result.insert(entry.path(), Some(fs::read(entry.path()).unwrap()));
                }
            }
        }
        result
    }
    let mut request = args.to_vec();
    request[0] = "converge-status".into();
    let op = Path::new(&args[5]);
    let before = [
        records(op),
        records(&fleet.roots[0]),
        records(&fleet.roots[1]),
    ];
    let text = expand::run(&request, |verb, index| {
        panic!("status attempted {verb} {index}")
    })
    .unwrap();
    let report: serde_json::Value = serde_json::from_str(&text).unwrap();
    assert_eq!(report["schema"], "forge-rolling-converge-status-v1");
    assert_eq!(report["phase"], phase);
    assert_eq!(report["reason"], reason);
    assert_eq!(report["desired_count"], desired);
    assert_eq!(report["enrolled_count"], enrolled);
    assert_eq!(report["remaining"], desired - enrolled);
    assert_eq!(report["head_sha256"], receipt["head_sha256"]);
    assert_eq!(report["generation"], receipt["generation"]);
    assert!(report.get("cas").is_none());
    assert_eq!(
        before,
        [
            records(op),
            records(&fleet.roots[0]),
            records(&fleet.roots[1])
        ]
    );
}

async fn converge_wide(interrupt: bool) {
    let root = TestRoot::new().unwrap();
    let map = root.path().join("layout");
    let [cas @ .., left, right] = restart_ports::reserve::<21>().unwrap();
    let mut members = Vec::new();
    let mut owners = Vec::new();
    for (index, socket) in cas.into_iter().enumerate() {
        let store = root.store(&format!("cas-{index}")).unwrap();
        let pin = prepare(&store);
        let port = restart_ports::release(socket);
        members.push(format!("{port}={pin}"));
        owners.push(owner(&root, &store, port));
    }
    let action_ports = [&left, &right].map(|socket| socket.local_addr().unwrap().port());
    let action_dirs = ["ac-a", "ac-b"].map(|name| root.store(name).unwrap());
    let pins = action_dirs.each_ref().map(|dir| prepare(dir));
    let action_members = member_list(action_ports, &pins);
    setup(
        command()
            .arg("disposable-layout")
            .arg(&map)
            .arg(members[..8].join(","))
            .arg(&action_members),
    );
    let actions = [left, right]
        .into_iter()
        .zip(&action_dirs)
        .map(|(socket, store)| {
            let port = restart_ports::release(socket);
            setup(
                command()
                    .arg("disposable-bind")
                    .arg(&map)
                    .arg(port.to_string())
                    .arg(store),
            );
            authority(&root, &map, port, store)
        })
        .collect::<Vec<_>>();
    let fleet = Fleet::enroll(
        &map,
        ["root-a", "root-b"].map(|name| root.path().join(name)),
    );
    // Reserve restart addresses after releasing all 21 owner reservations.
    // The helper keeps both ports outside automatic allocation and prevents
    // sibling fixtures from issuing them again during the cold owner reads.
    let [left_edge, right_edge] = restart_ports::reserve().unwrap();
    let start_edge = |i, slot| {
        let port = restart_ports::release(slot);
        let edge = root.start(fleet.edge_command(i, port), START).unwrap();
        assert_eq!(edge.ready.address.port(), port);
        edge
    };
    let edges = [start_edge(0, left_edge), start_edge(1, right_edge)];
    let endpoints = edges.each_ref().map(|edge| edge.ready.address);
    let clients = edges.each_ref().map(Client::new);
    let old = Blob::new(b"convergence keeps the historical payload");
    clients[0].put(&[&old]).await;
    let action_key = digest(b"convergence preserves an action result");
    let action = action_result(&[&old], None);
    assert_eq!(
        clients[0].update(&action_key, &action).await.unwrap(),
        action
    );
    let traffic = interrupt.then(|| foreground::Traffic::new(&old));
    if let Some(traffic) = &traffic {
        traffic.seed(&clients[0]).await;
    }
    let mut tranches = Vec::new();
    let genesis = rows(&fleet);
    let mut controller = interrupt
        .then(|| enrollment::Controller::start(&root, &fleet, &genesis, &members, &action_members));
    let op = controller.as_ref().map_or_else(
        || root.path().join("convergence"),
        |controller| controller.journal.clone(),
    );
    let args = [
        "converge".into(),
        env!("CARGO_BIN_EXE_forge-service").into(),
        path(&map),
        genesis[0]["head_sha256"].as_str().unwrap().into(),
        members.join(","),
        path(&op),
        path(&fleet.roots[1]),
        path(&fleet.roots[0]),
    ];
    let mut checked_args = args.to_vec();
    checked_args.insert(1, "--check-tail".into());
    if let Some(traffic) = &traffic {
        progress(
            &args,
            &fleet,
            ("pending", "no_journal"),
            (19, 8),
            &genesis[0],
        );
        let mut status = args.clone();
        status[0] = "converge-status".into();
        status[3] = "a".repeat(64);
        assert!(
            invoke(&status)
                .unwrap_err()
                .contains("expected the exact active predecessor")
        );
        status[3].clone_from(&args[3]);
        assert!(
            invoke(&status[..status.len() - 1])
                .unwrap_err()
                .contains("two to eight roots")
        );
        assert!(!op.exists());
        // The fixture observation still names the intended nineteenth
        // incarnation while a different pinned store answers at its alias.
        let last = owners.pop().unwrap();
        let port = last.ready.address.port();
        stop(last);
        let foreign = root.store("enrollment-tail-impostor").unwrap();
        assert_ne!(prepare(&foreign), members[18].split_once('=').unwrap().1);
        let wrong = owner(&root, &foreign, port);
        let mut writer = controller.take().unwrap().refuses_unverified_tail(&fleet);
        for client in &clients {
            client.read(&[&old], &[Code::Ok]).await;
            assert_eq!(client.action(&action_key).await.unwrap(), action);
        }
        stop(wrong);
        owners.push(owner(&root, &root.path().join("cas-18"), port));

        // Keep the exact same observation after restoring the intended route.
        writer.interrupt(
            |verb, index| {
                assert_eq!((verb, index), ("prepare", 0));
                Err("lost first convergence prepare reply".into())
            },
            "lost first convergence prepare reply",
        );
        let mut writer = writer.reopen();
        writer.refused_drift(&fleet);
        assert!(!op.join("step-000/prepared-0.json").exists());
        assert!(!op.join("step-001").exists());
        progress(
            &args,
            &fleet,
            ("recovery", "append_incomplete"),
            (19, 8),
            &genesis[0],
        );
        let prepared = rows(&fleet);
        assert_eq!(
            prepared
                .iter()
                .filter(|row| row["phase"] == "prepared")
                .count(),
            1
        );

        let child = op.join("step-000");
        let before_file = child.join("before-0.json");
        let before = fs::read(&before_file).unwrap();
        fs::write(&before_file, b"conflicting saved predecessor\n").unwrap();
        let damaged_child = step_evidence(&child);
        let held_roots = root_records(&fleet);
        let mut status = args.clone();
        status[0] = "converge-status".into();
        assert_eq!(
            invoke(&status).unwrap_err(),
            "saved evidence differs: before-0.json"
        );
        let error = expand::run(&args, |verb, root| {
            panic!("conflict attempted {verb} {root}")
        })
        .unwrap_err()
        .to_string();
        assert_eq!(
            error,
            "saved evidence differs: before-0.json; preserve the convergence journal and repeat the exact converge command"
        );
        assert_eq!(root_records(&fleet), held_roots);
        assert_eq!(step_evidence(&child), damaged_child);
        assert!(!op.join("step-001").exists());
        fs::write(&before_file, before).unwrap();

        let mut first_cut = false;
        writer.interrupt(
            |verb, step| {
                if (verb, step) == ("activate", 0) {
                    assert!(!first_cut, "repeated first activation barrier");
                    first_cut = true;
                    let split = rows(&fleet);
                    fleet.check(0, &split[0], "active", 1);
                    fleet.check(1, &split[1], "prepared", 1);
                    assert_eq!(split[0]["head_sha256"], split[1]["head_sha256"]);
                    tokio::task::block_in_place(|| {
                        tokio::runtime::Handle::current().block_on(traffic.mixed(
                            0,
                            &clients,
                            &old,
                            &action_key,
                            &action,
                        ))
                    });
                }
                if (verb, step) == ("checkpoint", 0) {
                    let refused = invoke(&args).unwrap_err();
                    assert!(
                        refused.contains("operation directory unavailable"),
                        "{refused}"
                    );
                    return Err("lost first convergence checkpoint".into());
                }
                Ok(())
            },
            "lost first convergence checkpoint",
        );
        assert!(first_cut, "first activation foreground barrier did not run");
        let cut = rows(&fleet);
        for row in &cut {
            assert_eq!(row["phase"], "active");
            assert_eq!(row["cas_count"], 16);
            assert_eq!(row["generation"], 1);
        }
        assert!(!op.join("step-000/checkpoint").exists());
        assert!(!op.join("step-001").exists());
        clients[1].read(&[&old], &[Code::Ok]).await;
        assert_eq!(clients[1].action(&action_key).await.unwrap(), action);
        // All roots are active, but one saved VERIFY reply is absent.
        // No checkpoint or stronger enrollment count may be inferred.
        let verified = child.join("verified-1.json");
        let saved = op.with_extension("held-verified");
        fs::rename(&verified, &saved).unwrap();
        progress(
            &args,
            &fleet,
            ("recovery", "verification_incomplete"),
            (19, 8),
            &genesis[0],
        );
        fs::rename(saved, verified).unwrap();
        progress(
            &args,
            &fleet,
            ("recovery", "checkpoint_missing"),
            (19, 16),
            &cut[0],
        );
        let mut status = args.clone();
        status[0] = "converge-status".into();
        status[3] = cut[0]["head_sha256"].as_str().unwrap().into();
        assert!(
            invoke(&status)
                .unwrap_err()
                .contains("saved convergence intent differs")
        );
        assert!(!op.join("step-000/checkpoint").exists());
        let mut changed = args.clone();
        changed[4] = members[..18].join(",");
        let error = invoke(&changed).unwrap_err();
        assert!(
            error.contains("saved convergence intent differs"),
            "{error}"
        );

        // A later directory may not be adopted while this step has no
        // checkpoint, even if the live fleet already shows its successor.
        let premature = op.join("step-001");
        use std::os::unix::fs::DirBuilderExt;
        fs::DirBuilder::new()
            .mode(0o700)
            .create(&premature)
            .unwrap();
        let error = invoke(&args).unwrap_err();
        assert!(error.contains("unexpected follow-on"), "{error}");
        assert_eq!(rows(&fleet), cut);
        fs::remove_dir(&premature).unwrap();

        tranches.push(acknowledge_tranche(&clients[0], &[8, 16], &owners[15], &members[15]).await);

        // Recover an existing child at the stage cap. Creating a new
        // child must wait for an abandoned stage to be archived.
        for nonce in 0..129 {
            fs::create_dir(op.join(format!(".rolling-expand-{nonce:016x}"))).unwrap();
        }
        let error = invoke(&checked_args).unwrap_err();
        assert!(
            error.contains("convergence staging limit reached"),
            "{error}"
        );
        let first_step = op.join("step-000");
        let first_evidence = step_evidence(&first_step);
        assert!(first_step.join("checkpoint").exists());
        // The checked retry recovered the first checkpoint despite a
        // populated owner in that tranche, and did not create step 001.
        assert_eq!(read_json(&first_step.join("verified-0.json")), cut[0]);
        progress(
            &args,
            &fleet,
            ("blocked", "staging_limit"),
            (19, 16),
            &cut[0],
        );
        assert!(!premature.exists());
        assert_eq!(rows(&fleet), cut);

        let archive = root.store("convergence-evidence").unwrap();
        let stage_name = ".rolling-expand-0000000000000000";
        fs::rename(op.join(stage_name), archive.join(stage_name)).unwrap();
        for (name, expected) in [
            ("checkpoint", "saved evidence differs: checkpoint"),
            ("verified-0.json", "missing child verification receipt"),
        ] {
            let original = first_step.join(name);
            let saved = archive.join(name);
            fs::rename(&original, &saved).unwrap();
            if name == "checkpoint" {
                let mut damaged = read_json(&saved);
                damaged["seal"] = serde_json::json!("0".repeat(64));
                fs::write(&original, damaged.to_string()).unwrap();
            }
            let mut status = args.clone();
            status[0] = "converge-status".into();
            let want = if name == "checkpoint" {
                "noncanonical convergence checkpoint"
            } else {
                "missing child verification receipt"
            };
            assert!(invoke(&status).unwrap_err().contains(want));
            assert_eq!(rows(&fleet), cut);
            assert!(!premature.exists());
            let error = expand::run(&args, |verb, index| {
                panic!("damaged evidence attempted {verb} {index}")
            })
            .unwrap_err()
            .to_string();
            assert!(error.contains(expected), "{error}");
            assert_eq!(rows(&fleet), cut);
            assert!(!premature.exists());
            if name == "checkpoint" {
                fs::rename(&original, archive.join("damaged-checkpoint")).unwrap();
            }
            fs::rename(saved, original).unwrap();
        }
        assert_eq!(step_evidence(&first_step), first_evidence);

        let last = owners.pop().unwrap();
        let port = last.ready.address.port();
        stop(last);
        let impostor = root.store("convergence-impostor").unwrap();
        assert_ne!(prepare(&impostor), members[18].split_once('=').unwrap().1);
        let wrong = owner(&root, &impostor, port);
        let error = invoke(&args).unwrap_err();
        assert!(error.contains("prepare at"), "{error}");
        assert!(
            error.contains("could not confirm pinned CAS candidate"),
            "{error}"
        );
        assert_eq!(rows(&fleet), cut);
        assert!(op.join("step-000/checkpoint").exists());
        assert!(!op.join("step-001/checkpoint").exists());
        stop(wrong);
        owners.push(owner(&root, &root.path().join("cas-18"), port));

        // With both child journals published, restore the cap condition.
        // Stop after the final step's first activation commits.
        fs::rename(archive.join(stage_name), op.join(stage_name)).unwrap();
        writer.interrupt(
            |verb, index| {
                if (verb, index) == ("activate", 0) {
                    let split = rows(&fleet);
                    fleet.check(0, &split[0], "active", 2);
                    fleet.check(1, &split[1], "prepared", 2);
                    assert_eq!(split[0]["head_sha256"], split[1]["head_sha256"]);
                    tokio::task::block_in_place(|| {
                        tokio::runtime::Handle::current().block_on(traffic.mixed(
                            1,
                            &clients,
                            &old,
                            &action_key,
                            &action,
                        ))
                    });
                    return Err("lost final step activation reply".into());
                }
                Ok(())
            },
            "lost final step activation reply",
        );
        let partial = rows(&fleet);
        assert_eq!(
            partial
                .iter()
                .filter(|row| row["phase"] == "active")
                .count(),
            1
        );
        assert_eq!(
            partial
                .iter()
                .filter(|row| row["phase"] == "prepared")
                .count(),
            1
        );
        for row in &partial {
            assert_eq!(row["generation"], 2);
            assert_eq!(row["cas_count"], 19);
        }
        assert_eq!(partial[0]["head_sha256"], partial[1]["head_sha256"]);
        assert_eq!(partial[0]["parent_sha256"], cut[0]["head_sha256"]);
        assert!(!premature.join("active-0.json").exists());
        assert_eq!(step_evidence(&first_step), first_evidence);
        progress(
            &args,
            &fleet,
            ("recovery", "append_incomplete"),
            (19, 16),
            &cut[0],
        );

        // Keep both frontends and the interrupted journal live. Remove only
        // the final destination, prove refusal, then open its same store.
        let lost = owners.pop().unwrap();
        let port = lost.ready.address.port();
        lose(lost).await;
        traffic.outage(&clients, &action_key, &action).await;
        owners.push(owner(&root, &root.path().join("cas-18"), port));
        traffic.refused_bytes(&owners, &members).await;
        assert_eq!(rows(&fleet), partial);
        assert_eq!(step_evidence(&first_step), first_evidence);
        controller = Some(writer.reopen());
    }
    let first_step = op.join("step-000");
    let first_before_retry = interrupt.then(|| step_evidence(&first_step));
    if let Some(writer) = &mut controller {
        writer.interrupt(
            |verb, step| {
                assert!((verb, step) != ("activate", 0), "leader activated twice");
                if (verb, step) == ("checkpoint", 1) {
                    return Err("lost final convergence checkpoint".into());
                }
                Ok(())
            },
            "lost final convergence checkpoint",
        );
        let cut = rows(&fleet);
        progress(
            &args,
            &fleet,
            ("recovery", "checkpoint_missing"),
            (19, 19),
            &cut[0],
        );
        assert!(!op.join("step-001/checkpoint").exists());
        writer.finish();
    }
    if !interrupt {
        // Slot 18 is in the second append. Keep the exact requested roster
        // but serve a different physical store at that candidate's address.
        let last = owners.pop().unwrap();
        let port = last.ready.address.port();
        stop(last);
        let impostor = root.store("preflight-impostor").unwrap();
        let impostor_pin = prepare(&impostor);
        assert_ne!(impostor_pin, members[18].split_once('=').unwrap().1);
        let wrong = owner(&root, &impostor, port);
        let before = root_records(&fleet);
        assert!(!op.exists());
        let result = expand::run(&checked_args, |verb, index| {
            panic!("late wrong pin allowed {verb} {index}")
        });
        assert!(result.is_err(), "late wrong pin was accepted: {result:?}");
        assert!(!op.exists(), "late wrong pin published the parent journal");
        assert_eq!(root_records(&fleet), before);
        assert_eq!(rows(&fleet), genesis);

        // Now request the live store's actual pin, after an acknowledged
        // write. Identity alone must not make this candidate admissible.
        let seeded = Blob::new(b"late candidate already contains committed bytes");
        let direct = Client::new(&wrong);
        assert_eq!(
            direct.upload(&seeded).await.unwrap(),
            seeded.data.len() as i64
        );
        direct.read(&[&seeded], &[Code::Ok]).await;
        let mut nonempty_roster = members.clone();
        nonempty_roster[18] = format!("{port}={impostor_pin}");
        let mut nonempty_args = checked_args.clone();
        nonempty_args[5] = nonempty_roster.join(",");
        let result = expand::run(&nonempty_args, |verb, index| {
            panic!("late nonempty candidate allowed {verb} {index}")
        });
        let error = result.unwrap_err().to_string();
        assert!(error.contains("expected an empty CAS candidate"), "{error}");
        assert!(
            !op.exists(),
            "late nonempty candidate published the parent journal"
        );
        assert_eq!(root_records(&fleet), before);
        assert_eq!(rows(&fleet), genesis);
        direct.read(&[&seeded], &[Code::Ok]).await;

        for client in &clients {
            client.read(&[&old], &[Code::Ok]).await;
            assert_eq!(client.action(&action_key).await.unwrap(), action);
        }
        stop(wrong);
        owners.push(owner(&root, &root.path().join("cas-18"), port));
    }
    let done = invoke(if interrupt { &args[..] } else { &checked_args }).unwrap();
    if let Some(before) = first_before_retry {
        assert_eq!(step_evidence(&first_step), before);
    }
    assert_eq!(done["phase"], "verified");
    assert_eq!(done["remaining"], 0);
    assert_eq!(done["generation"], 2);
    assert_eq!(done["cas"], serde_json::json!(members));
    if interrupt {
        progress(&args, &fleet, ("active", "verified"), (19, 19), &done);
    }
    let complete_roots = root_records(&fleet);
    let complete_evidence = [0, 1].map(|step| step_evidence(&op.join(format!("step-{step:03}"))));
    // Ignore the prior returned result as a recovery input. A repeated
    // invocation may check live status and sync, but must not mutate.
    let replayed = expand::run(&checked_args, |verb, index| {
        panic!("completed replay attempted {verb} {index}")
    })
    .unwrap();
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&replayed).unwrap(),
        done
    );
    assert_eq!(root_records(&fleet), complete_roots);
    assert_eq!(
        [0, 1].map(|step| step_evidence(&op.join(format!("step-{step:03}")))),
        complete_evidence
    );
    if let Some(mut writer) = controller {
        writer.idle();
        assert_eq!(root_records(&fleet), complete_roots);
    }
    tranches.push(acknowledge_tranche(&clients[0], &[8, 16, 19], &owners[18], &members[18]).await);
    let first = read_json(&op.join("step-000/verified-0.json"));
    let second = read_json(&op.join("step-001/verified-0.json"));
    assert_eq!(first["cas_count"], 16);
    assert_eq!(first["parent_sha256"], genesis[0]["head_sha256"]);
    assert_eq!(second["cas_count"], 19);
    assert_eq!(second["parent_sha256"], first["head_sha256"]);
    assert_eq!(second["head_sha256"], done["head_sha256"]);
    for row in rows(&fleet) {
        assert_eq!(row["head_sha256"], done["head_sha256"]);
        assert_eq!(row["phase"], "active");
    }

    let mut equal = args;
    equal[3] = done["head_sha256"].as_str().unwrap().into();
    let unused = root.path().join("no-change");
    equal[5] = path(&unused);
    assert_eq!(invoke(&equal).unwrap()["phase"], "unchanged");
    if interrupt {
        progress(&equal, &fleet, ("active", "unchanged"), (19, 19), &done);
    }
    assert!(!unused.exists());
    assert_eq!(edges.each_ref().map(|edge| edge.ready.address), endpoints);
    for client in clients {
        client.read(&[&old], &[Code::Ok]).await;
        assert_eq!(client.action(&action_key).await.unwrap(), action);
    }
    for edge in edges {
        stop(edge);
    }
    if let Some(traffic) = &traffic {
        let original_home = foreground::original_home(&old);
        let acknowledged = || traffic.acknowledged().chain(&tranches);
        let mut cold_slots = [false; 19];
        cold_slots[original_home] = true;
        for item in acknowledged() {
            cold_slots[item.home] = true;
        }
        owners = owners
            .into_iter()
            .enumerate()
            .map(|(slot, service)| {
                if cold_slots[slot] {
                    let port = service.ready.address.port();
                    stop(service);
                    owner(&root, &root.path().join(format!("cas-{slot}")), port)
                } else {
                    service
                }
            })
            .collect();
        foreground::pinned_bytes(&owners[original_home], &members[original_home], &old).await;
        for item in acknowledged() {
            foreground::pinned_bytes(&owners[item.home], &members[item.home], &item.blob).await;
        }
    }
    for (i, endpoint) in endpoints.into_iter().enumerate() {
        let edge = root
            .start(fleet.edge_command(i, endpoint.port()), START)
            .unwrap();
        assert_eq!(edge.ready.address, endpoint);
        let client = Client::new(&edge);
        client.read(&[&old], &[Code::Ok]).await;
        assert_eq!(client.action(&action_key).await.unwrap(), action);
        if let Some(traffic) = &traffic {
            traffic.cold_edge(&client, &tranches).await;
        }
        stop(edge);
    }
    if !interrupt {
        let head = done["head_sha256"].as_str().unwrap();
        let owner_count = [
            "owner-count".into(),
            env!("CARGO_BIN_EXE_forge-service").into(),
            path(&map),
            head.into(),
            path(&fleet.roots[0]),
            path(&fleet.roots[1]),
        ];
        let healthy = invoke(&owner_count).unwrap();
        assert_eq!(healthy["enrolled_slots"], 19);
        assert_eq!(healthy["observed_slots"], 19);
        assert_eq!(healthy["observed_on_all_roots"], 19);
        assert_eq!(healthy["writable_on_all_roots"], 19);
        assert_eq!(healthy["all_writable"], true);
        assert_eq!(healthy["edge_adoption"], "unobserved");
        stop(owners.pop().unwrap());
        let partial = invoke(&owner_count).unwrap();
        assert_eq!(partial["head_sha256"], head);
        assert_eq!(partial["enrolled_slots"], 19);
        assert_eq!(partial["observed_slots"], 18);
        assert_eq!(partial["observed_on_all_roots"], 18);
        assert_eq!(partial["writable_on_all_roots"], 18);
        assert_eq!(partial["failed_slots"], serde_json::json!([18]));
        assert_eq!(partial["all_writable"], false);
        assert_eq!(partial["complete"], false);
    }
    for node in actions.into_iter().chain(owners) {
        stop(node);
    }
}
