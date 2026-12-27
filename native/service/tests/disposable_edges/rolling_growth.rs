//! A two-root fleet appends once and rotates the added slot twice.
use super::*;
use placement_oracle::Placement;
use serde_json::Value;
use sha2::{Digest as _, Sha256};
use std::fs;

fn hex_line(output: &str) -> &str {
    let value = output.strip_suffix('\n').expect("LF-terminated identity");
    assert_hex(value);
    value
}

fn assert_hex(value: &str) {
    assert_eq!(value.len(), 64);
    assert!(
        value
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
    );
}

fn witness(label: &str, predicate: impl Fn(&[u8; 32]) -> bool) -> Blob {
    for nonce in 0..256 {
        let bytes = format!("rolling {label} {nonce}");
        if predicate(&Sha256::digest(bytes.as_bytes()).into()) {
            return Blob::new(bytes.as_bytes());
        }
    }
    panic!("no placement witness for {label}");
}

struct Fleet<'a> {
    map: &'a Path,
    receipts: &'a Path,
    roots: [PathBuf; 2],
    ids: [String; 2],
    digest: String,
}

struct Reports {
    paths: [PathBuf; 2],
    head: String,
}

impl<'a> Fleet<'a> {
    fn enroll(map: &'a Path, dir: &'a Path) -> Self {
        let mut roots = ["rolling-a", "rolling-b"].map(|name| dir.join(name));
        let mut ids = roots.each_ref().map(|root| {
            hex_line(&setup(
                fleet_command("init", map, root).args(["--rolling", "2"]),
            ))
            .to_owned()
        });
        assert_ne!(ids[0], ids[1]);
        if ids[1] < ids[0] {
            ids.swap(0, 1);
            roots.swap(0, 1);
        }
        let members = ids.join(",");
        let digests = roots.each_ref().map(|root| {
            hex_line(&setup(fleet_command("bind", map, root).arg(&members))).to_owned()
        });
        assert_eq!(digests[0], digests[1]);
        Self {
            map,
            receipts: dir,
            roots,
            ids,
            digest: digests[0].clone(),
        }
    }

    fn command(&self, index: usize, verb: &str) -> Command {
        fleet_command(verb, self.map, &self.roots[index])
    }

    fn report(&self, index: usize, output: &str, generation: u64, phase: &str) -> Value {
        let line = output.strip_suffix('\n').expect("LF-terminated report");
        assert!(!line.contains('\n'), "{output:?}");
        let report: Value = serde_json::from_str(line).unwrap();
        assert_eq!(report["phase"], phase);
        assert_eq!(report["generation"].as_u64(), Some(generation));
        assert_eq!(report["root_id"], self.ids[index]);
        assert_eq!(report["fleet_sha256"], self.digest);
        assert_hex(report["head_sha256"].as_str().unwrap());
        report
    }

    fn capture(
        &self,
        generation: u64,
        phase: &str,
        mut command: impl FnMut(usize, &[PathBuf; 2]) -> Command,
    ) -> Reports {
        let paths = [0, 1].map(|index| {
            self.receipts
                .join(format!("{generation}-{phase}-{index}.json"))
        });
        let heads = [0, 1].map(|index| {
            let mut request = command(index, &paths);
            if phase == "prepared" && index != 0 {
                request.arg(&paths[0]);
            }
            let output = setup(&mut request);
            let admission = self.report(index, &output, generation, phase);
            let status = setup(&mut self.command(index, "status"));
            assert_eq!(self.report(index, &status, generation, phase), admission);
            fs::write(&paths[index], output).unwrap();
            admission["head_sha256"].as_str().unwrap().to_owned()
        });
        assert_eq!(heads[0], heads[1]);
        Reports {
            paths,
            head: heads[0].clone(),
        }
    }

    fn activate(&self, generation: u64, prepared: &Reports) -> Reports {
        let active = self.capture(generation, "active", |index, active| {
            let mut cmd = self.command(index, "activate");
            let first = if index == 0 {
                &prepared.paths[0]
            } else {
                &active[0]
            };
            cmd.arg(&prepared.head).arg(first).arg(&prepared.paths[1]);
            cmd
        });
        assert_eq!(active.head, prepared.head);
        for index in 0..2 {
            let verified = setup(
                self.command(index, "verify")
                    .arg(&active.head)
                    .args(&active.paths),
            );
            let saved = fs::read_to_string(&active.paths[index]).unwrap();
            assert_eq!(verified, saved);
        }
        active
    }
}

async fn exercise_rolling_growth() {
    let Shards {
        root,
        layout,
        cas,
        actions,
        ..
    } = start_shards();
    let original_map = fs::read(&layout).unwrap();
    let fleet = Fleet::enroll(&layout, root.path());
    let genesis = fleet.capture(0, "active", |index, _| fleet.command(index, "status"));
    let [left, right, appended, first, second] = restart_ports::reserve().unwrap();
    let [left, right] = [(0, left), (1, right)].map(|(index, listener)| {
        let port = listener.local_addr().unwrap().port();
        let mut cmd = fleet.command(index, "edge");
        cmd.arg(port.to_string()).args(["--fleet", &fleet.digest]);
        assert_eq!(restart_ports::release(listener), port);
        let edge = root.start(cmd, START).expect("rolling edge");
        assert_eq!(edge.ready.address.port(), port);
        edge
    });
    let edges = [&left, &right].map(Client::new);
    let originals = cas.each_ref().map(Client::new);

    let base = Placement::initial(2).unwrap();
    let expanded = base.append(1).unwrap();
    let slot = 2;
    let moving = |key: &[u8; 32]| expanded.route(key) == slot;
    let historical = witness("base-only output", moving);
    let base_owner = base.route(&Sha256::digest(&historical.data).into());
    let action_key = digest(b"rolling fleet action");
    let action = action_result(&[&historical], None);
    edges[0].put(&[&historical]).await;
    assert_eq!(edges[0].update(&action_key, &action).await.unwrap(), action);
    assert_eq!(edges[1].action(&action_key).await.unwrap(), action);

    let dir = root.store("appended").unwrap();
    let mut pin = prepare(&dir);
    let appended = owner(&root, &dir, restart_ports::release(appended));
    let addition = format!("{}={pin}", appended.ready.address.port());
    let prepared = fleet.capture(1, "prepared", |index, _| {
        let mut cmd = fleet.command(index, "prepare");
        cmd.arg(&genesis.head).arg(&addition).args(&genesis.paths);
        cmd
    });
    assert_ne!(prepared.head, genesis.head);
    let append_active = fleet.activate(1, &prepared);
    let stale_receipt = append_active.paths[0].clone();
    let mut active = append_active;
    let mut previous_service = appended;
    let mut previous_blob = witness("after append", moving);
    edges[0].put(&[&previous_blob]).await;
    Client::new(&previous_service)
        .read(&[&previous_blob, &historical], &[Code::Ok, Code::NotFound])
        .await;
    for original in &originals {
        original.read(&[&previous_blob], &[Code::NotFound]).await;
    }
    for edge in &edges {
        edge.read(&[&previous_blob, &historical], &[Code::Ok; 2])
            .await;
    }

    for (generation, listener) in [(2, first), (3, second)] {
        lose(previous_service).await;
        let dir = root.store(&format!("replacement-{generation}")).unwrap();
        let new_pin = prepare(&dir);
        assert_ne!(new_pin, pin);
        let service = owner(&root, &dir, restart_ports::release(listener));
        let candidate = Client::new(&service);
        let entry = format!("{}={new_pin}", service.ready.address.port());
        let replace = |index: usize| {
            let mut cmd = fleet.command(index, "replace");
            cmd.arg(&active.head)
                .arg(slot.to_string())
                .arg(&pin)
                .arg(&entry);
            cmd
        };

        if generation == 3 {
            let mut stale = replace(0);
            // Same root and fleet, but the append predates the first replacement.
            stale.arg(&stale_receipt).arg(&active.paths[1]);
            let result = process::output(&mut stale, START, 4096).unwrap();
            assert_eq!(result.status.code(), Some(1), "{result:?}");
            assert!(result.stdout.is_empty(), "{result:?}");
            for (index, path) in active.paths.iter().enumerate() {
                let status = setup(&mut fleet.command(index, "status"));
                assert_eq!(status, fs::read_to_string(path).unwrap());
            }
        }

        let next = fleet.capture(generation, "prepared", |index, _| {
            let mut cmd = replace(index);
            cmd.args(&active.paths);
            cmd
        });
        assert_ne!(next.head, active.head);
        let fresh = witness(&format!("after rotation {generation}"), moving);
        let steady = witness(&format!("steady during rotation {generation}"), |key| {
            base.route(key) == 1 && expanded.route(key) == 1
        });
        for edge in &edges {
            assert_eq!(
                edge.upload(&fresh).await.unwrap_err().code(),
                Code::Unavailable
            );
            edge.read(&[&historical], &[Code::Ok]).await;
        }
        edges[0].put(&[&steady]).await;
        originals[1].read(&[&steady], &[Code::Ok]).await;
        originals[0].read(&[&steady], &[Code::NotFound]).await;
        edges[1].read(&[&steady], &[Code::Ok]).await;
        candidate
            .read(&[&fresh, &steady, &historical], &[Code::NotFound; 3])
            .await;

        active = fleet.activate(generation, &next);
        edges[1].put(&[&fresh]).await;
        candidate
            .read(
                &[&fresh, &previous_blob, &historical],
                &[Code::Ok, Code::NotFound, Code::NotFound],
            )
            .await;
        for original in &originals {
            original
                .read(&[&fresh, &previous_blob], &[Code::NotFound; 2])
                .await;
        }
        for edge in &edges {
            edge.read(
                &[&fresh, &historical, &previous_blob],
                &[Code::Ok, Code::Ok, Code::NotFound],
            )
            .await;
            assert_eq!(edge.action(&action_key).await.unwrap(), action);
        }
        originals[base_owner]
            .read(&[&historical], &[Code::Ok])
            .await;
        originals[1 - base_owner]
            .read(&[&historical], &[Code::NotFound])
            .await;
        previous_service = service;
        previous_blob = fresh;
        pin = new_pin;
    }
    assert_eq!(fs::read(&layout).unwrap(), original_map);
    drop((edges, originals));
    for service in [left, right, previous_service]
        .into_iter()
        .chain(actions)
        .chain(cas)
    {
        stop(service);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rolling_fleet_appends_and_replaces_the_added_slot_twice() {
    timeout(Duration::from_secs(120), exercise_rolling_growth())
        .await
        .expect("rolling fleet fixture deadline");
}
