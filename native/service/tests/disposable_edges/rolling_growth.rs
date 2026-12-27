//! A two-root fleet appends once and rotates the added slot twice.
use super::rolling_support::{Fleet, report};
use super::*;
use placement_oracle::Placement;
use sha2::{Digest as _, Sha256};
use std::fs;

fn witness(label: &str, predicate: impl Fn(&[u8; 32]) -> bool) -> Blob {
    for nonce in 0..256 {
        let bytes = format!("rolling {label} {nonce}");
        if predicate(&Sha256::digest(bytes.as_bytes()).into()) {
            return Blob::new(bytes.as_bytes());
        }
    }
    panic!("no placement witness for {label}");
}

pub(super) struct Reports {
    pub(super) paths: [PathBuf; 2],
    pub(super) head: String,
}

impl Fleet<'_> {
    pub(super) fn capture_pair(
        &self,
        generation: u64,
        phase: &str,
        mut command: impl FnMut(usize, &[PathBuf; 2]) -> Command,
    ) -> Reports {
        let paths = [0, 1].map(|index| {
            self.map
                .with_file_name(format!("{generation}-{phase}-{index}.json"))
        });
        let heads = [0, 1].map(|index| {
            let mut request = command(index, &paths);
            if phase == "prepared" && index != 0 {
                request.arg(&paths[0]);
            }
            let output = setup(&mut request);
            let admission = report(&output);
            let head = self.check(index, &admission, phase, generation).to_owned();
            let status = setup(&mut self.command(index, "status"));
            let status = report(&status);
            self.check(index, &status, phase, generation);
            assert_eq!(status, admission);
            fs::write(&paths[index], output).unwrap();
            head
        });
        assert_eq!(heads[0], heads[1]);
        Reports {
            paths,
            head: heads[0].clone(),
        }
    }

    fn activate(&self, generation: u64, prepared: &Reports) -> Reports {
        let active = self.capture_pair(generation, "active", |index, active| {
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
    let fleet = Fleet::enroll(
        &layout,
        ["rolling-a", "rolling-b"].map(|name| root.path().join(name)),
    );
    let genesis = fleet.capture_pair(0, "active", |index, _| fleet.command(index, "status"));
    let [left, right, appended, first, second] = restart_ports::reserve().unwrap();
    let [left, right] = [(0, left), (1, right)].map(|(index, listener)| {
        let port = listener.local_addr().unwrap().port();
        let cmd = fleet.edge_command(index, port);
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
    let prepared = fleet.capture_pair(1, "prepared", |index, _| {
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

        let next = fleet.capture_pair(generation, "prepared", |index, _| {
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rolling_fleet_replaces_the_original_fallback_slot_after_append() {
    timeout(Duration::from_secs(120), exercise_fallback_replacement())
        .await
        .expect("rolling fallback recovery deadline");
}

async fn exercise_fallback_replacement() {
    let Shards {
        root,
        layout,
        cas: [lost, survivor],
        cas_ports,
        cas_pins,
        action_pins,
        actions,
        ..
    } = start_shards();
    let layout_bytes = fs::read(&layout).unwrap();
    let fleet = Fleet::enroll(
        &layout,
        ["rolling-a", "rolling-b"].map(|name| root.path().join(name)),
    );
    let start = |index| {
        root.start(fleet.edge_command(index, 0), START)
            .expect("rolling edge ready")
    };
    let [a, b] = [0, 1].map(start);
    let [left, right] = [&a, &b].map(Client::new);

    let base = Placement::initial(2).unwrap();
    let expanded = base.append(1).unwrap();
    let moved = |key: &[u8; 32]| base.route(key) == 0 && expanded.route(key) == 2;
    let historical = witness("lost original fallback", moved);
    let fallback = witness("fresh replacement fallback probe", moved);
    let healthy = witness("untouched original", |key| {
        base.route(key) == 1 && expanded.route(key) == 1
    });
    let stationary = witness("new write on replaced slot", |key| {
        base.route(key) == 0 && expanded.route(key) == 0
    });
    let healthy_key = digest(b"healthy action during fallback replacement");
    let historical_key = digest(b"historical action during fallback replacement");
    let healthy_result = action_result(&[&healthy], None);
    let historical_result = action_result(&[&historical, &healthy], None);
    left.put(&[&healthy, &historical]).await;
    assert_eq!(
        left.update(&healthy_key, &healthy_result).await.unwrap(),
        healthy_result
    );
    assert_eq!(
        left.update(&historical_key, &historical_result)
            .await
            .unwrap(),
        historical_result
    );
    Client::new(&lost)
        .read(&[&historical, &healthy], &[Code::Ok, Code::NotFound])
        .await;

    let [added_listener, candidate_listener] = restart_ports::reserve().unwrap();
    let added_dir = root.store("added").unwrap();
    let added_pin = prepare(&added_dir);
    let added = owner(&root, &added_dir, restart_ports::release(added_listener));
    let addition = format!("{}={added_pin}", added.ready.address.port());
    let genesis = fleet.capture_pair(0, "active", |index, _| fleet.command(index, "status"));
    let prepared = fleet.capture_pair(1, "prepared", |index, _| {
        let mut cmd = fleet.command(index, "prepare");
        cmd.arg(&genesis.head).arg(&addition).args(&genesis.paths);
        cmd
    });
    let expanded_cut = fleet.activate(1, &prepared);
    Client::new(&added)
        .read(&[&historical], &[Code::NotFound])
        .await;
    for client in [&left, &right] {
        assert_eq!(
            client.action(&historical_key).await.unwrap(),
            historical_result
        );
    }

    // This disk stays stopped throughout recovery. Refill only what clients
    // request, with no copying from the retired disk or republishing actions.
    lose(lost).await;
    let dir = root.store("candidate").unwrap();
    let pin = prepare(&dir);
    assert_ne!(pin, added_pin);
    assert!(!cas_pins.contains(&pin) && !action_pins.contains(&pin));
    let candidate_port = restart_ports::release(candidate_listener);
    assert_ne!(candidate_port, cas_ports[0]);
    let candidate = owner(&root, &dir, candidate_port);
    let entry = format!("{candidate_port}={pin}");
    let replacement = fleet.capture_pair(2, "prepared", |index, _| {
        let mut cmd = fleet.command(index, "replace");
        cmd.arg(&expanded_cut.head)
            .arg("0")
            .arg(&cas_pins[0])
            .arg(&entry)
            .args(&expanded_cut.paths);
        cmd
    });
    for client in [&left, &right] {
        assert_eq!(client.action(&healthy_key).await.unwrap(), healthy_result);
        miss(client, &historical_key).await;
    }
    assert_eq!(
        right.upload(&stationary).await.unwrap_err().code(),
        Code::Unavailable
    );
    let active = fleet.activate(2, &replacement);
    let expected_roster =
        serde_json::json!([entry, format!("{}={}", cas_ports[1], cas_pins[1]), addition,]);

    // A foreign owner answering at the retired address cannot satisfy the
    // stale static map. The retained alternate route must use the new pin.
    let foreign_dir = root.store("foreign").unwrap();
    let foreign_pin = prepare(&foreign_dir);
    assert_ne!(foreign_pin, cas_pins[0]);
    let foreign = owner(&root, &foreign_dir, cas_ports[0]);
    let stale = edge(&root, &layout);
    let stale_client = Client::new(&stale);
    assert_eq!(
        stale_client.action(&healthy_key).await.unwrap(),
        healthy_result
    );
    let error = stale_client.action(&historical_key).await.unwrap_err();
    assert_eq!(
        (error.code(), error.message()),
        (Code::Unavailable, "wrong storage member")
    );
    let error = stale_client.upload(&historical).await.unwrap_err();
    assert_eq!(
        (error.code(), error.message()),
        (Code::Unavailable, "wrong storage member")
    );

    let direct_candidate = Client::new(&candidate);
    let direct_added = Client::new(&added);
    direct_candidate
        .read(&[&historical, &stationary], &[Code::NotFound; 2])
        .await;
    direct_added.read(&[&historical], &[Code::NotFound]).await;
    miss(&left, &historical_key).await;
    // Seed an independent probe directly on the new alternate to prove a
    // verified fallback, rather than merely accepting a miss.
    direct_candidate.put(&[&fallback]).await;
    for client in [&left, &right] {
        client.read(&[&fallback], &[Code::Ok]).await;
        client.stream(&fallback, 1, 4, Code::Ok).await;
    }
    left.put(&[&historical, &stationary]).await;
    let all = [&healthy, &historical, &stationary, &fallback];
    for (service, codes) in [
        (
            &survivor,
            [Code::Ok, Code::NotFound, Code::NotFound, Code::NotFound],
        ),
        (
            &added,
            [Code::NotFound, Code::Ok, Code::NotFound, Code::NotFound],
        ),
        (
            &candidate,
            [Code::NotFound, Code::NotFound, Code::Ok, Code::Ok],
        ),
        (&foreign, [Code::NotFound; 4]),
    ] {
        Client::new(service).read(&all, &codes).await;
    }

    drop((left, right, stale_client, direct_candidate, direct_added));
    for service in [a, b, stale, candidate] {
        stop(service);
    }
    let candidate = owner(&root, &dir, candidate_port);
    let [a, b] = [0, 1].map(start);
    for (index, service) in [&a, &b].into_iter().enumerate() {
        let row = report(&setup(&mut fleet.command(index, "status")));
        assert_eq!(fleet.check(index, &row, "active", 2), active.head);
        assert_eq!(row["parent_sha256"], expanded_cut.head);
        assert_eq!(row["change"], "replace");
        assert_eq!(row["replaced_slot"], 0);
        assert_eq!(row["cas"], expected_roster);
        let client = Client::new(service);
        assert_eq!(client.action(&healthy_key).await.unwrap(), healthy_result);
        assert_eq!(
            client.action(&historical_key).await.unwrap(),
            historical_result
        );
        client.read(&all, &[Code::Ok; 4]).await;
    }
    assert_eq!(fs::read(&layout).unwrap(), layout_bytes);
    for service in [a, b, survivor, added, candidate, foreign]
        .into_iter()
        .chain(actions)
    {
        stop(service);
    }
}
