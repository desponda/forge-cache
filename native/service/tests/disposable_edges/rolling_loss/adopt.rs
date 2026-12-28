use super::*;
use crate::expandcli::expand::{
    self,
    enrollment::{
        Link, RotationCustody, RotationIdentity,
        core::{Adoption, Digest, Epoch, Error, Mapping, Owner, Pod, Scope, Snapshot, Step},
        parse_digest, parse_member,
    },
};
use std::{io::Write, os::unix::fs::MetadataExt, path::PathBuf};

fn epoch(row: &serde_json::Value) -> Epoch {
    Epoch {
        head: parse_digest(row["head_sha256"].as_str().unwrap()).unwrap(),
        generation: row["generation"].as_u64().unwrap(),
    }
}

fn disk(path: &Path) -> Digest {
    use sha2::{Digest as _, Sha256};
    let meta = fs::metadata(path).unwrap();
    let mut hash = Sha256::new();
    hash.update(meta.dev().to_be_bytes());
    hash.update(meta.ino().to_be_bytes());
    hash.finalize().into()
}

fn observation(scope: Scope, rows: &[Owner], actions: &[(u16, Digest)], sequence: u64) -> Snapshot {
    Snapshot {
        scope,
        sequence,
        desired: rows.len(),
        pods: rows
            .iter()
            .rev()
            .copied()
            .map(|owner| Pod::Verified {
                owner,
                witnesses: [owner; 3],
            })
            .collect(),
        actions: actions.to_vec(),
    }
}

// One exclusive fixture provider, one operator grant. No external writer
// can enter the private roots or routes while this provider is borrowed.
struct Custody {
    grant: PathBuf,
    scope: Scope,
    before: Epoch,
    after: Epoch,
    old: Owner,
    replacement: Owner,
    old_dir: PathBuf,
    new_dir: PathBuf,
    old_disk: Digest,
    new_disk: Digest,
    snapshot: Snapshot,
}

impl Custody {
    fn authorization(&self) -> String {
        format!(
            "fenced slot=1 {:?} {:?} {:?} {:?} {:?} {:?} {:?}\n",
            self.scope,
            self.before,
            self.after,
            self.old,
            self.old_disk,
            self.replacement,
            self.new_disk
        )
    }

    fn check(&self) -> Result<(), Error> {
        if fs::read(&self.grant)? != self.authorization().as_bytes()
            || disk(&self.old_dir) != self.old_disk
            || disk(&self.new_dir) != self.new_disk
            || self.old_disk == self.new_disk
        {
            return Err(Error::Unsafe);
        }
        Ok(())
    }

    fn append_observation(&self, rows: &[Owner], sequence: u64) -> Result<Snapshot, Error> {
        self.check()?;
        if rows.iter().any(|row| {
            row.uid == self.old.uid || row.alias == self.old.alias || row.pin == self.old.pin
        }) {
            return Err(Error::Unsafe);
        }
        Ok(observation(
            self.scope,
            rows,
            &self.snapshot.actions,
            sequence,
        ))
    }
}

impl RotationCustody for Custody {
    fn verify_and_observe(
        &mut self,
        scope: Scope,
        before: Epoch,
        after: Epoch,
        slot: usize,
        old_route: (u16, Digest),
        replacement_route: (u16, Digest),
    ) -> Result<RotationIdentity, Error> {
        self.check()?;
        if (scope, before, after, slot) != (self.scope, self.before, self.after, 1)
            || old_route != (self.old.alias, self.old.pin)
            || replacement_route != (self.replacement.alias, self.replacement.pin)
        {
            return Err(Error::Unsafe);
        }
        Ok(RotationIdentity {
            old: self.old,
            old_disk: self.old_disk,
            replacement: self.replacement,
            replacement_disk: self.new_disk,
            observation: self.snapshot.clone(),
        })
    }
}

// The listener drops the previous shared phase guard only after installing
// its new routes. Root publication alone does not establish that view.
async fn wait_for_phase_exit(path: &Path) {
    let guard = fs::File::open(path).unwrap();
    timeout(Duration::from_secs(5), async {
        let mut poll = tokio::time::interval(Duration::from_millis(25));
        loop {
            poll.tick().await;
            match guard.try_lock() {
                Ok(()) => {
                    guard.unlock().unwrap();
                    break;
                }
                Err(std::fs::TryLockError::WouldBlock) => {}
                Err(error) => panic!("phase guard {}: {error}", path.display()),
            }
        }
    })
    .await
    .unwrap_or_else(|_| panic!("listener retained previous phase: {}", path.display()));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fenced_rotation_reattaches_original_executor_and_appends() {
    timeout(Duration::from_secs(120), exercise()).await.unwrap();
}

async fn exercise() {
    let Shards {
        root,
        layout,
        cas: [survivor, lost],
        cas_dirs,
        actions,
        ..
    } = start_shards();
    let fleet = Fleet::enroll(&layout, ["adopt-a", "adopt-b"].map(|n| root.path().join(n)));
    let status = |i| report(&setup(&mut fleet.command(i, "status")));
    let genesis = status(0);
    let scope = Scope {
        deployment: [21; 16],
        replica_set: [31; 16],
        fleet: parse_digest(&fleet.digest).unwrap(),
        roots: [0, 1].map(|i| parse_digest(status(i)["root_id"].as_str().unwrap()).unwrap()),
        layout: parse_digest(genesis["base_sha256"].as_str().unwrap()).unwrap(),
    };
    let mut rows = genesis["cas"]
        .as_array()
        .unwrap()
        .iter()
        .enumerate()
        .map(|(i, row)| {
            let (alias, pin) = parse_member(row.as_str().unwrap()).unwrap();
            Owner {
                uid: [i as u8 + 1; 16],
                alias,
                pin,
            }
        })
        .collect::<Vec<_>>();
    let map = fs::read_to_string(&layout).unwrap();
    let action_rows = map
        .lines()
        .find_map(|row| row.strip_prefix("actions "))
        .unwrap()
        .split(',')
        .map(|row| parse_member(row).unwrap())
        .collect::<Vec<_>>();
    let state = root.store("adopt-executor").unwrap();
    let forge = env!("CARGO_BIN_EXE_forge-service");
    let link = Link::new(forge, &layout, &fleet.roots, &state, scope).unwrap();
    let state_bytes = || fs::read(state.join("state")).unwrap();
    let mut writer = link
        .initialize(
            Mapping {
                scope,
                epoch: epoch(&genesis),
                enrolled: rows.clone(),
                observation: 1,
            },
            &observation(scope, &rows, &action_rows, 1),
        )
        .unwrap();
    let start = |name: &str, id: u8| {
        let dir = root.store(name).unwrap();
        let pin = prepare(&dir);
        let [socket] = restart_ports::reserve().unwrap();
        let alias = restart_ports::release(socket);
        let service = owner(&root, &dir, alias);
        (
            dir,
            service,
            Owner {
                uid: [id; 16],
                alias,
                pin: parse_digest(&pin).unwrap(),
            },
        )
    };
    let [left, right] = [0, 1].map(|i| root.start(fleet.edge_command(i, 0), START).unwrap());
    let clients = [&left, &right].map(Client::new);
    let initial_paths = placement_oracle::Placement::initial(2).unwrap();
    let three_paths = initial_paths.append(1).unwrap();
    let four_paths = three_paths.append(1).unwrap();
    // Force exactly one move. The original copy on slot zero must remain
    // readable through both appends without being uploaded again.
    let kept = (0..4096)
        .find_map(|n| {
            use sha2::{Digest as _, Sha256};
            let bytes = format!("adopt survivor {n}");
            let key = Sha256::digest(bytes.as_bytes()).into();
            (initial_paths.route(&key) == 0
                && three_paths.route(&key) == 2
                && four_paths.route(&key) == 2)
                .then(|| Blob::new(bytes.as_bytes()))
        })
        .expect("one-move survivor from the original slot");
    let missing = Blob::new(&on_slot(1, |n| format!("adopt lost {n}").into_bytes()));
    let keys = [
        digest(b"adopt survivor action"),
        digest(b"adopt lost action"),
    ];
    let expected = [
        action_result(&[&kept], None),
        action_result(&[&missing], None),
    ];
    let seeder = edge(&root, &layout);
    let seed = Client::new(&seeder);
    seed.put(&[&kept, &missing]).await;
    for (key, value) in keys.iter().zip(&expected) {
        assert_eq!(seed.update(key, value).await.unwrap(), *value);
    }

    drop(seed);
    stop(seeder);

    let (_, added, third) = start("adopt-third", 3);
    rows.push(third);
    let tick = |writer: &mut _, snap: &Snapshot| link.tick(writer, snap, |_, _| Ok(()));
    let snap = observation(scope, &rows, &action_rows, 2);
    assert!(matches!(tick(&mut writer, &snap), Ok(Step::Submitted(_))));
    assert!(matches!(tick(&mut writer, &snap), Ok(Step::Promoted(_))));
    for (root, client) in fleet.roots.iter().zip(&clients) {
        wait_for_phase_exit(&root.join("members")).await;
        client.read(&[&kept, &missing], &[Code::Ok; 2]).await;
        for (key, result) in keys.iter().zip(&expected) {
            assert_eq!(&client.action(key).await.unwrap(), result);
        }
    }
    let old = rows[1];
    let before = epoch(&status(0));
    let before_state = state_bytes();
    let old_dir = cas_dirs[1].clone();
    let old_disk = disk(&old_dir);
    lose(lost).await;

    let (new_dir, candidate, replacement) = start("adopt-replacement", 4);
    stop(candidate);
    let candidate = owner(&root, &new_dir, replacement.alias);
    let raw_pin = status_hex(replacement.pin);
    pinned_presence(
        &candidate,
        PresencePin::Standard(&raw_pin),
        &missing,
        Some(false),
    )
    .await;
    let op = root.path().join("adopt-rotation");
    let old_row = status(0);
    let old_pin = old_row["cas"][1]
        .as_str()
        .unwrap()
        .split_once('=')
        .unwrap()
        .1;
    let args = [
        "rotate",
        forge,
        layout.to_str().unwrap(),
        old_row["head_sha256"].as_str().unwrap(),
        "1",
        old_pin,
        &format!("{}={raw_pin}", replacement.alias),
        "--old-owner-fenced",
        op.to_str().unwrap(),
        fleet.roots[0].to_str().unwrap(),
        fleet.roots[1].to_str().unwrap(),
    ]
    .map(str::to_owned);
    assert!(
        expand::run(&args, |verb, i| {
            if (verb, i) == ("activate", 0) {
                return Err("fixture split cut".into());
            }
            Ok(())
        })
        .unwrap_err()
        .to_string()
        .contains("fixture split cut")
    );
    assert_eq!(status(0)["phase"], "active");
    assert_eq!(status(1)["phase"], "prepared");
    wait_for_phase_exit(&fleet.roots[0].join("members")).await;
    wait_for_phase_exit(&fleet.roots[1]).await;
    let after = epoch(&status(0));
    rows[1] = replacement;
    let new_disk = disk(&new_dir);
    let mut custody = Custody {
        grant: root.path().join("operator-grant"),
        scope,
        before,
        after,
        old,
        replacement,
        old_dir,
        new_dir,
        old_disk,
        new_disk,
        snapshot: observation(scope, &rows, &action_rows, 3),
    };
    let mut grant = fs::File::options()
        .write(true)
        .create_new(true)
        .open(&custody.grant)
        .unwrap();
    grant.write_all(custody.authorization().as_bytes()).unwrap();
    grant.sync_all().unwrap();
    fs::File::open(root.path()).unwrap().sync_all().unwrap();
    let adopt = |writer: &mut crate::expandcli::expand::enrollment::core::Executor,
                 custody: &mut Custody| {
        writer.adopt_rotation(&mut link.rotation_session(&op, custody))
    };
    assert!(adopt(&mut writer, &mut custody).is_err());
    assert_eq!(state_bytes(), before_state);
    for client in &clients {
        client
            .read(&[&kept, &missing], &[Code::Ok, Code::NotFound])
            .await;
        assert_eq!(client.action(&keys[0]).await.unwrap(), expected[0]);
        miss(client, &keys[1]).await;
    }
    expand::run(
        &["rotate-resume".into(), op.to_str().unwrap().into()],
        |_, _| Ok(()),
    )
    .unwrap();
    assert_eq!(epoch(&status(1)), after);
    for root in &fleet.roots {
        wait_for_phase_exit(&root.join("members")).await;
    }

    assert!(tick(&mut writer, &custody.snapshot).is_err());
    assert_eq!(state_bytes(), before_state);
    custody.snapshot.sequence = 1;
    assert!(adopt(&mut writer, &mut custody).is_err());
    assert_eq!(state_bytes(), before_state);
    custody.snapshot.sequence = 3;
    fs::write(
        &custody.grant,
        b"unrelated operator grant
",
    )
    .unwrap();
    assert!(matches!(
        adopt(&mut writer, &mut custody),
        Err(Error::Unsafe)
    ));
    assert_eq!(state_bytes(), before_state);
    fs::write(&custody.grant, custody.authorization()).unwrap();
    grant.sync_all().unwrap();
    writer.fail_next_adoption_after_rename();
    assert!(adopt(&mut writer, &mut custody).is_err());
    drop(writer);
    let mut writer = link.reopen().unwrap();
    let adopted = state_bytes();
    assert_ne!(adopted, before_state);
    assert!(matches!(
        adopt(&mut writer, &mut custody),
        Ok(Adoption::AlreadyAdopted)
    ));
    assert_eq!(state_bytes(), adopted);

    let (_, final_owner, fourth) = start("adopt-fourth", 5);
    rows.push(old);
    assert!(custody.append_observation(&rows, 4).is_err());
    rows[3] = Owner {
        uid: old.uid,
        ..fourth
    };
    assert!(custody.append_observation(&rows, 4).is_err());
    rows[3] = fourth;
    let next = custody.append_observation(&rows, 4).unwrap();
    assert!(matches!(tick(&mut writer, &next), Ok(Step::Submitted(_))));
    assert!(matches!(tick(&mut writer, &next), Ok(Step::Promoted(_))));
    let final_rows = [status(0), status(1)];
    for root in &fleet.roots {
        wait_for_phase_exit(&root.join("members")).await;
    }

    assert_eq!(epoch(&final_rows[0]), epoch(&final_rows[1]));
    assert_eq!(final_rows[0]["parent_sha256"], status_hex(after.head));
    let actual = final_rows[0]["cas"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| parse_member(row.as_str().unwrap()).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(
        actual,
        rows.iter()
            .map(|owner| (owner.alias, owner.pin))
            .collect::<Vec<_>>()
    );
    for client in &clients {
        assert_eq!(client.action(&keys[0]).await.unwrap(), expected[0]);
        miss(client, &keys[1]).await;
    }
    let appended = (0..4096)
        .find_map(|n| {
            use sha2::{Digest as _, Sha256};
            let bytes = format!("adopt appended output {n}");
            let key = Sha256::digest(bytes.as_bytes()).into();
            (four_paths.route(&key) == 3).then(|| Blob::new(bytes.as_bytes()))
        })
        .expect("digest served by the fourth owner");
    let final_pin = status_hex(fourth.pin);
    pinned_presence(
        &final_owner,
        PresencePin::Standard(&final_pin),
        &appended,
        Some(false),
    )
    .await;
    clients[0].put(&[&missing, &appended]).await;
    pinned_presence(
        &final_owner,
        PresencePin::Standard(&final_pin),
        &appended,
        Some(true),
    )
    .await;
    Client::new(&final_owner)
        .read(&[&appended], &[Code::Ok])
        .await;
    for client in &clients {
        client
            .read(&[&kept, &missing, &appended], &[Code::Ok; 3])
            .await;
        assert_eq!(client.action(&keys[1]).await.unwrap(), expected[1]);
    }
    drop(writer);
    assert!(matches!(
        tick(&mut link.reopen().unwrap(), &next),
        Ok(Step::Idle(_))
    ));
    for node in [left, right, survivor, added, candidate, final_owner]
        .into_iter()
        .chain(actions)
    {
        stop(node);
    }
}

fn status_hex(bytes: Digest) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}
