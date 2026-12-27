//! Real pinned owners, two rolling roots and independent placement witnesses.
#[path = "rolling_scale/model.rs"]
mod model;
#[path = "rolling_scale/rotation.rs"]
mod rotation;
#[path = "rolling_scale/typed.rs"]
mod typed;

use super::{
    large_fixture::{prepare_large, refused, start_large},
    rolling_proof::{ProofCall, ReadGate, proof_owner},
    rolling_support::{Fleet, report},
    *,
};
use model::{Homes, cut};
use sha2::{Digest as _, Sha256};
use std::fs;

const OWNERS: usize = 11;

struct Receipt {
    path: PathBuf,
    head: String,
}

struct Roster<'a> {
    fleet: Fleet<'a>,
    members: Vec<String>,
}

impl Roster<'_> {
    fn capture(
        &self,
        i: usize,
        cli: &mut Command,
        phase: &str,
        generation: u64,
        n: usize,
    ) -> Receipt {
        let output = setup(cli);
        let path = self
            .fleet
            .map
            .with_file_name(format!("wide-{generation}-{phase}-{i}.json"));
        let row = self.fleet.save(i, &output, phase, generation, &path);
        if n > 8 {
            assert_eq!(row["cas_count"], n, "{row}");
            assert!(row.get("cas").is_none(), "{row}");
        } else {
            assert_eq!(row["cas"], serde_json::json!(self.members[..n]));
            assert!(row.get("cas_count").is_none(), "{row}");
        }
        assert_eq!(row, report(&setup(&mut self.fleet.command(i, "status"))));
        let head = row["head_sha256"].as_str().unwrap().to_owned();
        Receipt { path, head }
    }

    fn prepare(
        &self,
        prior: &[Receipt; 2],
        from: usize,
        to: usize,
        generation: u64,
    ) -> [Receipt; 2] {
        let additions = self.members[from..to].join(",");
        let proposals = prior.each_ref().map(|r| &r.path);
        let command = |i| {
            let mut cli = self.fleet.command(i, "prepare");
            cli.args([&prior[0].head, &additions]).args(proposals);
            cli
        };
        let leader = self.capture(0, &mut command(0), "prepared", generation, to);
        let follower = self.capture(1, command(1).arg(&leader.path), "prepared", generation, to);
        assert_eq!(leader.head, follower.head);
        [leader, follower]
    }

    fn activate(&self, i: usize, [a, b]: [&Receipt; 2], generation: u64, n: usize) -> Receipt {
        assert_eq!(a.head, b.head);
        let receipt = self.capture(
            i,
            self.fleet
                .command(i, "activate")
                .arg(&a.head)
                .args([&a.path, &b.path]),
            "active",
            generation,
            n,
        );
        assert_eq!(a.head, receipt.head);
        receipt
    }

    fn reject_prepare(&self, prior: &[Receipt; 2], head: &str, entry: &str) {
        let before = [0, 1].map(|i| fs::read(self.fleet.roots[i].join("head")).unwrap());
        refused(
            self.fleet
                .command(0, "prepare")
                .args([head, entry])
                .args(prior.each_ref().map(|r| &r.path)),
        );
        for (i, bytes) in before.into_iter().enumerate() {
            assert_eq!(fs::read(self.fleet.roots[i].join("head")).unwrap(), bytes);
        }
    }
}

fn witness(label: &str, eligible: impl Fn(usize) -> bool) -> Blob {
    for nonce in 0..65_536 {
        let payload = format!("wide fixture {label} {nonce}");
        let hash = Sha256::digest(payload.as_bytes());
        let bucket = usize::from(u16::from_le_bytes([hash[0], hash[1]]));
        if eligible(bucket) {
            return Blob::new(payload.as_bytes());
        }
    }
    panic!("no bucket witness for {label}");
}

fn bucket(blob: &Blob) -> usize {
    let hash = Sha256::digest(&blob.data);
    usize::from(u16::from_le_bytes([hash[0], hash[1]]))
}

fn contains((primary, fallback): Homes, slot: u16) -> bool {
    primary == slot || fallback == Some(slot)
}

async fn require_miss(client: &Client, key: &api::Digest) {
    assert_eq!(client.action(key).await.unwrap_err().code(), Code::NotFound);
}

fn listener_port(socket: &TcpListener) -> u16 {
    socket.local_addr().unwrap().port()
}

fn start_owner_for(root: &TestRoot, dir: &Path, port: u16, large: bool) -> Service {
    if large {
        start_large(root, dir, port, true, true)
    } else {
        proof_owner(root, dir, port, false)
    }
}

async fn exercise(large: bool) {
    let root = TestRoot::new().unwrap();
    let map = root.path().join("wide.layout");
    let relays = restart_ports::reserve::<OWNERS>().unwrap();
    let upstream = restart_ports::reserve::<OWNERS>().unwrap();
    let [ac_a, ac_b, edge_a, edge_b] = restart_ports::reserve().unwrap();
    let ac_ports = [&ac_a, &ac_b].map(listener_port);
    let edge_ports = [&edge_a, &edge_b].map(listener_port);
    let owner_ports = upstream.each_ref().map(listener_port);
    let dirs =
        std::array::from_fn::<_, OWNERS, _>(|i| root.store(&format!("wide-owner-{i}")).unwrap());
    let ac_dirs = ["ac-a", "ac-b"].map(|name| root.store(name).unwrap());
    let pins = dirs.each_ref().map(|dir| {
        if large {
            prepare_large(dir)
        } else {
            prepare(dir)
        }
    });
    let ac_pins = ac_dirs.each_ref().map(|dir| prepare(dir));
    let members = relays
        .iter()
        .zip(&pins)
        .map(|(s, pin)| format!("{}={pin}", listener_port(s)))
        .collect::<Vec<_>>();
    let mut owners = upstream
        .into_iter()
        .zip(&dirs)
        .map(|(socket, dir)| start_owner_for(&root, dir, restart_ports::release(socket), large))
        .collect::<Vec<_>>();
    let gates = relays
        .into_iter()
        .zip(&owners)
        .map(|(socket, owner)| ReadGate::from_reserved(socket, owner))
        .collect::<Vec<_>>();
    let verb = if large {
        "disposable-large-layout"
    } else {
        "disposable-layout"
    };
    setup(
        command()
            .arg(verb)
            .arg(&map)
            .arg(members[..2].join(","))
            .arg(member_list(ac_ports, &ac_pins)),
    );
    let original_map = fs::read(&map).unwrap();
    let authorities = [ac_a, ac_b]
        .into_iter()
        .zip(&ac_dirs)
        .map(|(socket, dir)| {
            let port = restart_ports::release(socket);
            setup(
                command()
                    .arg("disposable-bind")
                    .arg(&map)
                    .arg(port.to_string())
                    .arg(dir),
            );
            authority(&root, &map, port, dir)
        })
        .collect::<Vec<_>>();
    let spools =
        ["spool-a", "spool-b"].map(|name| root.store(name).unwrap().canonicalize().unwrap());
    let roster = Roster {
        fleet: Fleet::enroll(
            &map,
            ["wide-a", "wide-b"].map(|name| root.path().join(name)),
        ),
        members,
    };
    let start = |i: usize| {
        let mut cmd = roster.fleet.edge_command(i, edge_ports[i]);
        if large {
            cmd.arg("--spool")
                .arg(&spools[i])
                .env("FORGE_LOCAL_VERIFY", "1");
        }
        let service = root
            .start(cmd, START)
            .expect("rolling edge starts on its original port");
        assert_eq!(service.ready.address.port(), edge_ports[i]);
        service
    };
    assert_eq!([edge_a, edge_b].map(restart_ports::release), edge_ports);
    let [a, b] = [0, 1].map(start);
    let [left, right] = [&a, &b].map(Client::new);
    let genesis =
        [0, 1].map(|i| roster.capture(i, &mut roster.fleet.command(i, "status"), "active", 0, 2));
    let before = cut(&[2, 8]);
    let ninth = cut(&[2, 8, 9]);
    let wide = cut(&[2, 8, 9, 11]);
    let virtual_width = cut(&[2, 8, 9, 10]);
    let forgotten = witness("forgotten", |i| {
        before.active[i].0 >= 2 && ninth.active[i].0 == 8
    });
    let forgotten_slot = bucket(&forgotten) % 2;
    let unmoved = witness("unmoved", |i| {
        before.active[i].0 == (i % 2) as u16
            && ninth.active[i] == wide.active[i]
            && wide.active[i].1.is_none()
    });
    let stable_action = action_result(&[&unmoved], None);
    let stable_key = digest(b"wide stable record");
    let stale_action = action_result(&[&forgotten], None);
    let stale_key = digest(b"wide action whose old source falls out");
    let unpublished = digest(b"wide update must not publish across cut");
    left.put(&[&forgotten, &unmoved]).await;
    assert_eq!(
        left.update(&stale_key, &stale_action).await.unwrap(),
        stale_action
    );
    assert_eq!(
        right.update(&stable_key, &stable_action).await.unwrap(),
        stable_action
    );

    let prepared = roster.prepare(&genesis, 2, 8, 1);
    let leader = roster.activate(0, prepared.each_ref(), 1, 8);
    let follower = roster.activate(1, [&leader, &prepared[1]], 1, 8);
    let eight = [leader, follower];
    assert_eq!(right.action(&stale_key).await.unwrap(), stale_action);
    let ninth_entry = &roster.members[8];
    let (endpoint, _) = ninth_entry.split_once('=').unwrap();
    roster.reject_prepare(&eight, &genesis[0].head, ninth_entry);
    roster.reject_prepare(
        &eight,
        &eight[0].head,
        &format!("{endpoint}={}", "a5".repeat(32)),
    );

    let (get_arrival, get_release) = gates[forgotten_slot].arm();
    let (put_arrival, put_release) = gates[forgotten_slot].arm();
    let (query_arrival, query_release) = gates[forgotten_slot].arm();
    let transition = async {
        let (get, put, query) = timeout(RPC, async {
            (
                get_arrival.await.unwrap(),
                put_arrival.await.unwrap(),
                query_arrival.await.unwrap(),
            )
        })
        .await
        .expect("all three proofs reached the still-pinned old fallback");
        assert_eq!(
            [get, put, query]
                .into_iter()
                .filter(|call| *call == ProofCall::Verify)
                .count(),
            usize::from(large)
        );
        let prepared = tokio::task::block_in_place(|| roster.prepare(&eight, 8, 9, 2));
        get_release.send(()).unwrap();
        put_release.send(()).unwrap();
        query_release.send(()).unwrap();
        prepared
    };
    let (get, put, query, prepared) = tokio::join!(
        left.action(&stale_key),
        left.update(&unpublished, &stale_action),
        left.query(&forgotten),
        transition
    );
    left.stream(&forgotten, 0, 0, Code::NotFound).await;
    assert_eq!(
        left.query(&forgotten).await.unwrap_err().code(),
        Code::NotFound
    );
    assert!(
        matches!(&query, Err(e) if e.code()==Code::Unavailable),
        "retired fallback supplied completion: {query:?}"
    );
    let during = witness("prepared writer", |i| ninth.active[i].0 == 8);
    assert_eq!(
        right.upload(&during).await.unwrap(),
        during.data.len() as i64
    );
    let previous = usize::from(ninth.prepared[bucket(&during)].0);
    Client::new(&owners[previous])
        .stream(&during, 0, 0, Code::Ok)
        .await;
    Client::new(&owners[8])
        .stream(&during, 0, 0, Code::NotFound)
        .await;

    let leader = roster.activate(0, prepared.each_ref(), 2, 9);
    let new = witness("mixed new writer", |i| {
        ninth.active[i].0 == 8 && wide.active[i].0 >= 9
    });
    let large_output = if large {
        // The payload is beyond the buffered limit. Make the SHA-256
        // witness once with reusable prefix hashing and a two-byte tail.
        let prefix = vec![0u8; 16 << 20];
        let hash = Sha256::new_with_prefix(&prefix);
        let (tail, _) = (0..=u16::MAX)
            .find_map(|n| {
                let mut sha = hash.clone();
                sha.update(n.to_le_bytes());
                let key = sha.finalize();
                let i = usize::from(u16::from_le_bytes([key[0], key[1]]));
                (ninth.active[i].0 == 8 && contains(wide.active[i], 8)).then_some((n, i))
            })
            .expect("large payload belongs to ninth owner and remains eligible");
        let mut bytes = prefix;
        bytes.extend_from_slice(&tail.to_le_bytes());
        Some(Blob::new(&bytes))
    } else {
        None
    };
    let streamed = large_output.as_ref().unwrap_or(&new);
    assert_eq!(
        left.upload(streamed).await.unwrap(),
        streamed.data.len() as i64
    );
    right.stream(streamed, 0, 0, Code::Ok).await;
    let durable_key = digest(b"wide new record");
    let durable_action = action_result(&[streamed], None);
    assert_eq!(
        left.update(&durable_key, &durable_action).await.unwrap(),
        durable_action
    );
    assert_eq!(right.action(&durable_key).await.unwrap(), durable_action);
    stop(b);
    let b = start(1);
    assert_eq!(
        report(&setup(&mut roster.fleet.command(1, "status")))["phase"],
        "prepared"
    );
    let follower = roster.activate(1, [&leader, &prepared[1]], 2, 9);
    let right = Client::new(&b);
    assert_eq!(
        right.upload(&forgotten).await.unwrap(),
        forgotten.data.len() as i64
    );
    assert_eq!(right.action(&stale_key).await.unwrap(), stale_action);
    let published = right.action(&unpublished).await;
    assert!(
        matches!(&get, Err(e) if e.code() == Code::NotFound)
            && matches!(&put, Err(e) if e.code() == Code::FailedPrecondition)
            && matches!(&published, Err(e) if e.code() == Code::NotFound),
        "unchanged-pin stale proof: GET={get:?}; UPDATE={put:?}; record after refill={published:?}"
    );

    let prepared = roster.prepare(&[leader, follower], 9, 11, 3);
    let leader = roster.activate(0, prepared.each_ref(), 3, 11);
    let follower = roster.activate(1, [&leader, &prepared[1]], 3, 11);
    let skipped = witness("never served width", |i| {
        virtual_width.active[i].0 == 9 && !contains(wide.active[i], 9)
    });
    assert_eq!(
        Client::new(&owners[9]).upload(&skipped).await.unwrap(),
        skipped.data.len() as i64
    );
    Client::new(&owners[9])
        .stream(&skipped, 0, 0, Code::Ok)
        .await;
    let initial = gates.iter().map(ReadGate::calls).collect::<Vec<_>>();
    right.stream(&skipped, 0, 0, Code::NotFound).await;
    let (primary, fallback) = wide.active[bucket(&skipped)];
    for (i, gate) in gates.iter().enumerate() {
        assert_eq!(
            gate.calls() - initial[i],
            usize::from(i == usize::from(primary) || fallback.map(usize::from) == Some(i))
        );
    }
    assert_ne!(fallback, None, "cold miss must exhaust two eligible homes");
    assert_eq!(left.action(&stable_key).await.unwrap(), stable_action);
    stop(a);
    stop(b);
    for service in owners.drain(..) {
        stop(service);
    }
    // The relays retain their original ports and owner channels reconnect
    // to the same explicitly prepared disk identities on the upstream ports.
    let active = [leader, follower];
    rotation::inspect(&roster, &active);
    let mut owners = dirs
        .iter()
        .zip(owner_ports)
        .map(|(dir, port)| start_owner_for(&root, dir, port, large))
        .collect::<Vec<_>>();
    let edges = [0, 1].map(start);
    for (i, edge) in edges.iter().enumerate() {
        let mut cli = roster.fleet.command(i, "verify");
        cli.arg(&active[i].head)
            .args(active.each_ref().map(|r| &r.path));
        assert_eq!(
            report(&setup(&mut cli)),
            report(&fs::read_to_string(&active[i].path).unwrap())
        );
        let client = Client::new(edge);
        assert_eq!(client.action(&stable_key).await.unwrap(), stable_action);
        assert_eq!(client.action(&durable_key).await.unwrap(), durable_action);
        client.stream(streamed, 0, 0, Code::Ok).await;
        client.stream(&skipped, 0, 0, Code::NotFound).await;
        require_miss(&client, &unpublished).await;
    }
    rotation::inventory(&roster, &active[0]);
    rotation::replace(
        &root,
        &roster,
        &active,
        &mut owners,
        &edges,
        &wide,
        &gates,
        large,
    )
    .await;
    assert_eq!(fs::read(&map).unwrap(), original_map);
    if large {
        spools
            .iter()
            .for_each(|path| super::large_fixture::assert_empty(path));
    }
    drop(gates);
    for service in edges.into_iter().chain(owners).chain(authorities) {
        stop(service);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real rolling fleet with eleven dedicated CAS stores"]
async fn rolling_scale_standard() {
    timeout(Duration::from_secs(120), exercise(false))
        .await
        .expect("standard acceptance deadline");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real large rolling fleet with eleven dedicated CAS stores"]
async fn rolling_scale_large() {
    timeout(Duration::from_secs(120), exercise(true))
        .await
        .expect("large acceptance deadline");
}
