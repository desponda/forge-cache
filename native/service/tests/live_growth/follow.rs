//! A real live edge must follow two appends on its existing client transport.
use super::{
    ActionResult, Blob, Channel, Digest, Endpoint, Gate, MIGRATION, Placement, RPC, START, Service,
    TestRoot, WEIGHT, WriteKind, action_at, channel, cli, grow, inspect, owner, read, router, stop,
    write, write_stream,
};
use crate::restart_ports::{release, reserve};
use forge_service::store::Store;
use hyper_util::rt::TokioIo;
use sha2::{Digest as _, Sha256};
use std::{
    fs, io,
    net::SocketAddrV4,
    ops::Range,
    os::unix::process::ExitStatusExt,
    path::{Path, PathBuf},
    time::Duration,
};
use tokio::{net::TcpStream, time::timeout};
use tower::service_fn;

use crate::wire::build::bazel::remote::execution::v2::{
    UpdateActionResultRequest, action_cache_client::ActionCacheClient,
};

const HELD_TRAFFIC: Duration = Duration::from_secs(3);

struct Triple {
    dirs: [PathBuf; 3],
    owners: [Service; 3],
    gate: Option<Gate>,
}

impl Triple {
    async fn start(root: &TestRoot, name: &str, stage: bool) -> Self {
        let dirs = std::array::from_fn(|i| root.store(&format!("{name}-{i}")).unwrap());
        let owners = dirs.each_ref().map(|path| owner(root, path, 0));
        let gate = if stage {
            Some(Gate::start(owners[2].ready.address).await)
        } else {
            None
        };
        Self { dirs, owners, gate }
    }

    fn ports(&self) -> [u16; 3] {
        let mut ports = self
            .owners
            .each_ref()
            .map(|member| member.ready.address.port());
        if let Some(gate) = &self.gate {
            ports[2] = gate.port;
        }
        ports
    }

    async fn check(&self, rows: &[(&Blob, bool)]) {
        for member in &self.owners {
            read(&channel(member.ready.address), rows).await;
        }
    }

    fn check_after_close(self, rows: &[(&Blob, bool)]) {
        self.owners.into_iter().for_each(stop);
        for path in self.dirs {
            let store = Store::open(&path, 16 << 20, 1024, 4096).expect("reopen owner store");
            for &(blob, present) in rows {
                let hash = Sha256::digest(&blob.bytes).into();
                let actual = store.get(hash, blob.bytes.len() as u64).unwrap();
                assert!(
                    actual.as_deref() == present.then_some(blob.bytes.as_slice()),
                    "unexpected persisted object {} in {path:?}",
                    blob.digest.hash
                );
            }
        }
    }
}

fn choose(tag: u8, models: [&Placement; 2], routes: [usize; 2], prefix: Range<u8>) -> Blob {
    for nonce in 0..2048_u32 {
        let mut bytes = vec![tag; 4096];
        bytes[..4].copy_from_slice(&nonce.to_le_bytes());
        let digest = Sha256::digest(&bytes);
        let key: [u8; 32] = digest.into();
        if prefix.contains(&key[0]) && models.map(|model| model.route(&key)) == routes {
            return Blob {
                digest: Digest {
                    hash: format!("{digest:x}"),
                    size_bytes: bytes.len() as i64,
                },
                bytes,
                moves: routes[0] != 0,
            };
        }
    }
    panic!("no fixture digest for tag {tag} and routes {routes:?}");
}

async fn single_connection(address: SocketAddrV4) -> Channel {
    let socket = timeout(RPC, TcpStream::connect(address))
        .await
        .unwrap()
        .unwrap();
    let mut once = Some(socket);
    Endpoint::from_shared(format!("http://{address}"))
        .unwrap()
        .timeout(RPC)
        .connect_timeout(RPC)
        .connect_with_connector(service_fn(move |_| {
            let next = once.take();
            async move {
                next.map(TokioIo::new)
                    .ok_or_else(|| io::Error::other("unexpected client reconnect to live edge"))
            }
        }))
        .await
        .expect("open the live edge HTTP/2 connection")
}

async fn publish_action(
    edge: &Channel,
    name: &[u8],
    moving: &Blob,
    staying: &Blob,
) -> (Digest, ActionResult) {
    let key = Digest {
        hash: format!("{:x}", Sha256::digest(name)),
        size_bytes: name.len() as i64,
    };
    let action = ActionResult {
        stdout_digest: Some(moving.digest.clone()),
        stderr_digest: Some(staying.digest.clone()),
        exit_code: 7,
        ..Default::default()
    };
    let reply = ActionCacheClient::new(edge.clone())
        .update_action_result(UpdateActionResultRequest {
            action_digest: Some(key.clone()),
            action_result: Some(action.clone()),
            digest_function: 1,
            ..Default::default()
        })
        .await
        .expect("publish action through the live edge")
        .into_inner();
    assert_eq!(reply, action);
    (key, action)
}

struct During<'a> {
    edge: &'a Channel,
    source: &'a Triple,
    destination: &'a Triple,
    stay: &'a Blob,
    behind: &'a Blob,
    not_copied: &'a Blob,
    earlier_action: &'a (Digest, ActionResult),
}

async fn append(authority: &Path, generation: u64, during: During<'_>) -> (Digest, ActionResult) {
    let members = authority.join("members.v1");
    let before = fs::read(&members).unwrap();
    let (arrival, release) = during.destination.gate.as_ref().unwrap().arm();
    let mut admin = grow(authority, generation, during.destination.ports());
    let action = timeout(HELD_TRAFFIC, async {
        let kind = tokio::select! {
            exit = admin.wait() => panic!("append exited before holding the copy: {exit:?}"),
            arrival = arrival => arrival.expect("held copy dispatch"),
        };
        assert_eq!(kind, WriteKind::Stream, "the gate must catch the copy");
        during
            .destination
            .check(&[(during.not_copied, false)])
            .await;
        let old_reads = [(during.stay, true), (during.not_copied, true)];
        tokio::join!(
            read(during.edge, &old_reads),
            write_stream(during.edge, during.behind),
            action_at(
                during.edge,
                &during.earlier_action.0,
                &during.earlier_action.1
            ),
        );
        let action = publish_action(
            during.edge,
            &generation.to_le_bytes(),
            during.behind,
            during.stay,
        )
        .await;
        action_at(during.edge, &action.0, &action.1).await;
        let rows = [(during.behind, true)];
        tokio::join!(during.source.check(&rows), during.destination.check(&rows));
        assert_eq!(
            fs::read(&members).unwrap(),
            before,
            "premature membership publication"
        );
        action
    })
    .await
    .expect("edge traffic and bridge writes must finish while the copy is held");
    release.send(()).expect("release the still-held copy");
    timeout(MIGRATION, admin.wait())
        .await
        .expect("append deadline")
        .expect("commit live append");
    action
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_edge_follows_two_appends_on_one_connection_and_reads_without_authority() {
    let root = TestRoot::new().unwrap();
    let authority = root.store("live-edge-authority").unwrap();
    let one = Placement::initial(1).unwrap();
    let two = one.append(WEIGHT).unwrap();
    let three = two.append(WEIGHT).unwrap();
    let place = [&two, &three];
    // The first scan can only copy from group 0. On the second scan every
    // moving key's assigned source is group 1, even where group 0 retains
    // a historical copy. The behind keys sort below that source's entries.
    let seed = [
        choose(1, place, [0, 0], 128..255),
        choose(2, place, [1, 2], 128..255),
        choose(3, place, [1, 1], 128..255),
    ];
    let stay = &seed[0];
    let later_first = seed[1..]
        .iter()
        .max_by(|left, right| left.digest.hash.cmp(&right.digest.hash))
        .unwrap();
    let behind_one = choose(4, place, [1, 2], 32..64);
    let behind_two = choose(5, place, [1, 2], 0..32);
    let between = choose(6, place, [1, 2], 128..255);
    let final_action_output = choose(7, place, [0, 2], 128..255);
    let outage = choose(8, place, [1, 2], 128..255);
    let outage_middle = choose(9, place, [1, 1], 128..255);

    let [authority_port] = reserve::<1>().expect("reserve authority outage port");
    let source = Triple::start(&root, "first", false).await;
    let first = Triple::start(&root, "second", true).await;
    let second = Triple::start(&root, "third", true).await;
    let groups = [source.ports(), first.ports(), second.ports()];
    let mut live = router(&root, &authority, release(authority_port), &groups[..1]);
    let start_edge = || {
        let mut command = cli(&authority, "cluster-live-edge");
        command.arg("0").arg(live.ready.address.port().to_string());
        root.start(command, START).expect("start strict live edge")
    };
    let edge = start_edge();
    let idle_edge = start_edge();
    let client = single_connection(edge.ready.address).await;

    write(&client, &seed).await;
    let seeds: Vec<_> = seed.iter().map(|blob| (blob, true)).collect();
    read(&client, &seeds).await;
    source.check(&seeds).await;
    let initial = publish_action(&client, b"before append", &seed[1], stay).await;
    action_at(&client, &initial.0, &initial.1).await;

    let first_action = append(
        &authority,
        1,
        During {
            edge: &client,
            source: &source,
            destination: &first,
            stay,
            behind: &behind_one,
            not_copied: later_first,
            earlier_action: &initial,
        },
    )
    .await;
    inspect(&authority, 2, &groups[..2], &two).await;
    read(&client, &[(&behind_one, true), (stay, true)]).await;
    action_at(&client, &first_action.0, &first_action.1).await;
    write_stream(&client, &between).await;
    source.check(&[(&between, false)]).await;
    first
        .check(&[
            (&seed[0], false),
            (&seed[1], true),
            (&seed[2], true),
            (&between, true),
        ])
        .await;
    let between_action = publish_action(&client, b"between appends", &between, stay).await;

    let second_action = append(
        &authority,
        2,
        During {
            edge: &client,
            source: &first,
            destination: &second,
            stay,
            behind: &behind_two,
            not_copied: &seed[1],
            earlier_action: &between_action,
        },
    )
    .await;
    inspect(&authority, 3, &groups, &three).await;
    write_stream(&client, &final_action_output).await;
    let final_action =
        publish_action(&client, b"after both appends", &final_action_output, stay).await;
    for (key, action) in [
        &initial,
        &first_action,
        &between_action,
        &second_action,
        &final_action,
    ] {
        action_at(&client, key, action).await;
    }

    // Explicit physical history for all known keys across group 0, 1 and 2.
    // A key first written after a switch must be absent from obsolete groups.
    write_stream(&client, &outage).await;
    write_stream(&client, &outage_middle).await;
    let ledger = [
        (&seed[0], [true, false, false]),
        (&seed[1], [true, true, true]),
        (&seed[2], [true, true, false]),
        (&behind_one, [true, true, true]),
        (&between, [false, true, true]),
        (&behind_two, [false, true, true]),
        (&final_action_output, [false, false, true]),
        (&outage, [false, false, true]),
        (&outage_middle, [false, true, false]),
    ];
    let expected = |group: usize| {
        ledger
            .iter()
            .map(|&(blob, copies)| (blob, copies[group]))
            .collect::<Vec<_>>()
    };
    for (group, triple) in [&source, &first, &second].into_iter().enumerate() {
        triple.check(&expected(group)).await;
    }
    read(
        &client,
        &[
            (&behind_two, true),
            (&between, true),
            (&final_action_output, true),
        ],
    )
    .await;

    let exit = live
        .crash(START)
        .expect("reap the authority while the live edge serves");
    assert_eq!(exit.status.signal(), Some(9), "{exit:?}");
    // This is the first edge read of outage. Its only physical copies are
    // in the last group, and the edge's upstream authority is down.
    read(&client, &[(&outage, true), (stay, true), (&seed[2], true)]).await;

    // The second edge has served no RPCs since starting in generation 1.
    // Both appended groups have exclusive copies in this first batch.
    let idle_client = single_connection(idle_edge.ready.address).await;
    // A second or third caller racing the first refresh cannot rely on
    // the authority either. Use one owner group per RPC to stay below
    // outbound admission while exercising concurrent cold readers.
    let rows = [(&outage, true), (stay, true), (&outage_middle, true)];
    tokio::join!(
        read(&idle_client, &rows[..1]),
        read(&idle_client, &rows[1..2]),
        read(&idle_client, &rows[2..]),
    );
    read(&idle_client, &rows).await;

    drop(idle_client);
    drop(client);
    stop(idle_edge);
    stop(edge);
    for (group, triple) in [source, first, second].into_iter().enumerate() {
        triple.check_after_close(&expected(group));
    }
}
