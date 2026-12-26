//! Independent full-sort placement and union ledger for live estimate-growth.

use super::{
    EXIT, START, process,
    replacement::{Preflight, refusal},
    rpc::{Blob, Client},
    support::{Service, TestRoot},
};
use serde_json::{Value, json};
use std::{
    collections::BTreeSet,
    fs::File,
    io::Read,
    net::{Ipv4Addr, TcpListener},
    os::unix::process::ExitStatusExt,
    path::{Path, PathBuf},
    process::{Command, Output},
    time::Duration,
};

const MEMBERS: &str = "members.v1";
const ROW_LIMIT: usize = 128;
const MASKS: [u8; 4] = [0b110, 0b001, 0b011, 0b101];

fn rank(mut key: u64) -> u64 {
    key = key.wrapping_add(0x9e3779b97f4a7c15);
    key = (key ^ key >> 30).wrapping_mul(0xbf58476d1ce4e5b9);
    key = (key ^ key >> 27).wrapping_mul(0x94d049bb133111eb);
    key ^ key >> 31
}

fn append(previous: &[u8], kept: &[usize]) -> Vec<u8> {
    // This fixture uses exact slot ratios (half each time), so no balancing
    // or rounding logic is needed. Sort all buckets rather than reuse the
    // production selector, and retain the lowest-ranked quota of each group.
    let incoming = kept.len() as u8;
    let salt = (u64::from(incoming) + 1) << 32;
    let mut next = previous.to_vec();
    for (group, &keep) in kept.iter().enumerate() {
        let mut candidates: Vec<_> = previous
            .iter()
            .enumerate()
            .filter_map(|(id, &owner)| (usize::from(owner) == group).then_some(id))
            .collect();
        candidates.sort_unstable_by_key(|&id| rank(salt + id as u64));
        for id in candidates.into_iter().skip(keep) {
            next[id] = incoming;
        }
    }
    next
}

fn bucket(item: &Blob) -> usize {
    let hash = &item.digest.hash;
    let prefix = [
        u8::from_str_radix(&hash[..2], 16).unwrap(),
        u8::from_str_radix(&hash[2..4], 16).unwrap(),
    ];
    usize::from(u16::from_le_bytes(prefix))
}

fn sorted<'a>(items: &[&'a Blob]) -> Vec<&'a Blob> {
    let mut items = items.to_vec();
    items.sort_unstable_by(|left, right| left.digest.hash.cmp(&right.digest.hash));
    items
}

fn seeded(slot: usize, index: usize) -> bool {
    MASKS[index % MASKS.len()] & (1 << slot) != 0
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
struct Volume {
    count: usize,
    bytes: usize,
}

impl Volume {
    fn add(&mut self, item: &Blob) {
        self.count += 1;
        self.bytes += item.bytes.len();
    }

    fn json(self) -> Value {
        json!({"rows":self.count,"logical_bytes":self.bytes})
    }
}

fn cmd(root: &TestRoot) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    command.env_clear().current_dir(root.path());
    command
}

async fn run(mut cmd: Command) -> Output {
    let description = format!("{cmd:?}");
    tokio::task::spawn_blocking(move || process::output(&mut cmd, Duration::from_secs(20), 8192))
        .await
        .unwrap()
        .unwrap_or_else(|error| panic!("{description}: {error}"))
}

fn success(output: Output) -> String {
    assert_eq!(output.status.code(), Some(0), "{output:?}");
    String::from_utf8(output.stdout).unwrap()
}

fn refuse(output: Output, invalid_cursor: bool) {
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    assert!(output.stdout.is_empty(), "{output:?}");
    if invalid_cursor {
        assert!(
            String::from_utf8_lossy(&output.stderr).contains("invalid estimate cursor"),
            "{output:?}"
        );
    }
}

fn estimate(
    root: &TestRoot,
    dir: &Path,
    weight: u16,
    group: usize,
    limit: usize,
    cursor: &str,
) -> Command {
    let mut command = cmd(root);
    command.arg("estimate-growth").arg(dir).args([
        &weight.to_string(),
        &group.to_string(),
        &limit.to_string(),
        cursor,
    ]);
    command
}

fn owner(root: &TestRoot, dir: &Path, port: u16, inventory: bool) -> Service {
    let mut command = root.owner(dir, port);
    if inventory {
        command.env("FORGE_PREFILL_SOURCE", "1");
    }
    let service = root.start(command, START).unwrap();
    assert!(service.ready.inventory.is_none());
    if port != 0 {
        assert_eq!(service.ready.address.port(), port);
    }
    service
}

fn router(root: &TestRoot, dir: &Path, port: u16, groups: &[[u16; 3]]) -> Service {
    let service = root.start(root.router(dir, port, groups), START).unwrap();
    assert!(service.ready.inventory.is_none());
    if port != 0 {
        assert_eq!(service.ready.address.port(), port);
    }
    service
}

fn crash(mut service: Service) {
    assert_eq!(service.crash(EXIT).unwrap().status.signal(), Some(9));
}

fn members(actions: &Path) -> Vec<u8> {
    let mut bytes = Vec::new();
    File::open(actions.join(MEMBERS))
        .unwrap()
        .take((1 << 20) + 1)
        .read_to_end(&mut bytes)
        .unwrap();
    assert!(bytes.len() <= 1 << 20);
    bytes
}

async fn seed_owner(service: &Service, items: &[&Blob], slot: usize) {
    let client = Client::connect(service).await.unwrap();
    let items: Vec<_> = items
        .iter()
        .copied()
        .enumerate()
        .filter_map(|(index, blob)| seeded(slot, index).then_some(blob))
        .collect();
    for batch in items.chunks(32) {
        client.put(batch).await.unwrap();
    }
}

async fn verify(service: &Service, items: &[&Blob], present: impl Fn(usize, &Blob) -> bool) {
    let client = Client::connect(service).await.unwrap();
    for (page, items) in items.chunks(32).enumerate() {
        let (hits, misses): (Vec<_>, Vec<_>) = items
            .iter()
            .copied()
            .enumerate()
            .partition(|(index, blob)| present(page * 32 + index, blob));
        let hits: Vec<_> = hits.into_iter().map(|(_, item)| item).collect();
        let misses: Vec<_> = misses.into_iter().map(|(_, item)| item).collect();
        client.read(&hits, &misses).await.unwrap();
    }
}

#[derive(Clone, Copy)]
struct Placement<'a> {
    generation: u64,
    weight: u16,
    group: usize,
    current: &'a [u8],
    proposed: &'a [u8],
}

impl Placement<'_> {
    fn moving(self, item: &Blob) -> bool {
        let id = bucket(item);
        usize::from(self.current[id]) == self.group && usize::from(self.proposed[id]) != self.group
    }

    fn volume(self, items: &[&Blob]) -> Volume {
        let mut total = Volume::default();
        for item in items {
            if self.moving(item) {
                total.add(item);
            }
        }
        total
    }

    async fn page(self, root: &TestRoot, dir: &Path, limit: usize, after: &str) -> Value {
        let output = run(estimate(root, dir, self.weight, self.group, limit, after)).await;
        serde_json::from_str(&success(output)).unwrap()
    }

    fn compare(self, page: &Value, rows: &[&Blob]) -> Volume {
        let mut current = Volume::default();
        let mut moving = Volume::default();
        let mut retained = Volume::default();
        for item in rows {
            if usize::from(self.current[bucket(item)]) == self.group {
                current.add(item);
                if self.moving(item) {
                    moving.add(item);
                } else {
                    retained.add(item);
                }
            }
        }
        let cursor = page["next_cursor"].as_str().expect("estimate next_cursor");
        if cursor != "done" {
            let (scope, digest) = cursor.split_once(':').expect("scoped estimate cursor");
            assert_eq!(scope.len(), 64);
            assert!(
                scope
                    .bytes()
                    .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
            );
            assert_eq!(
                digest,
                rows.last().expect("paging must advance").digest.hash
            );
        }
        assert_eq!(
            page,
            &json!({
                "version":1, "inventory":"live", "generation":self.generation,
                "weight":self.weight, "group":self.group, "scanned_rows":rows.len(),
                "historical_rows":rows.len() - current.count,
                "current":current.json(), "moving":moving.json(), "retained":retained.json(),
                "destination_copies":3, "three_copy_logical_bytes":moving.bytes * 3,
                "next_cursor":cursor,
            })
        );
        moving
    }

    async fn walk(
        self,
        root: &TestRoot,
        dir: &Path,
        items: &[&Blob],
        limit: usize,
    ) -> (Value, Volume) {
        let items = sorted(items);
        let mut after = "start".to_owned();
        let mut offset = 0;
        let mut total = Volume::default();
        let mut first = None;
        for _ in 0..=items.len() {
            let page = self.page(root, dir, limit, &after).await;
            let scanned = page["scanned_rows"].as_u64().unwrap() as usize;
            assert!(
                scanned <= limit && scanned <= items.len() - offset,
                "{page}"
            );
            let moved = self.compare(&page, &items[offset..offset + scanned]);
            total.count += moved.count;
            total.bytes += moved.bytes;
            offset += scanned;
            let next = page["next_cursor"].as_str().unwrap().to_owned();
            first.get_or_insert(page);
            if next == "done" {
                assert_eq!(offset, items.len());
                assert_eq!(total, self.volume(&items));
                return (first.unwrap(), total);
            }
            assert!(scanned != 0 && offset < items.len());
            assert_ne!(next, after);
            after = next;
        }
        panic!("estimate did not complete the bounded walk");
    }
}

#[tokio::test]
async fn live_union_estimate_matches_stopped_growth_and_historical_paging() {
    let initial: Vec<_> = (0..=u16::MAX).map(|bucket| (bucket % 2) as u8).collect();
    let grown = append(&initial, &[16384, 16384]);
    let proposed = append(&grown, &[8192, 8192, 16384]);
    let seed: Vec<_> = (0..512)
        .map(|i| Blob::new(format!("growth-estimate-v1/{i}/{}", "x".repeat(i % 193)).into_bytes()))
        .collect();
    let old_groups = [(0, 180), (1, 22)].map(|(group, count)| {
        seed.iter()
            .filter(|blob| initial[bucket(blob)] == group)
            .take(count)
            .collect::<Vec<_>>()
    });
    assert_eq!(old_groups.each_ref().map(Vec::len), [180, 22]);
    let all: Vec<_> = old_groups.iter().flatten().copied().collect();
    assert_eq!(
        all.iter()
            .map(|item| &item.digest.hash)
            .collect::<BTreeSet<_>>()
            .len(),
        all.len()
    );

    let root = TestRoot::new().unwrap();
    let old_dirs: Vec<PathBuf> = (0..6)
        .map(|i| root.store(&format!("owner{i}")).unwrap())
        .collect();
    let actions = root.store("actions").unwrap();
    let mut owners: Vec<_> = old_dirs
        .iter()
        .map(|dir| Some(owner(&root, dir, 0, true)))
        .collect();
    let ports: Vec<_> = owners
        .iter()
        .map(|service| service.as_ref().unwrap().ready.address.port())
        .collect();
    let groups = [
        [ports[0], ports[1], ports[2]],
        [ports[3], ports[4], ports[5]],
    ];
    let open = router(&root, &actions, 0, &groups);
    let router_port = open.ready.address.port();
    let left = Placement {
        generation: 1,
        weight: 2,
        group: 0,
        current: &initial,
        proposed: &grown,
    };
    let right = Placement { group: 1, ..left };
    right.walk(&root, &actions, &[], ROW_LIMIT).await;

    for (i, service) in owners.iter().enumerate() {
        seed_owner(service.as_ref().unwrap(), &old_groups[i / 3], i % 3).await;
    }
    let original = members(&actions);
    let ((first, moved_left), (_, moved_right)) = tokio::join!(
        left.walk(&root, &actions, &old_groups[0], ROW_LIMIT),
        right.walk(&root, &actions, &old_groups[1], 13),
    );
    assert_eq!(
        moved_left,
        Volume {
            count: 95,
            bytes: 11380
        }
    );
    assert_eq!(
        moved_right,
        Volume {
            count: 7,
            bytes: 276
        }
    );
    assert_eq!(first["scanned_rows"], 128);
    let cursor = first["next_cursor"].as_str().unwrap();
    let sorted_left = sorted(&old_groups[0]);
    left.compare(
        &left.page(&root, &actions, 1, cursor).await,
        &sorted_left[128..129],
    );

    let flipped = if cursor.starts_with('0') { "1" } else { "0" };
    let corrupted = format!("{flipped}{}", &cursor[1..]);
    for (weight, group, token) in [(2, 0, corrupted.as_str()), (1, 0, cursor), (2, 1, cursor)] {
        refuse(
            run(estimate(&root, &actions, weight, group, ROW_LIMIT, token)).await,
            true,
        );
    }
    for (weight, group, limit) in [
        (0, 0, 128),
        (257, 0, 128),
        (2, 2, 128),
        (2, 0, 0),
        (2, 0, 129),
    ] {
        refuse(
            run(estimate(&root, &actions, weight, group, limit, "start")).await,
            false,
        );
    }
    let reordered_dir = root.store("reordered").unwrap();
    let mut reversed = groups;
    reversed[0].reverse();
    let reordered = router(&root, &reordered_dir, 0, &reversed);
    refuse(
        run(estimate(&root, &reordered_dir, 2, 0, ROW_LIMIT, cursor)).await,
        true,
    );
    crash(reordered);

    crash(owners[0].take().unwrap());
    let continue_left = || estimate(&root, &actions, 2, 0, ROW_LIMIT, cursor);
    refuse(run(continue_left()).await, false);
    let substitute_dir = root.store("substitute").unwrap();
    let substitute = owner(&root, &substitute_dir, ports[0], true);
    refuse(run(continue_left()).await, false);
    crash(substitute);
    let without_inventory = owner(&root, &old_dirs[0], ports[0], false);
    refuse(run(continue_left()).await, false);
    crash(without_inventory);
    owners[0] = Some(owner(&root, &old_dirs[0], ports[0], true));
    let retry = left.page(&root, &actions, ROW_LIMIT, cursor).await;
    left.compare(&retry, &sorted_left[128..]);
    assert_eq!(retry["next_cursor"], "done");
    // Reserve the new triple while the old roster still owns every
    // endpoint. Binding port zero after shutdown can reuse a saved port.
    let reservations: [_; 3] =
        std::array::from_fn(|_| TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap());
    let new_ports = reservations
        .each_ref()
        .map(|listener| listener.local_addr().unwrap().port());
    let [a, b, c] = new_ports;
    for (i, service) in owners.into_iter().enumerate() {
        let service = service.unwrap();
        verify(&service, &old_groups[i / 3], |index, _| {
            seeded(i % 3, index)
        })
        .await;
        crash(service);
    }
    assert_eq!(members(&actions), original);
    crash(open);

    let targets: [_; 3] = std::array::from_fn(|i| root.store(&format!("target{i}")).unwrap());
    let grow = |first: u16| {
        let mut command = cmd(&root);
        command
            .arg("grow")
            .arg(&actions)
            .args(["2", &format!("{first},{b},{c}")])
            .args(&old_dirs)
            .args(&targets);
        command
    };
    // Reproduce the collision deterministically. The original roster
    // and the empty target directories must still permit a valid retry.
    let duplicate = run(grow(ports[0])).await;
    assert!(String::from_utf8_lossy(&duplicate.stderr).contains("replica ports must be distinct"));
    refuse(duplicate, false);
    assert_eq!(members(&actions), original);
    let output = success(run(grow(a)).await);
    let fields: Vec<_> = output.split_whitespace().collect();
    let moved_count = moved_left.count + moved_right.count;
    let moved_bytes = moved_left.bytes + moved_right.bytes;
    assert_eq!(fields.len(), 6, "{output}");
    assert_eq!(fields[0], "generation=2", "{output}");
    assert!(
        fields[1]
            .strip_prefix("scanned_entries=")
            .unwrap()
            .parse::<usize>()
            .unwrap()
            >= all.len()
    );
    assert_eq!(
        fields[2..],
        [
            format!("moved_objects={moved_count}"),
            format!("logical_bytes={moved_bytes}"),
            "copies=3".to_owned(),
            format!("caught_up={moved_count}"),
        ]
    );
    // Scope rejection must succeed before any owner has come back online.
    refuse(run(continue_left()).await, true);

    let _old: Vec<_> = old_dirs
        .iter()
        .zip(&ports)
        .map(|(dir, &port)| owner(&root, dir, port, true))
        .collect();
    let added: Vec<_> = targets
        .iter()
        .zip(new_ports)
        .zip(reservations)
        .map(|((dir, port), reservation)| {
            drop(reservation);
            owner(&root, dir, port, true)
        })
        .collect();
    let expanded = router(
        &root,
        &actions,
        router_port,
        &[groups[0], groups[1], new_ports],
    );
    // The generation-1 request must fail even against the same authority
    // port after the generation-2 layout has been durably published.
    refusal(
        Preflight::new(&root, &actions, router_port, ports[0])
            .run(1, ROW_LIMIT, "start")
            .await,
        Some("generation changed"),
    );
    let moved = |item: &Blob| grown[bucket(item)] == 2;
    for service in &added {
        verify(service, &all, |_, item| moved(item)).await;
    }
    verify(&expanded, &all, |_, _| true).await;

    let historic = Placement {
        generation: 2,
        weight: 4,
        group: 0,
        current: &grown,
        proposed: &proposed,
    };
    historic.walk(&root, &actions, &old_groups[0], 47).await;
    let first_historical = sorted_left.iter().position(|item| moved(item)).unwrap();
    assert_eq!(first_historical, 3);
    let before = historic
        .page(&root, &actions, first_historical, "start")
        .await;
    let row = historic
        .page(&root, &actions, 1, before["next_cursor"].as_str().unwrap())
        .await;
    historic.compare(&row, &sorted_left[first_historical..first_historical + 1]);
    assert_eq!(row["historical_rows"], 1);
    let next = row["next_cursor"].as_str().unwrap();
    assert_ne!(next, "done");
    historic.compare(
        &historic.page(&root, &actions, 1, next).await,
        &sorted_left[first_historical + 1..first_historical + 2],
    );
    let incoming = all
        .iter()
        .copied()
        .filter(|item| moved(item))
        .collect::<Vec<_>>();
    Placement {
        group: 2,
        ..historic
    }
    .walk(&root, &actions, &incoming, ROW_LIMIT)
    .await;
    println!(
        "verified live estimate, stopped growth of {moved_count} objects ({moved_bytes} logical bytes), and stale cursor refusal"
    );
}
