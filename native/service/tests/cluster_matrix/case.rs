use super::*;
use rpc::{Client, PROBE, Peer, RPC, command, deadline};
use std::process::Output;

const CASE: Duration = Duration::from_secs(65);
const HEAL: Duration = Duration::from_secs(20);
const RETRY: Duration = Duration::from_millis(125);
const RETURNING: [(usize, usize); 3] = [(0, 1), (0, 2), (1, 0)];

struct Denied {
    blob: Blob,
    copies: [Code; 3],
}

struct Boot {
    group: usize,
    slot: usize,
    dir: PathBuf,
    port: u16,
}

async fn boot(root: Arc<TestRoot>, boots: Vec<Boot>, until: Instant) -> Vec<(usize, usize, Peer)> {
    let mut jobs = JoinSet::new();
    for (index, boot) in boots.into_iter().enumerate() {
        let root = Arc::clone(&root);
        jobs.spawn_blocking(move || {
            let peer = Peer::start(&root, &boot.dir, boot.port, None, until);
            (index, (boot.group, boot.slot, peer))
        });
    }
    finish(jobs).await
}

async fn stop(peers: impl IntoIterator<Item = Peer>, expect_kill: bool) -> Result<(), String> {
    let mut jobs = JoinSet::new();
    for (index, peer) in peers.into_iter().enumerate() {
        jobs.spawn_blocking(move || (index, peer.stop(expect_kill)));
    }
    finish(jobs).await.into_iter().collect()
}

async fn read_wave(probes: Vec<(Client, Vec<Blob>)>) -> Vec<rpc::Batch> {
    let mut jobs = JoinSet::new();
    for (index, (client, blobs)) in probes.into_iter().enumerate() {
        jobs.spawn(async move { (index, client.read(&blobs, PROBE).await) });
    }
    finish(jobs).await
}

pub(super) struct Case {
    root: Arc<TestRoot>,
    actions: PathBuf,
    dirs: Vec<[PathBuf; 3]>,
    owners: Vec<[Option<Peer>; 3]>,
    ports: Vec<[u16; 3]>,
    router: Option<Peer>,
    swapped: Vec<Peer>,
    width: usize,
    acks: u8,
    pub until: Instant,
    acknowledged: Vec<Blob>,
    denied: Vec<Denied>,
    debt: Vec<Blob>,
    action: api::ActionResult,
    key: api::Digest,
    stable: Vec<Blob>,
    controls: Vec<usize>,
}

impl Case {
    pub(super) fn new(width: usize, acks: u8) -> Self {
        let until = Instant::now() + CASE;
        let root = Arc::new(TestRoot::new().unwrap());
        let actions = root.store("actions").unwrap();
        let dirs = (0..width)
            .map(|group| {
                std::array::from_fn(|slot| root.store(&format!("owner-{group}-{slot}")).unwrap())
            })
            .collect();
        let stable: Vec<_> = (0..width)
            .map(|group| fixture(width, group, "stable"))
            .collect();
        Self {
            root,
            actions,
            dirs,
            owners: (0..width).map(|_| [None, None, None]).collect(),
            ports: vec![[0; 3]; width],
            router: None,
            swapped: Vec::new(),
            width,
            acks,
            until,
            acknowledged: Vec::new(),
            denied: Vec::new(),
            debt: Vec::new(),
            action: action_for(&stable, 3),
            key: digest(b"forge-matrix-v1 action"),
            stable,
            controls: ((if width == 4 { 2 } else { 1 })..width).collect(),
        }
    }

    fn cluster_items(&self, label: &str) -> Vec<Blob> {
        (0..self.width)
            .map(|group| fixture(self.width, group, label))
            .collect()
    }

    fn degraded(&self) -> bool {
        self.acks == 2
    }

    fn active_controls(&self) -> bool {
        self.width == 4 || self.degraded()
    }

    fn owner(&self, group: usize, member: usize) -> &Peer {
        self.owners[group][member]
            .as_ref()
            .expect("expected eligible owner")
    }

    fn route(&self) -> &Client {
        self.router
            .as_ref()
            .expect("expected running router")
            .client()
    }

    fn boot_list(&self, positions: impl IntoIterator<Item = (usize, usize)>) -> Vec<Boot> {
        positions
            .into_iter()
            .map(|(group, slot)| Boot {
                group,
                slot,
                dir: self.dirs[group][slot].clone(),
                port: self.ports[group][slot],
            })
            .collect()
    }

    fn install(&mut self, arrivals: Vec<(usize, usize, Peer)>) {
        for (group, slot, peer) in arrivals {
            assert!(self.owners[group][slot].is_none());
            self.ports[group][slot] = peer.port();
            self.owners[group][slot] = Some(peer);
        }
    }

    async fn restart(&mut self, slots: impl IntoIterator<Item = (usize, usize)>) {
        let pending = self.boot_list(slots);
        self.install(boot(Arc::clone(&self.root), pending, self.until).await);
    }

    fn attach_router(&mut self, port: u16) {
        assert!(self.router.is_none());
        self.router = Some(Peer::start(
            &self.root,
            &self.actions,
            port,
            Some((&self.ports, self.acks)),
            self.until,
        ));
    }

    async fn crash_owners(&mut self, slots: &[(usize, usize)]) {
        let peers: Vec<_> = slots
            .iter()
            .map(|&(group, slot)| self.owners[group][slot].take().unwrap())
            .collect();
        stop(peers, true).await.unwrap();
    }

    pub(super) async fn cleanup(self) -> Result<(), String> {
        let mut peers: Vec<_> = self.owners.into_iter().flatten().flatten().collect();
        peers.extend(self.router);
        peers.extend(self.swapped);
        stop(peers, false).await
    }

    fn record(&mut self, items: &[Blob]) {
        for item in items {
            assert!(
                !self
                    .acknowledged
                    .iter()
                    .any(|old| old.digest.hash == item.digest.hash)
            );
            self.acknowledged.push(item.clone());
        }
    }

    async fn assert_action(&self) {
        self.route().action(&self.key, &self.action).await;
    }

    async fn publish(&mut self, action: api::ActionResult, status: Code) {
        assert_eq!(self.route().update(&self.key, &action).await, status);
        if status == Code::Ok {
            self.action = action;
        }
        self.assert_action().await;
    }

    async fn rejected_action(&mut self, exit_code: i32) {
        let action = api::ActionResult {
            exit_code,
            ..self.action.clone()
        };
        self.publish(action, Code::Unavailable).await;
    }

    async fn write_ack(&mut self, items: &[Blob]) {
        let batch = mixed(items);
        ok(self.route().write(&batch).await, batch.len());
        self.record(items);
    }

    async fn stable(&self) {
        let request = mixed(&self.stable);
        ok(self.route().read(&request, RPC).await, request.len());
        self.assert_action().await;
    }

    async fn progress(&mut self, label: &str, degraded: bool) -> usize {
        let entries: Vec<_> = self
            .controls
            .iter()
            .map(|&group| fixture(self.width, group, &format!("control/{label}")))
            .collect();
        self.write_ack(&entries).await;
        ok(self.route().read(&entries, RPC).await, entries.len());
        let count = entries.len();
        if degraded {
            self.debt.extend(entries);
        }
        count
    }

    async fn diagnostic(&self, name: &'static str, until: Instant) -> Output {
        let mut command = command();
        command
            .arg(name)
            .arg(&self.actions)
            .current_dir(self.root.path());
        let limit = deadline(until.min(self.until), Duration::from_secs(4));
        tokio::task::spawn_blocking(move || cli_process::output(&mut command, limit, 32 << 10))
            .await
            .unwrap()
            .unwrap_or_else(|error| panic!("{name}: {error}"))
    }

    async fn expect_debt(&self) -> usize {
        let mut bytes = 0;
        let groups: Vec<_> = (0..self.width)
            .map(|group| {
                let items: Vec<_> = self
                    .debt
                    .iter()
                    .filter(|item| item.group == group)
                    .collect();
                let logical_bytes = items.iter().map(|item| item.data.len()).sum::<usize>();
                bytes += logical_bytes;
                json!({"group": group, "entries": items.len(), "logical_bytes": logical_bytes})
            })
            .collect();
        let expected = json!({"version": 1, "generation": "1", "capacity": 65536,
            "entries": self.debt.len(), "logical_bytes": bytes, "groups": groups});
        let until = Instant::now() + Duration::from_secs(6);
        loop {
            let observed = self.diagnostic("repair-status", self.until).await;
            if observed.status.success() {
                assert!(observed.stderr.is_empty(), "{observed:?}");
                assert_eq!(
                    serde_json::from_slice::<Value>(&observed.stdout).unwrap(),
                    expected
                );
                return self.debt.len();
            }
            let reason = std::str::from_utf8(&observed.stderr).unwrap();
            assert!(
                observed.status.code() == Some(1)
                    && observed.stdout.is_empty()
                    && [
                        "repair status busy",
                        "action store busy or unavailable",
                        "cannot contact the live action authority"
                    ]
                    .iter()
                    .any(|message| reason.contains(message)),
                "{observed:?}"
            );
            assert!(Instant::now() < until, "repair status did not become ready");
            sleep(RETRY).await;
        }
    }

    async fn audit_denied(&mut self, items: &[Blob], unreachable: &[(usize, usize)]) {
        for item in items {
            assert!(
                !self
                    .denied
                    .iter()
                    .any(|old| old.blob.digest.hash == item.digest.hash)
            );
            let mut copies = [Code::NotFound; 3];
            for (slot, copy) in copies.iter_mut().enumerate() {
                if unreachable.contains(&(item.group, slot)) {
                    continue;
                }
                let replies = self
                    .owner(item.group, slot)
                    .client()
                    .read(std::slice::from_ref(item), RPC)
                    .await
                    .unwrap();
                assert!(matches!(replies.as_slice(), [Code::Ok | Code::NotFound]));
                *copy = replies[0];
            }
            self.denied.push(Denied {
                blob: item.clone(),
                copies,
            });
        }
    }

    async fn wait_ready(&self, items: &[Blob], until: Instant) {
        loop {
            match self.route().find(items).await {
                Ok(found) => {
                    assert!(found.is_empty());
                    return;
                }
                Err(status) => assert!(
                    matches!(status.code(), Code::Unavailable | Code::DeadlineExceeded)
                        && Instant::now() < until,
                    "restored group did not become ready: {status}"
                ),
            }
            sleep(RETRY).await;
        }
    }

    pub(super) async fn exercise(&mut self, report: &mut Value) {
        let invalid = fixture(self.width, 0, "invalid");
        let mut invalid_wire = invalid.clone();
        invalid_wire.data[0] ^= 1;
        let unseen = fixture(self.width, self.width - 1, "unseen");
        let outage = self.cluster_items("single-outage");
        let double_denied = self.cluster_items("double-outage");
        let swap_denied = fixture(self.width, 0, "swap-denied");
        let ghost = fixture(self.width, 0, "wrong-identity-only");

        report["phase"] = json!("bootstrap");
        for group in 0..self.width {
            for slot in 0..3 {
                self.restart([(group, slot)]).await;
            }
        }
        self.attach_router(0);
        let mut initial = mixed(&self.stable);
        initial.push(invalid_wire);
        let mut codes = vec![Code::Ok; initial.len()];
        *codes.last_mut().unwrap() = Code::InvalidArgument;
        exact(self.route().write(&initial).await, &codes);
        self.record(&self.stable.clone());
        let mut request = mixed(&self.stable);
        request.push(unseen.clone());
        *codes.last_mut().unwrap() = Code::NotFound;
        exact(self.route().read(&request, RPC).await, &codes);
        self.publish(self.action.clone(), Code::Ok).await;
        for group in 0..self.width {
            let expected: Vec<_> = self
                .stable
                .iter()
                .map(|blob| {
                    if blob.group == group {
                        Code::Ok
                    } else {
                        Code::NotFound
                    }
                })
                .collect();
            for slot in 0..3 {
                exact(
                    self.owner(group, slot)
                        .client()
                        .read(&self.stable, RPC)
                        .await,
                    &expected,
                );
            }
        }

        report["phase"] = json!("simultaneous-single-outages");
        let single_offline = [(0, 2), (1, 0)];
        self.crash_owners(&single_offline).await;
        let input = mixed(&outage);
        let single_status = if self.degraded() {
            ok(self.route().write(&input).await, input.len());
            self.record(&outage);
            self.debt.extend(outage[..2].iter().cloned());
            for (group, slots) in [(0, [0, 1]), (1, [1, 2])] {
                for slot in slots {
                    ok(
                        self.owner(group, slot)
                            .client()
                            .read(&outage[group..=group], RPC)
                            .await,
                        1,
                    );
                }
            }
            self.publish(action_for(&outage, 7), Code::Ok).await;
            Code::Ok
        } else {
            unavailable(self.route().write(&input).await);
            self.audit_denied(&outage, &single_offline).await;
            self.publish(action_for(&self.stable, 7), Code::Unavailable)
                .await;
            Code::Unavailable
        };
        report["singleOutages"] = json!({"groups": [0, 1], "mixedWriteCode": single_status as i32,
            "mixedAcknowledged": if self.degraded() { outage.len() } else { 0 }, "actionUpdateCode": single_status as i32});
        self.stable().await;
        if self.active_controls() {
            report["singleOutages"]["controlWrites"] =
                json!(self.progress("single", self.width == 2).await);
        }

        report["phase"] = json!("same-group-double-outage");
        self.crash_owners(&[(0, 1)]).await;
        let double_offline = [(0, 2), (1, 0), (0, 1)];
        unavailable(self.route().write(&mixed(&double_denied)).await);
        self.audit_denied(&double_denied, &double_offline).await;
        unavailable(self.route().find(&self.stable[..2]).await);
        self.rejected_action(9).await;
        self.stable().await;
        if self.degraded() {
            ok(self.route().read(&outage, RPC).await, outage.len());
        }
        report["doubleOutage"] = json!({"group": 0, "writeCode": 14, "presenceCode": 14,
            "actionUpdateCode": 14, "oldActionAvailable": true});
        if self.active_controls() {
            report["doubleOutage"]["controlWrites"] =
                json!(self.progress("double", self.width == 2).await);
        }
        report["doubleOutage"]["repairEntries"] = json!(self.expect_debt().await);

        report["phase"] = json!("swapped-owners");
        self.swap(
            ghost.clone(),
            &outage[0],
            swap_denied,
            &double_offline,
            report,
        )
        .await;

        report["phase"] = json!("automatic-healing");
        let until = Instant::now() + HEAL;
        timeout(HEAL, self.heal(&ghost, until, report))
            .await
            .expect("automatic healing exceeded 20 seconds");

        report["phase"] = json!("final-owner-audit");
        self.final_audit(invalid, unseen, report).await;
        report["phase"] = json!("complete");
    }

    async fn swap(
        &mut self,
        ghost: Blob,
        outage: &Blob,
        denied: Blob,
        offline: &[(usize, usize)],
        report: &mut Value,
    ) {
        let mut starts = self.boot_list([(0, 1), (0, 2)]);
        starts[0].port = self.ports[0][2];
        starts[1].port = self.ports[0][1];
        self.swapped = boot(Arc::clone(&self.root), starts, self.until)
            .await
            .into_iter()
            .map(|(_, _, peer)| peer)
            .collect();
        let writes = std::slice::from_ref(&ghost);
        ok(self.swapped[0].client().write(writes).await, 1);
        ok(self.swapped[0].client().read(writes, RPC).await, 1);
        let health = self.diagnostic("cluster-health", self.until).await;
        assert_eq!(health.status.code(), Some(1), "{health:?}");
        let row: Value = serde_json::from_slice(&health.stdout).unwrap();
        assert_eq!(row["generation"], 1);
        let observed: Vec<_> = row["groups"][0]["owners"]
            .as_array()
            .unwrap()
            .iter()
            .map(|owner| json!({"port": owner["port"], "status": owner["status"]}))
            .collect();
        let statuses = ["ok", "identity_mismatch", "identity_mismatch"];
        assert_eq!(
            observed,
            self.ports[0]
                .iter()
                .zip(statuses)
                .map(|(&port, status)| { json!({"port": port, "status": status}) })
                .collect::<Vec<_>>()
        );

        let old = self.router.take().unwrap();
        let port = old.port();
        old.stop(true).unwrap();
        self.attach_router(port);
        let codes = self
            .route()
            .read(&[ghost, self.stable[1].clone()], RPC)
            .await
            .unwrap();
        assert!(matches!(
            codes.as_slice(),
            [Code::NotFound | Code::Unavailable, Code::Ok]
        ));
        let refused = unavailable(self.route().write(std::slice::from_ref(&denied)).await);
        assert_eq!(refused.message(), "wrong storage member");
        for (slot, peer) in self.swapped.iter().enumerate() {
            exact(
                peer.client()
                    .read(&[self.stable[0].clone(), denied.clone()], RPC)
                    .await,
                &[Code::Ok, Code::NotFound],
            );
            if self.degraded() {
                exact(
                    peer.client().read(std::slice::from_ref(outage), RPC).await,
                    &[if slot == 0 { Code::Ok } else { Code::NotFound }],
                );
            }
        }
        self.audit_denied(&[denied], offline).await;
        self.rejected_action(11).await;
        report["swappedOwners"] = json!({
            "group": 0, "members": [1, 2], "routerGhostCode": codes[0] as i32,
            "writeCode": 14, "actionUpdateCode": 14, "targetedWritesOnSwappedOwners": 0,
            "pinnedStatuses": statuses, "refusalDetails": refused.message(),
        });
        if self.active_controls() {
            report["swappedOwners"]["controlWrites"] =
                json!(self.progress("swapped", self.width == 2).await);
        }
        report["swappedOwners"]["repairEntries"] = json!(self.expect_debt().await);
        stop(std::mem::take(&mut self.swapped), true).await.unwrap();
    }

    async fn heal(&mut self, ghost: &Blob, until: Instant, report: &mut Value) {
        if self.width == 2 {
            self.restart([(1, 0)]).await;
            self.wait_ready(&self.stable[1..2], until).await;
        }
        let frozen = self.acknowledged.clone();
        let starts = self.boot_list(
            RETURNING
                .into_iter()
                .filter(|&(group, _)| self.width == 4 || group == 0),
        );
        let root = Arc::clone(&self.root);
        let deadline = self.until;
        let (mut writes, arrivals) = tokio::join!(
            self.progress("restart", false),
            boot(root, starts, deadline)
        );
        self.install(arrivals);
        report["healing"] = json!({"returningOwners": RETURNING.len(), "controlGroups": self.controls,
            "controlWrites": writes, "probeRounds": 0, "outageCopiesRequired": if self.degraded() { 2 } else { 0 }});
        let mut converged = false;
        for round in 0..96 {
            let probes = RETURNING
                .iter()
                .map(|&(group, slot)| {
                    let expected = frozen
                        .iter()
                        .filter(|blob| blob.group == group)
                        .cloned()
                        .collect();
                    (self.owner(group, slot).client().clone(), expected)
                })
                .collect();
            let label = format!("heal-{round}");
            let (added, readings) = tokio::join!(self.progress(&label, false), read_wave(probes));
            assert!(
                Instant::now() <= until,
                "returning owners exceeded their recovery budget"
            );
            writes += added;
            report["healing"]["controlWrites"] = json!(writes);
            report["healing"]["probeRounds"] = json!(round + 1);
            // Evaluate every reply so a missing copy cannot hide an invalid sibling.
            if readings
                .into_iter()
                .map(probe_missing)
                .fold(false, |left, right| left | right)
            {
                sleep(RETRY).await;
            } else {
                converged = true;
                break;
            }
        }
        assert!(converged, "returning owners did not converge");
        self.stable().await;
        ok(self.route().read(std::slice::from_ref(ghost), RPC).await, 1);
        self.wait_ready(&self.stable, until).await;
        let restored = self.cluster_items("restored");
        self.write_ack(&restored).await;
        loop {
            let probes = self
                .owners
                .iter()
                .zip(&restored)
                .flat_map(|(members, blob)| {
                    members
                        .iter()
                        .map(|peer| (peer.as_ref().unwrap().client().clone(), vec![blob.clone()]))
                })
                .collect();
            let readings = read_wave(probes).await;
            assert!(
                Instant::now() < until,
                "post-recovery mixed batch did not reach all owners"
            );
            if !readings
                .into_iter()
                .map(probe_missing)
                .fold(false, |left, right| left | right)
            {
                break;
            }
            sleep(RETRY).await;
        }
        report["healing"]["restoredMixedWrites"] = json!(restored.len());
    }

    async fn final_audit(&self, invalid: Blob, unseen: Blob, report: &mut Value) {
        let mut entries = self.acknowledged.clone();
        entries.extend([invalid, unseen]);
        let rejected: Vec<_> = self.denied.iter().map(|item| item.blob.clone()).collect();
        let (mut copies, mut absences, mut denied_copies, mut denied_absences) = (0, 0, 0, 0);
        report["verifiedCopies"] = json!(0);
        report["verifiedAbsences"] = json!(0);
        report["deniedAudit"] = json!({"digests": rejected.len(), "copies": 0, "absences": 0});
        for group in 0..self.width {
            for slot in 0..3 {
                let owner = self.owner(group, slot).client();
                for (index, chunk) in entries.chunks(32).enumerate() {
                    let expected: Vec<_> = chunk
                        .iter()
                        .enumerate()
                        .map(|(row, item)| {
                            if item.group == group && index * 32 + row < self.acknowledged.len() {
                                Code::Ok
                            } else {
                                Code::NotFound
                            }
                        })
                        .collect();
                    exact(owner.read(chunk, RPC).await, &expected);
                    copies += expected.iter().filter(|&&code| code == Code::Ok).count();
                    absences += expected
                        .iter()
                        .filter(|&&code| code == Code::NotFound)
                        .count();
                    report["verifiedCopies"] = json!(copies);
                    report["verifiedAbsences"] = json!(absences);
                }
                let expected: Vec<_> = self
                    .denied
                    .iter()
                    .map(|item| {
                        if item.blob.group == group {
                            item.copies[slot]
                        } else {
                            Code::NotFound
                        }
                    })
                    .collect();
                exact(owner.read(&rejected, RPC).await, &expected);
                denied_copies += expected.iter().filter(|&&code| code == Code::Ok).count();
                denied_absences += expected
                    .iter()
                    .filter(|&&code| code == Code::NotFound)
                    .count();
                report["deniedAudit"]["copies"] = json!(denied_copies);
                report["deniedAudit"]["absences"] = json!(denied_absences);
            }
        }
        assert_eq!(copies, 3 * self.acknowledged.len());
        report["acknowledgedDigests"] = json!(self.acknowledged.len());
    }
}
