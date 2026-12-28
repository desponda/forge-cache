use super::*;
use expand::enrollment::{
    Link,
    core::{Counts, Epoch, Error, Executor, Mapping, Owner, Pod, Scope, Snapshot, Step},
    discovery::{self, Binding, Capture, ScaleIntent, StoreMount, Trust},
    parse_digest, parse_member,
};

// The process fixture owns these synthetic API bodies and the loopback
// routes. Modify only synthetic identity/count fields to bind the real pins.
fn observation(
    mapping: &Mapping,
    rows: &[Owner],
    actions: &[(u16, [u8; 32])],
    sequence: u64,
) -> Snapshot {
    let bindings = rows
        .iter()
        .map(|owner| (owner.uid, [*owner; 3]))
        .collect::<Vec<_>>();
    observed_snapshot(mapping, rows, &bindings, actions, sequence)
}

pub(super) fn observed_snapshot(
    mapping: &Mapping,
    rows: &[Owner],
    proofs: &[([u8; 16], [Owner; 3])],
    actions: &[(u16, [u8; 32])],
    sequence: u64,
) -> Snapshot {
    try_observed_snapshot(mapping, rows, proofs, actions, sequence).unwrap()
}

pub(super) fn try_observed_snapshot(
    mapping: &Mapping,
    rows: &[Owner],
    proofs: &[([u8; 16], [Owner; 3])],
    actions: &[(u16, [u8; 32])],
    sequence: u64,
) -> Result<Snapshot, Error> {
    assert_eq!(rows.len(), proofs.len());
    type Value = serde_json::Value;
    use serde_json::json;
    let uuid = |id: &[u8; 16]| {
        let text = id
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect::<Vec<_>>()
            .concat();
        format!(
            "{}-{}-{}-{}-{}",
            &text[..8],
            &text[8..12],
            &text[12..16],
            &text[16..20],
            &text[20..]
        )
    };
    let dep = uuid(&mapping.scope.deployment);
    let rs = uuid(&mapping.scope.replica_set);
    let desired = rows.len();
    let generation = if desired == mapping.enrolled.len() {
        1
    } else {
        2
    };
    let mut deployment: Value = serde_json::from_slice(include_bytes!(
        "../../../examples/rolling-expand/enrollment/review-data/settled-scale.a.deployment.json"
    ))
    .unwrap();
    let mut sets: Value = serde_json::from_slice(include_bytes!(
        "../../../examples/rolling-expand/enrollment/review-data/settled-scale.a.replicasets.json"
    ))
    .unwrap();
    let mut pods: Value = serde_json::from_slice(include_bytes!(
        "../../../examples/rolling-expand/enrollment/review-data/settled-scale.a.pods.json"
    ))
    .unwrap();
    deployment["metadata"]["uid"] = json!(dep);
    deployment["metadata"]["generation"] = json!(generation);
    deployment["status"]["observedGeneration"] = json!(generation);
    sets["items"][0]["metadata"]["generation"] = json!(generation + 3);
    sets["items"][0]["status"]["observedGeneration"] = json!(generation + 3);
    deployment["spec"]["replicas"] = json!(desired);
    sets["items"][0]["metadata"]["uid"] = json!(rs);
    sets["items"][0]["metadata"]["ownerReferences"][0]["uid"] = json!(dep);
    sets["items"][0]["spec"]["replicas"] = json!(desired);
    for status in [&mut deployment["status"], &mut sets["items"][0]["status"]] {
        for key in ["replicas", "readyReplicas", "availableReplicas"] {
            status[key] = json!(desired);
        }
    }
    deployment["status"]["updatedReplicas"] = json!(desired);
    sets["items"][0]["status"]["fullyLabeledReplicas"] = json!(desired);
    let items = pods["items"].as_array_mut().unwrap();
    items.truncate(desired);
    for (pod, owner) in items.iter_mut().zip(rows) {
        pod["metadata"]["uid"] = json!(uuid(&owner.uid));
        pod["metadata"]["ownerReferences"][0]["uid"] = json!(rs);
    }
    let bindings: Vec<_> = pods["items"]
        .as_array()
        .unwrap()
        .iter()
        .zip(rows.iter().zip(proofs))
        .map(|(pod, (&owner, &(disk, witnesses)))| Binding {
            pod_name: pod["metadata"]["name"].as_str().unwrap(),
            owner,
            disk,
            volume: "cache",
            store_path: "/data/store",
            witnesses,
        })
        .collect();
    let deployment = serde_json::to_vec(&deployment).unwrap();
    let sets = serde_json::to_vec(&sets).unwrap();
    let mut readback = pods.clone();
    readback["items"].as_array_mut().unwrap().reverse();
    readback["metadata"]["resourceVersion"] = json!("different");
    let pods = serde_json::to_vec(&pods).unwrap();
    let readback = serde_json::to_vec(&readback).unwrap();
    let first = Capture {
        deployment: &deployment,
        replica_sets: &sets,
        pods: &pods,
    };
    let second = Capture {
        pods: &readback,
        ..first
    };
    let selector = [("app.kubernetes.io/name".into(), "kiln-storage".into())].into();
    let trust = Trust {
        mapping,
        sequence,
        observation_floor: mapping.observation,
        intent: ScaleIntent {
            namespace: "kiln-review",
            deployment: "kiln-storage",
            deployment_uid: mapping.scope.deployment,
            selector: &selector,
            generation,
            desired,
        },
        store: StoreMount {
            container: "cache",
            volume: "cache",
            mount_path: "/data",
            store_path: "/data/store",
        },
        bindings: &bindings,
        actions,
        reserved_aliases: &[],
        retired_pins: &[],
    };
    discovery::project_observation(first, second, &trust)
}

pub(super) struct Controller {
    link: Link,
    snapshot: Snapshot,
    writer: Executor,
    pub(super) journal: std::path::PathBuf,
}

impl Controller {
    pub(super) fn start(
        root: &TestRoot,
        fleet: &Fleet<'_>,
        genesis: &[serde_json::Value; 2],
        members: &[String],
        action_members: &str,
    ) -> Self {
        let read =
            |row: &serde_json::Value, key: &str| parse_digest(row[key].as_str().unwrap()).unwrap();
        let rows: Vec<Owner> = members
            .iter()
            .enumerate()
            .map(|(index, member)| {
                let (alias, pin) = parse_member(member).unwrap();
                Owner {
                    uid: [(index + 1) as u8; 16],
                    alias,
                    pin,
                }
            })
            .collect();
        let scope = Scope {
            deployment: [21; 16],
            replica_set: [31; 16],
            fleet: parse_digest(&fleet.digest).unwrap(),
            roots: genesis.each_ref().map(|row| read(row, "root_id")),
            layout: read(&genesis[0], "base_sha256"),
        };
        let mapping = Mapping {
            scope,
            epoch: Epoch {
                head: read(&genesis[0], "head_sha256"),
                generation: 0,
            },
            enrolled: rows[..8].to_vec(),
            observation: 0,
        };
        let actions: Vec<_> = action_members
            .split(',')
            .map(|member| parse_member(member).unwrap())
            .collect();
        let initial = observation(&mapping, &rows[..8], &actions, 1);
        let snapshot = observation(&mapping, &rows, &actions, 2);
        let actual: Vec<_> = snapshot
            .pods
            .iter()
            .map(|pod| match pod {
                Pod::Verified { owner, .. } => *owner,
                _ => panic!("fixture route proof missing"),
            })
            .collect();
        assert_eq!(actual, rows);
        let state = root.store("enrollment-controller").unwrap();
        let link = Link::new(
            env!("CARGO_BIN_EXE_forge-service"),
            fleet.map,
            &fleet.roots,
            &state,
            scope,
        )
        .unwrap();
        let journal = link.journal(&mapping.epoch.head);
        let mut writer = link.initialize(mapping, &initial).unwrap();
        assert!(matches!(link.reopen(), Err(Error::Unknown)));

        // One desired-scale event. Incomplete, surplus and unverified route
        // observations are all refused before a mutation or intent publication.
        let original_state = fs::read(state.join("state")).unwrap();
        let before = root_records(fleet);
        let mut held = snapshot.clone();
        held.pods.pop();
        assert!(matches!(
            link.tick(&mut writer, &held, no_commit),
            Err(Error::Pending(_))
        ));
        held.pods = snapshot.pods.clone();
        held.pods.push(Pod::Surge);
        assert!(matches!(
            link.tick(&mut writer, &held, no_commit),
            Err(Error::Surge)
        ));
        held.pods = snapshot.pods.clone();
        held.pods[18] = Pod::Terminating;
        assert!(matches!(
            link.tick(&mut writer, &held, no_commit),
            Err(Error::Terminating)
        ));
        held.pods = snapshot.pods.clone();
        let mut substituted = rows[18];
        substituted.pin[0] ^= 1;
        held.pods[18] = Pod::Verified {
            owner: rows[18],
            witnesses: [substituted; 3],
        };
        assert!(matches!(
            link.tick(&mut writer, &held, no_commit),
            Err(Error::RouteMismatch)
        ));
        held.pods = snapshot.pods.clone();
        let mut incumbent = rows[0];
        incumbent.pin[0] ^= 1;
        held.pods[0] = verified(incumbent);
        assert!(matches!(
            link.tick(&mut writer, &held, no_commit),
            Err(Error::Unsafe)
        ));
        held.pods = snapshot.pods.clone();
        held.scope.deployment[0] ^= 1;
        assert!(matches!(
            link.tick(&mut writer, &held, no_commit),
            Err(Error::Stale)
        ));
        assert_eq!(root_records(fleet), before);
        assert_eq!(fs::read(state.join("state")).unwrap(), original_state);
        assert!(!journal.exists());
        Self {
            link,
            snapshot,
            writer,
            journal,
        }
    }

    pub(super) fn refuses_unverified_tail(mut self, fleet: &Fleet<'_>) -> Self {
        let state = self.journal.parent().unwrap().join("state");
        let before_state = fs::read(&state).unwrap();
        let before_roots = root_records(fleet);
        let before_status = rows(fleet);
        assert!(!self.journal.exists());
        let refusal = self.link.tick(&mut self.writer, &self.snapshot, no_commit);
        assert!(
            matches!(&refusal, Err(Error::Rolling(message)) if message.contains("check-destinations")),
            "expected the live destination check to refuse: {refusal:?}"
        );
        assert_eq!(fs::read(&state).unwrap(), before_state);
        assert!(!self.journal.exists());
        assert_eq!(root_records(fleet), before_roots);
        assert_eq!(rows(fleet), before_status);

        let reopened = self.reopen();
        assert_eq!(fs::read(&state).unwrap(), before_state);
        assert!(!reopened.journal.exists());
        reopened
    }

    pub(super) fn refused_drift(&mut self, fleet: &Fleet<'_>) {
        let before = root_records(fleet);
        let child = self.journal.join("step-000");
        let evidence = step_evidence(&child);
        let mut stale = self.snapshot.clone();
        stale.sequence -= 1;
        assert!(matches!(
            self.link.tick(&mut self.writer, &stale, no_commit),
            Err(Error::Stale),
        ));
        let mut drift = self.snapshot.clone();
        let Pod::Verified { mut owner, .. } = drift.pods[18] else {
            unreachable!()
        };
        owner.uid = [91; 16];
        drift.sequence += 1;
        drift.pods[18] = verified(owner);
        // Even though the endpoint and pin agree, an alternate UID is disallowed.
        assert!(matches!(
            self.link.tick(&mut self.writer, &drift, no_commit),
            Err(Error::Unsafe),
        ));
        assert_eq!(root_records(fleet), before);
        assert_eq!(step_evidence(&child), evidence);
        assert!(!self.journal.join("step-001").exists());
    }

    pub(super) fn interrupt(
        &mut self,
        hook: impl FnMut(&str, usize) -> expand::Result<()>,
        expected: &str,
    ) {
        match self.link.tick(&mut self.writer, &self.snapshot, hook) {
            Err(Error::Rolling(message)) => assert!(message.contains(expected), "{message}"),
            other => panic!("expected interruption {expected}: {other:?}"),
        }
    }

    pub(super) fn reopen(self) -> Self {
        let Self {
            link,
            snapshot,
            writer,
            journal,
        } = self;
        drop(writer);
        let writer = link.reopen().unwrap();
        Self {
            link,
            snapshot,
            writer,
            journal,
        }
    }

    pub(super) fn finish(&mut self) {
        // Both roots already show 19; the first tick may only write their
        // missing checkpoint. A later fresh observation may promote.
        let mut checkpoint = false;
        let finish_checkpoint = |verb: &str, index| {
            assert_eq!((verb, index), ("checkpoint", 1));
            assert!(!checkpoint);
            checkpoint = true;
            Ok(())
        };
        assert_eq!(
            self.link
                .tick(&mut self.writer, &self.snapshot, finish_checkpoint)
                .unwrap(),
            Step::Submitted(Counts {
                desired: 19,
                enrolled: 8,
                available: 19
            }),
        );
        assert!(checkpoint);
        assert_eq!(
            self.link
                .tick(&mut self.writer, &self.snapshot, no_commit)
                .unwrap(),
            Step::Promoted(Counts {
                desired: 19,
                enrolled: 19,
                available: 19
            }),
        );
    }

    pub(super) fn idle(&mut self) {
        assert_eq!(
            self.link
                .tick(&mut self.writer, &self.snapshot, no_commit)
                .unwrap(),
            Step::Idle(Counts {
                desired: 19,
                enrolled: 19,
                available: 19
            }),
        );
    }
}

fn verified(owner: Owner) -> Pod {
    Pod::Verified {
        owner,
        witnesses: [owner; 3],
    }
}

fn no_commit(verb: &str, index: usize) -> expand::Result<()> {
    panic!("unexpected enrollment mutation {verb} {index}")
}
