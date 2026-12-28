use super::*;
use expand::enrollment::{
    Link,
    core::{Counts, Epoch, Error, Executor, Mapping, Owner, Pod, Scope, Snapshot, Step},
    parse_digest, parse_member,
};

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
            observation: 1,
        };
        let mut snapshot = Snapshot {
            scope,
            desired: 8,
            sequence: 1,
            pods: rows[..8].iter().rev().copied().map(verified).collect(),
            actions: action_members
                .split(',')
                .map(|member| parse_member(member).unwrap())
                .collect(),
        };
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
        let mut writer = link.initialize(mapping, &snapshot).unwrap();
        assert!(matches!(link.reopen(), Err(Error::Unknown)));

        // One desired-scale event. Incomplete, surplus and unverified route
        // observations are all refused before a mutation or intent publication.
        snapshot.desired = 19;
        snapshot.sequence = 2;
        snapshot.pods = rows.iter().rev().copied().map(verified).collect();
        let original_state = fs::read(state.join("state")).unwrap();
        let before = root_records(fleet);
        let mut held = snapshot.clone();
        held.pods.pop();
        assert!(matches!(
            link.tick(&mut writer, &held, no_commit),
            Err(Error::Pending(_))
        ));
        held.pods = snapshot.pods.clone();
        held.pods.push(Pod::Surge([81; 16]));
        assert!(matches!(
            link.tick(&mut writer, &held, no_commit),
            Err(Error::Surge)
        ));
        held.pods.pop();
        let mut substituted = rows[18];
        substituted.pin[0] ^= 1;
        held.pods[0] = Pod::Verified {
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
        held.pods[18] = verified(incumbent);
        assert!(matches!(
            link.tick(&mut writer, &held, no_commit),
            Err(Error::Unsafe)
        ));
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
        let Pod::Verified { mut owner, .. } = drift.pods[0] else {
            unreachable!()
        };
        owner.uid = [91; 16];
        drift.sequence += 1;
        drift.pods[0] = verified(owner);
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
