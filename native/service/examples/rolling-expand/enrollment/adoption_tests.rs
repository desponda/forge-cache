use super::*;

struct Rotation(Option<CompletedRotation>);

impl RotationGuard for Rotation {
    fn completed_rotation(&mut self, _: &Mapping) -> Result<CompletedRotation, Error> {
        self.0.take().ok_or(Error::Unknown)
    }
}

fn proof(current: &Mapping, sequence: u64) -> CompletedRotation {
    let slot = 3;
    let old = current.enrolled[slot];
    let replacement = owner(31);
    let after = Epoch {
        head: [40; 32],
        generation: current.epoch.generation + 1,
    };
    let mut roster = current.enrolled.clone();
    roster[slot] = replacement;
    let mut fake = Fake::new();
    fake.state = current.clone();
    let roots = fake.receipts(&roster, after);
    let mut observation = (&mut fake).snapshot().unwrap();
    observation.sequence = sequence;
    observation.pods = roster
        .iter()
        .rev()
        .map(|&owner| Pod::Verified {
            owner,
            witnesses: [owner; 3],
        })
        .collect();
    CompletedRotation {
        scope: current.scope,
        before: current.epoch,
        after,
        slot,
        old,
        replacement,
        roots,
        observation,
    }
}

#[test]
fn adoption_recovers_both_rename_cuts_and_replay_never_publishes() {
    for after_rename in [false, true] {
        let scratch = directory();
        let root = &scratch.0;
        let mut fake = Fake::new();
        let mut exec = Executor::initialize(root, mapping(), &mut fake).unwrap();
        let before = exec.state.clone();
        let initial = fs::read(root.join("state")).unwrap();
        if after_rename {
            exec.fail_next_adoption_after_rename();
        } else {
            exec.disk.fault = Some(disk::Fault::BeforeRename);
        }
        assert!(
            exec.adopt_rotation(&mut Rotation(Some(proof(&before, 9))))
                .is_err()
        );
        assert!(
            exec.adopt_rotation(&mut Rotation(Some(proof(&before, 9))))
                .is_err()
        );
        drop(exec);

        let mut exec = Executor::open(root).unwrap();
        if !after_rename {
            assert_eq!(exec.state, before);
            assert_eq!(fs::read(root.join("state")).unwrap(), initial);
            assert!(matches!(
                exec.adopt_rotation(&mut Rotation(Some(proof(&before, 9)))),
                Ok(Adoption::Adopted)
            ));
        }
        let transition = proof(&before, 9);
        let mut expected = before.clone();
        expected.enrolled[transition.slot] = transition.replacement;
        expected.epoch = transition.after;
        expected.observation = 9;
        assert_eq!(exec.state, expected);
        assert_eq!(exec.floor, 9);
        assert!(exec.pending.is_none());

        let persisted = fs::read(root.join("state")).unwrap();
        exec.disk.fault = Some(disk::Fault::BeforeRename);
        for sequence in [9, 12] {
            assert!(matches!(
                exec.adopt_rotation(&mut Rotation(Some(proof(&before, sequence)))),
                Ok(Adoption::AlreadyAdopted)
            ));
        }
        assert!(
            exec.adopt_rotation(&mut Rotation(Some(proof(&before, 8))))
                .is_err()
        );
        let mut forged = proof(&before, 12);
        forged.roots[1].phase = Phase::Prepared;
        assert!(exec.adopt_rotation(&mut Rotation(Some(forged))).is_err());
        assert_eq!(exec.floor, 9);
        assert_eq!(fs::read(root.join("state")).unwrap(), persisted);
        assert!(fake.plans.is_empty());

        if after_rename {
            drop(exec);
            let mut exec = Executor::open(root).unwrap();
            fake.state = expected.clone();
            fake.sequence = 9;
            fake.scale(19);
            let mut substituted = 0;
            for pod in &mut fake.pods {
                if matches!(*pod, Pod::Verified { owner, .. } if owner == transition.old) {
                    let owner = transition.replacement;
                    *pod = Pod::Verified {
                        owner,
                        witnesses: [owner; 3],
                    };
                    substituted += 1;
                }
            }
            assert_eq!(substituted, 1);
            assert!(exec.tick(&mut fake).is_err()); // existing fake drops first submission reply
            assert_eq!(fake.plans.len(), 1);
            assert_eq!(fake.plans[0].base, expected);
            assert_eq!(fake.plans[0].target[..8], expected.enrolled);
            assert_eq!(
                fake.plans[0].target[8..],
                (9..=19).map(owner).collect::<Vec<_>>()
            );
            fake.progress = 3;
            let roster = fake.plans[0].target.clone();
            assert!(matches!(
                exec.tick(&mut fake),
                Ok(Step::Promoted(Counts { enrolled: 19, .. }))
            ));
            assert_eq!(exec.state.enrolled, roster);
            assert_eq!(exec.state.epoch.generation, expected.epoch.generation + 2);
            assert_eq!(fake.plans.len(), 1);
        }
    }
}

#[test]
fn adoption_refuses_missing_stale_split_and_mismatched_proofs() {
    let scratch = directory();
    let root = &scratch.0;
    let mut fake = Fake::new();
    let mut exec = Executor::initialize(root, mapping(), &mut fake).unwrap();
    let before = exec.state.clone();
    let bytes = fs::read(root.join("state")).unwrap();
    assert!(exec.adopt_rotation(&mut Rotation(None)).is_err());

    assert_eq!(exec.floor, 2);
    let corruptions: [fn(&mut CompletedRotation); 9] = [
        |p| p.observation.sequence = 2,
        |p| p.roots[1].phase = Phase::Prepared,
        |p| p.roots[1].epoch.head = [51; 32],
        |p| p.before.head = [52; 32],
        |p| p.after.generation += 1,
        |p| p.scope.deployment = [53; 16],
        |p| p.old.pin = [54; 32],
        |p| {
            for root in &mut p.roots {
                root.roster[0] = (19988, [55; 32]);
            }
        },
        |p| p.observation.pods[4] = Pod::Pending(p.replacement.uid),
    ];
    for corrupt in corruptions {
        let mut observed = proof(&before, 9);
        corrupt(&mut observed);
        assert!(exec.adopt_rotation(&mut Rotation(Some(observed))).is_err());
        assert_eq!(exec.state, before);
        assert!(exec.pending.is_none());
        assert_eq!(fs::read(root.join("state")).unwrap(), bytes);
    }
}

#[test]
fn pending_append_blocks_rotation_without_discarding_intent() {
    let scratch = directory();
    let root = &scratch.0;
    let mut fake = Fake::new();
    let mut exec = Executor::initialize(root, mapping(), &mut fake).unwrap();
    fake.scale(19);
    assert!(exec.tick(&mut fake).is_err());
    let pending = exec.pending.clone().unwrap();
    let bytes = fs::read(root.join("state")).unwrap();
    let before = exec.state.clone();
    assert!(
        exec.adopt_rotation(&mut Rotation(Some(proof(&before, 9))))
            .is_err()
    );
    assert_eq!(exec.pending.as_ref(), Some(&pending));
    assert_eq!(fs::read(root.join("state")).unwrap(), bytes);
    drop(exec);
    assert_eq!(Executor::open(root).unwrap().pending, Some(pending));
    assert_eq!(fake.plans.len(), 1);
}
