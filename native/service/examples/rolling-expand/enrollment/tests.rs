use super::*;
use std::fs;
use std::sync::atomic::{AtomicUsize, Ordering};

fn owner(i: u8) -> Owner {
    Owner {
        uid: [i; 16],
        pin: [i; 32],
        alias: 19000 + u16::from(i),
    }
}
pub(in super::super) fn mapping() -> Mapping {
    Mapping {
        scope: Scope {
            deployment: [1; 16],
            replica_set: [2; 16],
            fleet: [3; 32],
            layout: [4; 32],
            roots: [[5; 32], [6; 32]],
        },
        epoch: Epoch {
            head: [7; 32],
            generation: 10,
        },
        enrolled: (1..=8).rev().map(owner).collect(),
        observation: 1,
    }
}
struct Fake {
    state: Mapping,
    sequence: u64,
    desired: usize,
    pods: Vec<Pod>,
    plans: Vec<Plan>,
    preflights: Vec<Plan>,
    reject_preflight: bool,
    progress: u8,
}
impl Fake {
    fn new() -> Self {
        let mut fake = Self {
            state: mapping(),
            sequence: 1,
            desired: 8,
            pods: vec![],
            plans: vec![],
            preflights: vec![],
            reject_preflight: false,
            progress: 0,
        };
        fake.scale(8);
        fake
    }
    fn scale(&mut self, size: u8) {
        self.sequence += 1;
        self.desired = usize::from(size);
        self.pods = (1..=size)
            .rev()
            .map(|i| {
                let owner = owner(i);
                Pod::Verified {
                    owner,
                    witnesses: [owner; 3],
                }
            })
            .collect();
    }
    fn receipts(&self, roster: &[Owner], epoch: Epoch) -> [Receipt; 2] {
        self.state.scope.roots.map(|root| Receipt {
            root,
            epoch,
            fleet: self.state.scope.fleet,
            layout: self.state.scope.layout,
            roster: roster.iter().map(|o| (o.alias, o.pin)).collect(),
            phase: Phase::Active,
        })
    }
}
impl Provider for Fake {
    type Session<'a> = &'a mut Fake;
    fn acquire(&mut self, scope: Scope) -> Result<Self::Session<'_>, Error> {
        assert_eq!(scope, self.state.scope);
        Ok(self)
    }
}
impl Guard for &mut Fake {
    fn snapshot(&mut self) -> Result<Snapshot, Error> {
        Ok(Snapshot {
            scope: self.state.scope,
            sequence: self.sequence,
            desired: self.desired,
            pods: self.pods.clone(),
            actions: vec![(19201, [201; 32]), (19202, [202; 32])],
        })
    }
    fn active(&mut self) -> Result<[Receipt; 2], Error> {
        Ok(self.receipts(&self.state.enrolled, self.state.epoch))
    }
    fn preflight(&mut self, plan: &Plan) -> Result<[Receipt; 2], Error> {
        self.preflights.push(plan.clone());
        if self.reject_preflight {
            return Err(Error::Rolling("destination preflight refused".into()));
        }
        self.active()
    }
    fn progress(&mut self, plan: &Plan) -> Result<Progress, Error> {
        assert!(self.plans.iter().all(|p| p == plan));
        Ok(match self.progress {
            0 => Progress::AtBase,
            1 => Progress::Resumable,
            n => {
                let mut rows = self.receipts(
                    &plan.target,
                    Epoch {
                        head: [8; 32],
                        generation: plan.base.epoch.generation
                            + (plan.target.len() - plan.base.enrolled.len()).div_ceil(8) as u64,
                    },
                );
                if n == 2 {
                    rows[1].phase = Phase::Prepared;
                }
                Progress::Finished {
                    journal_head: if n == 4 { [99; 32] } else { [8; 32] },
                    roots: rows,
                }
            }
        })
    }
    fn converge(&mut self, plan: &Plan) -> Result<(), Error> {
        self.plans.push(plan.clone());
        if self.progress == 0 {
            Err(Error::Unknown)
        } else {
            Ok(())
        }
    }
}

pub(in super::super) struct Scratch(pub(in super::super) std::path::PathBuf);

impl Drop for Scratch {
    fn drop(&mut self) {
        let result = fs::remove_dir_all(&self.0);
        if !std::thread::panicking() {
            result.expect("remove enrollment fixture directory");
        }
    }
}

pub(in super::super) fn directory() -> Scratch {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    let dir = std::env::temp_dir().join(format!(
        "kiln-enroll-test-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    fs::create_dir(&dir).unwrap();
    Scratch(dir)
}

#[test]
fn restart_after_frozen_intent_and_partial_or_lost_reply() {
    let scratch = directory();
    let root = &scratch.0;
    let mut fake = Fake::new();
    let mut exec = Executor::initialize(root, mapping(), &mut fake).unwrap();
    assert!(Executor::open(root).is_err());
    fake.scale(19);
    assert!(matches!(exec.tick(&mut fake), Err(Error::Unknown)));
    let frozen = fake.plans[0].clone();
    assert_eq!(
        frozen.target,
        mapping()
            .enrolled
            .into_iter()
            .chain((9..=19).map(owner))
            .collect::<Vec<_>>()
    );
    assert_eq!(frozen.desired_csv().split(',').count(), 19);
    drop(exec);

    // An abandoned staging publication cannot replace the committed intent.
    fs::write(root.join("stage"), b"partial publication").unwrap();
    let mut exec = Executor::open(root).unwrap();
    fake.progress = 1;
    fake.pods.rotate_right(3);
    assert!(matches!(exec.tick(&mut fake), Ok(Step::Submitted(_))));
    assert_eq!(fake.plans, [frozen.clone(), frozen.clone()]);
    fake.progress = 2;
    assert!(matches!(exec.tick(&mut fake), Err(Error::Unsafe)));
    drop(exec);

    let mut exec = Executor::open(root).unwrap();
    fake.progress = 4;
    assert!(matches!(exec.tick(&mut fake), Err(Error::Unsafe)));
    assert_eq!(fake.plans.len(), 2);
    fake.progress = 3;
    assert!(matches!(
        exec.tick(&mut fake),
        Ok(Step::Promoted(Counts { enrolled: 19, .. }))
    ));
    drop(exec);
    let mut durable = Executor::open(root).unwrap();
    assert_eq!(durable.state.enrolled, frozen.target);
    assert_eq!(durable.state.epoch.generation, 12);
    assert!(durable.pending.is_none());
    fake.state = durable.state.clone();
    assert!(matches!(
        durable.tick(&mut fake),
        Ok(Step::Idle(Counts { enrolled: 19, .. }))
    ));
    assert_eq!(fake.plans.len(), 2);
}

#[test]
fn rejections_and_corruption_are_closed() {
    let scratch = directory();
    let root = &scratch.0;
    let mut fake = Fake::new();
    let mut exec = Executor::initialize(root, mapping(), &mut fake).unwrap();
    assert!(matches!(exec.tick(&mut fake), Ok(Step::Idle(_))));
    let initial = fs::read(root.join("state")).unwrap();
    fake.scale(19);
    let current = fake.sequence;
    fake.sequence -= 1;
    assert!(matches!(exec.tick(&mut fake), Err(Error::Stale)));
    fake.sequence = current;
    fake.pods[0] = Pod::Pending([19; 16]);
    assert!(matches!(
        exec.tick(&mut fake),
        Err(Error::Pending(Counts {
            desired: 19,
            enrolled: 8,
            available: 18,
        }))
    ));
    fake.pods[0] = Pod::Surge;
    assert!(matches!(exec.tick(&mut fake), Err(Error::Surge)));
    fake.pods[0] = Pod::Terminating;
    assert!(matches!(exec.tick(&mut fake), Err(Error::Terminating)));
    fake.scale(19);
    fake.pods[0] = fake.pods[1];
    assert!(matches!(exec.tick(&mut fake), Err(Error::Duplicate)));
    fake.scale(19);
    fake.sequence = 0;
    assert!(matches!(exec.tick(&mut fake), Err(Error::Stale)));
    fake.desired = MAX + 1;
    fake.sequence = 4;
    assert!(matches!(exec.tick(&mut fake), Err(Error::Capacity)));
    assert!(fake.plans.is_empty());
    assert_eq!(fs::read(root.join("state")).unwrap(), initial);
    drop(exec);
    let mut damaged = initial;
    damaged[30] ^= 1;
    fs::write(root.join("state"), damaged).unwrap();
    assert!(matches!(Executor::open(root), Err(Error::Invalid)));
    assert!(
        matches!(Executor::open(&root.join("absent")), Err(Error::Io(error))
        if error.kind() == io::ErrorKind::NotFound)
    );
}

#[test]
fn interrupted_publication_is_resolved_by_reopen() {
    for fault in [disk::Fault::BeforeRename, disk::Fault::AfterRename] {
        let scratch = directory();
        let root = &scratch.0;
        let mut fake = Fake::new();
        let mut writer = Executor::initialize(root, mapping(), &mut fake).unwrap();
        fake.scale(19);
        writer.disk.fault = Some(fault);
        assert!(matches!(writer.tick(&mut fake), Err(Error::Unknown)));
        assert!(matches!(writer.tick(&mut fake), Err(Error::Unknown)));
        assert!(fake.plans.is_empty());
        drop(writer);
        let mut writer = Executor::open(root).unwrap();
        assert_eq!(writer.pending.is_some(), fault == disk::Fault::AfterRename);
        assert!(matches!(writer.tick(&mut fake), Err(Error::Unknown)));
        assert_eq!(fake.plans.len(), 1);
        assert_eq!(writer.pending.as_ref(), fake.plans.first());
    }
}

#[test]
fn wrong_live_head_and_linked_stage_do_not_submit() {
    let scratch = directory();
    let root = &scratch.0;
    let mut fake = Fake::new();
    let mut writer = Executor::initialize(root, mapping(), &mut fake).unwrap();
    let initial = fs::read(root.join("state")).unwrap();
    fake.scale(19);
    fake.state.epoch.head = [91; 32];
    assert!(matches!(writer.tick(&mut fake), Err(Error::Unsafe)));
    fake.state.epoch.head = mapping().epoch.head;
    fs::hard_link(root.join("state"), root.join("stage")).unwrap();
    assert!(matches!(writer.tick(&mut fake), Err(Error::Unsafe)));
    assert_eq!(fs::read(root.join("state")).unwrap(), initial);
    assert!(fake.plans.is_empty());
    drop(writer);
    assert!(matches!(Executor::open(root), Err(Error::Unsafe)));
}

#[test]
fn observation_floor_survives_initialization_and_same_target_retry() {
    let scratch = directory();
    let root = &scratch.0;
    let mut fake = Fake::new();
    fake.sequence = 0;
    assert!(matches!(
        Executor::initialize(root, mapping(), &mut fake),
        Err(Error::Stale)
    ));
    assert!(!root.join("state").exists());

    fake.sequence = 6;
    drop(Executor::initialize(root, mapping(), &mut fake).unwrap());
    let mut writer = Executor::open(root).unwrap();
    fake.sequence = 5;
    assert!(matches!(writer.tick(&mut fake), Err(Error::Stale)));

    fake.sequence = 6;
    fake.scale(19);
    assert!(matches!(writer.tick(&mut fake), Err(Error::Unknown)));
    let frozen = fake.plans[0].clone();
    fake.sequence = 9;
    fake.progress = 1;
    assert!(matches!(writer.tick(&mut fake), Ok(Step::Submitted(_))));
    drop(writer);

    let mut writer = Executor::open(root).unwrap();
    let before = fs::read(root.join("state")).unwrap();
    fake.sequence = 8;
    assert!(matches!(writer.tick(&mut fake), Err(Error::Stale)));
    assert_eq!(fs::read(root.join("state")).unwrap(), before);
    assert_eq!(fake.plans, [frozen.clone(), frozen]);
    fake.sequence = 9;
    let old = fake.pods[0];
    let Pod::Verified { mut owner, .. } = old else {
        unreachable!()
    };
    owner.uid = [90; 16];
    fake.pods[0] = Pod::Verified {
        owner,
        witnesses: [owner; 3],
    };
    assert!(matches!(writer.tick(&mut fake), Err(Error::Unsafe)));
    assert_eq!(fs::read(root.join("state")).unwrap(), before);
    assert_eq!(fake.plans.len(), 2);
    fake.pods[0] = old;
    assert!(matches!(writer.tick(&mut fake), Ok(Step::Submitted(_))));
}

pub(in super::super) fn model_writer(root: &Path, mapping: Mapping) -> (Executor, Snapshot) {
    let mut fake = Fake::new();
    fake.state = mapping.clone();
    let snapshot = (&mut fake).snapshot().unwrap();
    let writer = Executor::initialize(root, mapping, &mut fake).unwrap();
    (writer, snapshot)
}

#[path = "adoption_tests.rs"]
mod adoption_tests;

#[test]
fn fresh_preflight_refusal_keeps_state_and_retry_does_not_reprobe_pending_intent() {
    let scratch = directory();
    let root = &scratch.0;
    let mut fake = Fake::new();
    let mut writer = Executor::initialize(root, mapping(), &mut fake).unwrap();
    let base = fs::read(root.join("state")).unwrap();
    fake.scale(19);
    fake.reject_preflight = true;

    assert!(matches!(writer.tick(&mut fake), Err(Error::Rolling(_))));
    assert_eq!(fs::read(root.join("state")).unwrap(), base);
    assert!(!root.join("stage").exists());
    assert!(writer.pending.is_none());
    assert!(!writer.poisoned);
    assert!(fake.plans.is_empty());
    let refused = fake.preflights[0].clone();
    assert_eq!(refused.target.last(), Some(&owner(19)));

    // A determinate refusal did not consume this observation. Allow the
    // exact same plan to reach an uncertain submit, then reopen.
    fake.reject_preflight = false;
    assert!(matches!(writer.tick(&mut fake), Err(Error::Unknown)));
    assert_eq!(fake.plans, [refused.clone()]);
    assert_eq!(fake.preflights, [refused.clone(), refused.clone()]);
    let pending = fs::read(root.join("state")).unwrap();
    drop(writer);

    let mut writer = Executor::open(root).unwrap();
    fake.reject_preflight = true;
    fake.progress = 1;
    assert!(matches!(writer.tick(&mut fake), Ok(Step::Submitted(_))));
    assert_eq!(fake.plans, [refused.clone(), refused]);
    assert_eq!(fake.preflights.len(), 2);
    assert_eq!(fs::read(root.join("state")).unwrap(), pending);
}
