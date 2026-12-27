use super::*;
use crate::{cas_dir::Dir, frontend::spool_lease::isolation};
use std::{
    fs::DirBuilder,
    os::unix::fs::{DirBuilderExt, symlink},
};

// Scratch::open acquires both worker leases during its startup probe.
// Keep the entire fixture in an isolated process, including tests that
// only appear to check names or tickets. A simultaneous child launch
// can briefly keep a probed lease alive after Scratch::open returns.
struct Home {
    _tmp: Dir,
    root: PathBuf,
    config: PathBuf,
}

impl Home {
    fn new() -> Self {
        let tmp = Dir::new();
        let base = tmp.0.canonicalize().unwrap();
        let root = base.join("scratch");
        private(&root);
        private(&root.join(NAMES[0]));
        private(&root.join(NAMES[1]));
        let config = base.join("quorum.conf");
        fs::write(&config, b"external bootstrap fixture").unwrap();
        Self {
            _tmp: tmp,
            root,
            config,
        }
    }

    fn open(&self) -> Result<Scratch> {
        Scratch::open(&self.root, &self.config)
    }
}

fn private(path: &Path) {
    DirBuilder::new().mode(0o700).create(path).unwrap();
}

#[test]
fn worker_slots_are_exclusive_and_reusable_after_their_lease_releases() {
    isolation::run(
        module_path!(),
        "worker_slots_are_exclusive_and_reusable_after_their_lease_releases",
        exercise_worker_turnover,
    );
}

fn exercise_worker_turnover() {
    let home = Home::new();
    let supervisor = home.open().unwrap();
    assert!(
        home.open().is_err(),
        "another supervisor took the parent lock"
    );
    let (left, left_pin) = supervisor.handoff(0).unwrap();
    let (right, right_pin) = supervisor.handoff(1).unwrap();
    assert_ne!(left_pin, right_pin);
    assert!(worker_lease(&left, &right_pin).is_err());

    let worker_0 = worker_lease(&left, &left_pin).unwrap();
    let worker_1 = worker_lease(&right, &right_pin).unwrap();
    assert!(worker_lease(&left, &left_pin).is_err());
    let left_one = worker_0.create(LARGE_OBJECT_LIMIT as u64).unwrap();
    let left_two = worker_0.create(LARGE_OBJECT_LIMIT as u64).unwrap();
    assert!(
        worker_0.create(1).is_err(),
        "first worker exceeded its two-file budget"
    );
    let right_one = worker_1.create(LARGE_OBJECT_LIMIT as u64).unwrap();
    let right_two = worker_1.create(LARGE_OBJECT_LIMIT as u64).unwrap();
    assert!(
        worker_1.create(1).is_err(),
        "second worker exceeded its two-file budget"
    );

    drop((left_one, left_two, worker_0));
    let (again, same_pin) = supervisor.handoff(0).unwrap();
    assert_eq!((again, same_pin), (left.clone(), left_pin.clone()));
    let replacement = worker_lease(&left, &left_pin).unwrap();
    assert!(replacement.create(LARGE_OBJECT_LIMIT as u64).is_ok());
    assert!(
        worker_1.create(1).is_err(),
        "replacing one worker changed the sibling's budget"
    );
    drop(replacement);

    drop(supervisor);
    assert!(
        home.open().is_err(),
        "a new parent bypassed a live worker lease"
    );
    drop((right_one, right_two, worker_1));
    assert!(home.open().is_ok());
    assert!(fs::read_dir(&left).unwrap().next().is_none());
    assert!(fs::read_dir(&right).unwrap().next().is_none());
}

#[test]
fn worker_slot_remains_busy_until_an_inherited_descriptor_closes() {
    use std::process::{Command, Stdio};
    isolation::run(
        module_path!(),
        "worker_slot_remains_busy_until_an_inherited_descriptor_closes",
        || {
            let home = Home::new();
            let supervisor = home.open().unwrap();
            let (path, pin) = supervisor.handoff(0).unwrap();
            let lease = worker_lease(&path, &pin).unwrap();
            // Deliberately retain one descriptor across exec. No bytes are
            // written. Closing stdin releases the child and its descriptor.
            let mut child = Command::new("/bin/cat")
                .stdin(Stdio::piped())
                .stdout(Stdio::from(lease.clone_directory().unwrap()))
                .spawn()
                .unwrap();
            drop(lease);
            // Repeat the same ticket checks with the probe's open file
            // description still held. Only the valid ticket can see contention.
            check_malformed_pins(&path, &pin);
            let blocked = worker_lease(&path, &pin).err();
            assert!(child.wait().unwrap().success());
            assert_eq!(
                blocked
                    .as_deref()
                    .and_then(|err| err.downcast_ref::<std::io::Error>())
                    .map(std::io::Error::kind),
                Some(std::io::ErrorKind::WouldBlock)
            );
            worker_lease(&path, &pin).expect("immediate reuse after child exit");
        },
    );
}

#[test]
fn changed_parent_or_slot_refuses_before_a_replacement_can_use_it() {
    isolation::run(
        module_path!(),
        "changed_parent_or_slot_refuses_before_a_replacement_can_use_it",
        || {
            let home = Home::new();
            let supervisor = home.open().unwrap();
            let (slot, pin) = supervisor.handoff(0).unwrap();
            let original = home.root.join("old-slot");
            fs::rename(&slot, &original).unwrap();
            private(&slot);
            assert!(
                supervisor.handoff(0).is_err(),
                "supervisor accepted a different directory at the same name"
            );
            assert!(
                worker_lease(&slot, &pin).is_err(),
                "worker accepted another directory at the assigned path"
            );
            fs::remove_dir(&slot).unwrap();
            fs::rename(&original, &slot).unwrap();
            assert!(supervisor.handoff(0).is_ok());

            let old_parent = home.root.with_file_name("old-parent");
            fs::rename(&home.root, &old_parent).unwrap();
            private(&home.root);
            // The worker name and inode match, while the ancestor identity changed.
            fs::rename(old_parent.join(NAMES[0]), &slot).unwrap();
            assert!(supervisor.handoff(0).is_err());
            assert!(
                worker_lease(&slot, &pin).is_err(),
                "worker checked only the child identity"
            );
        },
    );
}

#[test]
fn aliases_missing_directories_and_named_files_are_rejected() {
    isolation::run(
        module_path!(),
        "aliases_missing_directories_and_named_files_are_rejected",
        || {
            let home = Home::new();
            let alternate = home.root.with_file_name("alias");
            symlink(&home.root, &alternate).unwrap();
            assert!(Scratch::open(&alternate, &home.config).is_err());
            let slot = home.root.join(NAMES[0]);
            fs::remove_dir(&slot).unwrap();
            assert!(home.open().is_err());
            symlink(home.root.join(NAMES[1]), &slot).unwrap();
            assert!(home.open().is_err());
            fs::remove_file(&slot).unwrap();
            private(&slot);

            let misplaced = home.root.join("misplaced.conf");
            fs::write(&misplaced, b"keep bootstrap bytes").unwrap();
            assert!(Scratch::open(&home.root, &misplaced).is_err());
            assert_eq!(fs::read(misplaced).unwrap(), b"keep bootstrap bytes");

            let old = slot.join("marker");
            fs::write(&old, b"keep these bytes").unwrap();
            assert!(home.open().is_err());
            assert_eq!(fs::read(old).unwrap(), b"keep these bytes");
        },
    );
}

fn check_malformed_pins(slot: &Path, pin: &str) {
    for malformed in [
        String::new(),
        format!("{pin}:1"),
        format!("0{pin}"),
        pin.replacen("0:", "2:", 1),
        pin.replacen("0:", "1:", 1),
    ] {
        let error = worker_lease(slot, &malformed)
            .err()
            .unwrap_or_else(|| panic!("accepted malformed worker pin {malformed}"));
        // A malformed pin must fail validation before any lock attempt.
        assert!(
            error.downcast_ref::<std::io::Error>().is_none(),
            "unexpected I/O failure for {malformed}: {error}"
        );
    }
}

#[test]
fn malformed_worker_pins_fail_closed() {
    isolation::run(module_path!(), "malformed_worker_pins_fail_closed", || {
        let home = Home::new();
        let supervisor = home.open().unwrap();
        let (slot, pin) = supervisor.handoff(0).unwrap();
        check_malformed_pins(&slot, &pin);
        worker_lease(&slot, &pin).expect("valid worker pin after startup probe");
    });
}
