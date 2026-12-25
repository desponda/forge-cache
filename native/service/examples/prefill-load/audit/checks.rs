use super::*;
use crate::cas_dir::Dir;
use sha2::{Digest, Sha256};
use std::sync::OnceLock;

fn resume_fixture() -> &'static Fixture {
    static FIXTURE: OnceLock<Fixture> = OnceLock::new();
    FIXTURE.get_or_init(|| Fixture::new(true))
}

fn owners(root: &Dir) -> Vec<PathBuf> {
    (0..OWNERS)
        .map(|index| {
            let path = root.0.join(format!("owner-{index}"));
            fs::create_dir(&path).unwrap();
            Store::open(&path, STORE_BYTES, STORE_OBJECTS, STORE_PARTS)
                .unwrap()
                .ensure_member_id()
                .unwrap();
            path
        })
        .collect()
}

fn write(path: &Path, blob: &Blob) {
    Store::open(path, STORE_BYTES, STORE_OBJECTS, STORE_PARTS)
        .unwrap()
        .put(Sha256::digest(&blob.bytes).into(), &blob.bytes)
        .unwrap();
}

fn ledger() -> Ledger<'static> {
    Ledger::new(Placement::initial(SOURCE_GROUPS).unwrap(), WEIGHT).unwrap()
}

#[test]
fn staged_bytes_count_only_the_three_member_intersection() {
    let fixture = resume_fixture();
    let full_large = &fixture.seed[0][0];
    let full_small = &fixture.late[1];
    let first_two = &fixture.seed[1][0];
    let last_two = &fixture.late[0];
    let mut ledger = ledger();
    let root = Dir::new();
    let owners = owners(&root);
    for blob in [full_large, full_small, first_two, last_two] {
        record(&mut ledger, Cohort::Before, blob, true).unwrap();
        let start = blob.group * MEMBERS;
        for path in &owners[start..start + MEMBERS] {
            write(path, blob);
        }
    }

    for path in &owners[6..] {
        write(path, full_large);
        write(path, full_small);
    }
    for path in &owners[6..8] {
        write(path, first_two);
    }
    for path in &owners[7..9] {
        write(path, last_two);
    }
    let observed = snapshot(ledger, &owners, [None, None]).unwrap().counters;
    assert_eq!(observed.scanned_entries, 12);
    assert_eq!(observed.moved_objects, 4);
    assert_eq!(observed.logical_bytes, 2 * (64 << 10) + 2 * (4 << 10));
    assert_eq!(observed.caught_up, 2);
    assert_eq!(observed.staged_bytes, (64 << 10) + (4 << 10));
}

#[test]
fn resume_probes_are_reserved_and_stored_on_their_exact_new_groups() {
    let fixture = resume_fixture();
    let probes = [
        &fixture.fresh[0][fixture.write_limit],
        &fixture.fresh[1][fixture.write_limit + 1],
    ];
    let attempted: BTreeSet<_> = fixture
        .fresh
        .iter()
        .flat_map(|group| &group[..fixture.write_limit])
        .chain(fixture.seed.iter().flatten())
        .chain(&fixture.hot)
        .chain(&fixture.late)
        .map(|blob| &blob.digest.hash)
        .collect();
    for probe in probes {
        assert!(!attempted.contains(&probe.digest.hash));
    }
    assert_ne!(probes[0].digest, probes[1].digest);

    let root = Dir::new();
    let owners = owners(&root);
    let placements = ledger();
    let keys: [Key; 2] = probes.map(|probe| Sha256::digest(&probe.bytes).into());
    assert_eq!(keys.map(|key| placements.before.route(&key)), [0, 1]);
    assert_eq!(keys.map(|key| placements.after.route(&key)), [2, 1]);
    let post = probes.map(Some);
    let audit = snapshot(placements, &owners, post).unwrap();
    let wrong_group_audit = snapshot(ledger(), &owners, post).unwrap();
    assert_eq!(
        audit
            .postcutover()
            .map(|blob| &blob.digest)
            .collect::<Vec<_>>(),
        [&probes[0].digest, &probes[1].digest]
    );

    for (probe, group) in probes.into_iter().zip([2, 1]) {
        let start = group * MEMBERS;
        for path in &owners[start..start + MEMBERS] {
            write(path, probe);
        }
    }
    assert_eq!(audit.verify_after(&owners).unwrap(), 6);

    write(&owners[0], probes[0]);
    let err = wrong_group_audit
        .verify_after(&owners)
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("unexpected final key, placement or length"),
        "{err}"
    );
}
