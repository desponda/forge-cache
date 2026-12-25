//! Start the serving roles against bounded local fixtures with strict reopen enabled.
#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

#[allow(dead_code)]
mod support;

use forge_service::store::Store;
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeSet,
    ffi::OsString,
    fs,
    net::{Ipv4Addr, TcpListener},
    os::unix::fs::symlink,
    path::Path,
    process::Command,
    time::Duration,
};
use support::{Service, TestRoot};

const STRICT: &str = "FORGE_REQUIRE_EXISTING_STORE";
const START: Duration = Duration::from_secs(5);
const STOP: Duration = Duration::from_secs(3);
const DATA: &[u8] = b"before reopening";

// Both scenarios spawn children and also open the store in this process.
// A concurrent spawn can briefly inherit a locked segment until exec,
// even with close-on-exec. Keep the immediate reopen assertion strict.
static TOPOLOGY: std::sync::Mutex<()> = std::sync::Mutex::new(());

fn open(dir: &Path) -> Store {
    Store::open_existing(dir, 16 << 20, 1024, 4096).unwrap()
}

fn seed(dir: &Path) {
    let mut db = Store::open(dir, 16 << 20, 1024, 4096).unwrap();
    db.put(Sha256::digest(DATA).into(), DATA).unwrap();
}

fn stop(mut service: Service) {
    let exit = service.terminate(STOP).expect("stop serving fixture");
    assert!(exit.status.success(), "{exit:?}");
}

fn entries(dir: &Path) -> BTreeSet<OsString> {
    fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect()
}

fn refuse(root: &TestRoot, command: Command, dir: &Path, case: &str) -> String {
    let before = entries(dir);
    let Err(error) = root.start(command, START) else {
        panic!("strict startup reported readiness: {case}");
    };
    let exit = error.exit.expect("startup must exit before readiness");
    assert!(error.cleanup_error.is_none());
    assert_eq!(exit.status.code(), Some(1), "{case}: {exit:?}");
    assert!(exit.stdout.is_empty(), "{case}: {exit:?}");
    assert_eq!(
        entries(dir),
        before,
        "startup created or removed files: {case}"
    );
    exit.stderr
}

#[test]
fn strict_owners_reopen_without_assigning_a_member_identity() {
    let _topology = TOPOLOGY.lock().unwrap();
    let root = TestRoot::new().unwrap();
    let dir = root.store("owner").unwrap();
    let owner = |setting, retaining| {
        let mut command = root.owner(&dir, 0);
        command.env(STRICT, setting);
        if retaining {
            command.env("FORGE_RETENTION", "fifo");
        }
        command
    };
    for retaining in [false, true] {
        assert!(refuse(&root, owner("2", retaining), &dir, "invalid flag").contains(STRICT));
        refuse(&root, owner("1", retaining), &dir, "blank owner directory");
    }

    seed(&dir);
    assert!(
        refuse(&root, owner("1", false), &dir, "missing member identity")
            .contains("missing existing owner member identity")
    );
    assert_eq!(open(&dir).member_id().unwrap(), None);

    stop(
        root.start(owner("1", true), START)
            .expect("reopen retaining owner without an ID"),
    );
    assert_eq!(open(&dir).member_id().unwrap(), None);

    stop(
        root.start(owner("0", false), START)
            .expect("default startup assigns an owner ID"),
    );
    let identity = open(&dir).member_id().unwrap().expect("assigned owner ID");
    stop(
        root.start(owner("1", false), START)
            .expect("reopen standard owner with its ID"),
    );
    let store = open(&dir);
    assert_eq!(store.member_id().unwrap(), Some(identity));
    assert_eq!(
        store
            .get(Sha256::digest(DATA).into(), DATA.len() as u64)
            .unwrap()
            .as_deref(),
        Some(DATA)
    );
    drop(store);

    let marker = dir.join("members.v1");
    fs::write(&marker, b"authority metadata").unwrap();
    refuse(
        &root,
        owner("1", false),
        &dir,
        "authority marker on member volume",
    );
    fs::remove_file(marker).unwrap();
    // Keep the valid owner ID to isolate the role check even if layout files are lost.
    open(&dir).accept_placement(1, [42; 32]).unwrap();
    for retaining in [false, true] {
        refuse(
            &root,
            owner("1", retaining),
            &dir,
            "authority receipt without its layout",
        );
    }
    assert_eq!(open(&dir).placement_receipt().unwrap(), Some((1, [42; 32])));
}

#[test]
fn strict_authority_requires_the_exact_receipt_and_committed_placement() {
    let _topology = TOPOLOGY.lock().unwrap();
    let root = TestRoot::new().unwrap();
    // Reserve the three ports in this test. Strict reopen should start with
    // pinned membership even though none of these peers offers the CAS API.
    let sockets =
        std::array::from_fn::<_, 3, _>(|_| TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap());
    let ports = sockets
        .each_ref()
        .map(|socket| socket.local_addr().unwrap().port());
    let router = |dir: &Path, setting: &str| {
        let mut command = root.router(dir, 0, &[ports]);
        command.env(STRICT, setting);
        command
    };
    let current = |dir: &Path| {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_forge-service"));
        cmd.env_clear().arg("cluster-current").arg(dir).arg("0");
        cmd
    };
    let blank = root.store("invalid-authority").unwrap();
    refuse(&root, current(&blank), &blank, "current cannot initialize");
    assert!(refuse(&root, router(&blank, "invalid"), &blank, "invalid flag").contains(STRICT));

    // Construct the original on-disk v1 encoding independently of startup.
    let [a, b, c] = ports;
    let body = format!("forge-static-v1\n[[{a},{b},{c}]]\n");
    let placement = format!("{body}{:x}\n", Sha256::digest(body.as_bytes()));
    let mut members = b"forge-members-v1\0".to_vec();
    members.extend(1u64.to_le_bytes());
    for member in 1..=3 {
        members.extend([member; 32]);
    }
    let checksum = Sha256::new()
        .chain_update(placement.as_bytes())
        .chain_update(&members)
        .finalize();
    members.extend(checksum);
    let fingerprint: [u8; 32] = Sha256::digest(&members).into();
    let exact = Some((1, fingerprint));

    for (name, receipt) in [
        ("no-receipt", None),
        ("wrong-generation", Some((2, fingerprint))),
        ("wrong-fingerprint", Some((1, [42; 32]))),
        ("exact", exact),
    ] {
        let dir = root.store(name).unwrap();
        seed(&dir);
        fs::write(dir.join("placement.v1"), &placement).unwrap();
        fs::write(dir.join("members.v1"), &members).unwrap();
        if let Some((generation, fingerprint)) = receipt {
            open(&dir)
                .accept_placement(generation, fingerprint)
                .unwrap();
        }
        if receipt == exact {
            let path = dir.join("placement.v1");
            let reader = fs::File::open(&path).unwrap();
            reader.try_lock_shared().unwrap();
            stop(
                root.start(router(&dir, "1"), START)
                    .expect("reopen exact authority"),
            );
            stop(
                root.start(current(&dir), START)
                    .expect("reopen without static arguments"),
            );
            drop(reader);
            fs::write(&path, b"invalid layout").unwrap();
            refuse(&root, router(&dir, "1"), &dir, "malformed placement");
            fs::write(&path, &placement).unwrap();
            let detached = dir.join("detached-placement");
            fs::rename(&path, &detached).unwrap();
            refuse(&root, router(&dir, "1"), &dir, "missing placement");
            symlink(&detached, &path).unwrap();
            refuse(&root, router(&dir, "1"), &dir, "symlinked placement");
            fs::remove_file(&path).unwrap();
            fs::rename(detached, path).unwrap();
        } else {
            assert!(refuse(&root, router(&dir, "1"), &dir, name).contains("membership receipt"));
            assert!(refuse(&root, current(&dir), &dir, name).contains("membership receipt"));
        }
        assert_eq!(open(&dir).placement_receipt().unwrap(), receipt);
        assert_eq!(fs::read(dir.join("members.v1")).unwrap(), members);
        assert_eq!(
            fs::read_to_string(dir.join("placement.v1")).unwrap(),
            placement
        );
    }
}
