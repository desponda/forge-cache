//! Real startup boundaries for the opt-in large-object authority.
#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

#[allow(dead_code)]
mod support;

use forge_service::store::Store;
use std::{
    fs,
    net::{Ipv4Addr, TcpListener},
    path::Path,
    process::Command,
    time::Duration,
};
use support::{Service, TestRoot};

const SPOOL: &str = "FORGE_CLUSTER_SPOOL_DIR";
const LARGE: &str = "FORGE_LARGE_BLOBS";
const ACKS: &str = "FORGE_MIRROR_ACKS";
const STRICT: &str = "FORGE_REQUIRE_EXISTING_STORE";
const SLOW_FALLBACK: &str = "FORGE_CLUSTER_READ_FALLBACK";
const MAX_BYTES: u64 = 16 << 20;
const START: Duration = Duration::from_secs(10);
const STOP: Duration = Duration::from_secs(5);

fn start(root: &TestRoot, command: Command, case: &str) -> Service {
    root.start(command, START)
        .unwrap_or_else(|error| panic!("{case}: {error}"))
}

fn stop(mut service: Service) {
    let exit = service.terminate(STOP).expect("stop fixture service");
    assert!(exit.status.success(), "{exit:?}");
}

fn refuse(root: &TestRoot, command: Command, case: &str) {
    let Err(error) = root.start(command, START) else {
        panic!("{case}: unexpected service readiness");
    };
    assert!(error.cleanup_error.is_none(), "{case}: {error}");
    let exit = error
        .exit
        .expect("startup must exit before reporting readiness");
    assert_eq!(exit.status.code(), Some(1), "{case}: {exit:?}");
    assert!(exit.stdout.is_empty(), "{case}: {exit:?}");
}

fn owner_command(root: &TestRoot, dir: &Path, port: u16, large: bool, strict: bool) -> Command {
    let mut command = root.owner(dir, port);
    command.env(LARGE, if large { "1" } else { "0" });
    if strict {
        command.env(STRICT, "1");
    }
    command
}

fn authority_command(
    root: &TestRoot,
    dir: &Path,
    groups: &[[u16; 3]],
    scratch: Option<&Path>,
    acks: u8,
    strict: bool,
) -> Command {
    let mut command = root.router(dir, 0, groups);
    command.env(ACKS, acks.to_string());
    if let Some(scratch) = scratch {
        command.env(SPOOL, scratch);
    }
    if strict {
        command.env(STRICT, "1");
    }
    command
}

fn scratch_empty(scratch: &Path) {
    assert!(fs::read_dir(scratch).unwrap().next().is_none());
}

fn unbound(dir: &Path) {
    for file in ["members.v1", "members.pending"] {
        assert!(!dir.join(file).try_exists().unwrap(), "unexpected {file}");
    }
    if dir.join("index.v1.redb").try_exists().unwrap() {
        let store = Store::open_existing(dir, MAX_BYTES, 1024, 4096).unwrap();
        assert!(store.placement_receipt().unwrap().is_none());
    }
}

#[derive(Debug, PartialEq, Eq)]
struct Receipt {
    layout: Vec<u8>,
    members: Vec<u8>,
    accepted: (u64, [u8; 32]),
}

impl Receipt {
    // Read the action database only with the authority stopped. The files
    // and the accepted fingerprint must agree across every refused restart.
    fn read(dir: &Path) -> Self {
        assert!(!dir.join("members.pending").try_exists().unwrap());
        let layout = fs::read(dir.join("placement.v1")).unwrap();
        let members = fs::read(dir.join("members.v1")).unwrap();
        let store = Store::open_existing(dir, MAX_BYTES, 1024, 4096).unwrap();
        let accepted = store
            .placement_receipt()
            .unwrap()
            .expect("accepted placement");
        assert_eq!(accepted.0, 1);
        Self {
            layout,
            members,
            accepted,
        }
    }
}

#[test]
fn spool_setting_rejects_an_ordinary_owner_before_store_or_listener() {
    let root = TestRoot::new().unwrap();
    let cluster = root.store("cluster").unwrap();
    let scratch = root.store("scratch").unwrap();
    let port = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    // TestRoot runs the child inside its root. This literal two-argument
    // owner command used to pass a guard that checked only argv[1].
    let mut command = root.owner(Path::new("cluster"), port);
    command.env(SPOOL, &scratch);

    refuse(&root, command, "spool setting on ordinary owner CLI");
    assert!(fs::read_dir(&cluster).unwrap().next().is_none());
    scratch_empty(&scratch);
    assert!(TcpListener::bind((Ipv4Addr::LOCALHOST, port)).is_ok());
}

#[test]
fn large_authority_rejects_slow_fallback_before_contacting_owners() {
    let root = TestRoot::new().unwrap();
    let scratch = root.store("scratch").unwrap();
    let listeners = std::array::from_fn::<_, 3, _>(|_| {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        listener.set_nonblocking(true).unwrap();
        listener
    });
    let ports = listeners
        .each_ref()
        .map(|listener| listener.local_addr().unwrap().port());
    let dir = root.store("large-authority").unwrap();
    let mut command = authority_command(&root, &dir, &[ports], Some(&scratch), 3, false);
    command.env(SLOW_FALLBACK, "1");

    let Err(error) = root.start(command, START) else {
        panic!("large authority unexpectedly accepted slow fallback");
    };
    assert!(error.cleanup_error.is_none(), "{error}");
    let exit = error.exit.expect("startup must fail before readiness");
    assert_eq!(exit.status.code(), Some(1), "{exit:?}");
    assert!(exit.stdout.is_empty(), "{exit:?}");
    assert!(
        exit.stderr.to_ascii_lowercase().contains("fallback"),
        "expected an explicit fallback incompatibility error: {exit:?}"
    );
    for listener in &listeners {
        assert_eq!(
            listener.accept().unwrap_err().kind(),
            std::io::ErrorKind::WouldBlock,
            "router contacted an owner before refusing the configuration"
        );
    }
    unbound(&dir);
    scratch_empty(&scratch);
}

#[test]
fn large_authority_refuses_incompatible_startup_and_preserves_its_receipt() {
    let root = TestRoot::new().unwrap();
    let scratch = root.store("scratch").unwrap().canonicalize().unwrap();
    let independent_scratch = root
        .store("independent-scratch")
        .unwrap()
        .canonicalize()
        .unwrap();
    let absent_scratch = root.path().join("no-such-scratch");
    let dedicated_dirs =
        std::array::from_fn::<_, 3, _>(|i| root.store(&format!("large-{i}")).unwrap());
    let normal_dirs =
        std::array::from_fn::<_, 3, _>(|i| root.store(&format!("normal-{i}")).unwrap());
    let [first, second, third] = dedicated_dirs.each_ref().map(|dir| {
        start(
            &root,
            owner_command(&root, dir, 0, true, false),
            "dedicated owner",
        )
    });
    let normal = normal_dirs.each_ref().map(|dir| {
        start(
            &root,
            owner_command(&root, dir, 0, false, false),
            "ordinary owner",
        )
    });
    let large = [&first, &second, &third].map(|owner| owner.ready.address.port());
    let regular = normal.each_ref().map(|owner| owner.ready.address.port());
    let mixed = [large[0], regular[1], large[2]];

    let direct = root.store("direct").unwrap();
    let mut command = owner_command(&root, &direct, 0, true, false);
    command.env(SPOOL, &scratch);
    refuse(&root, command, "spool on direct owner");

    for (case, groups, spool, acks) in [
        (
            "missing-scratch",
            vec![large],
            Some(absent_scratch.as_path()),
            3,
        ),
        ("missing-triples", vec![], Some(scratch.as_path()), 3),
        ("invalid-acks", vec![large], Some(scratch.as_path()), 1),
        ("mixed-two-acks", vec![mixed], Some(scratch.as_path()), 2),
        ("mixed-owners", vec![mixed], Some(scratch.as_path()), 3),
        ("ordinary-owners", vec![regular], Some(scratch.as_path()), 3),
        ("ordinary-enrollment", vec![large], None, 3),
    ] {
        let dir = root.store(case).unwrap();
        refuse(
            &root,
            authority_command(&root, &dir, &groups, spool, acks, false),
            case,
        );
        unbound(&dir);
        scratch_empty(&scratch);
    }
    assert!(!absent_scratch.try_exists().unwrap());

    let rejected = root.store("large-edge-repair").unwrap();
    let mut delegated = authority_command(&root, &rejected, &[large], Some(&scratch), 2, false);
    delegated.env("FORGE_EDGE_REPAIR", "1");
    refuse(&root, delegated, "large cluster cannot delegate repairs");
    unbound(&rejected);
    scratch_empty(&scratch);

    let dir = root.store("large-authority").unwrap();
    let launch =
        |spool, acks, strict| authority_command(&root, &dir, &[large], spool, acks, strict);
    let authority = start(
        &root,
        launch(Some(&scratch), 3, false),
        "fresh large authority",
    );
    let competing = root.store("competing-dedicated-authority").unwrap();
    let contender = |spool| authority_command(&root, &competing, &[large], Some(spool), 3, false);
    refuse(
        &root,
        contender(&scratch),
        "second authority using leased scratch",
    );
    unbound(&competing);
    stop(start(
        &root,
        contender(&independent_scratch),
        "second authority with independent scratch",
    ));
    stop(authority);
    scratch_empty(&scratch);
    scratch_empty(&independent_scratch);
    let receipt = Receipt::read(&dir);

    let ordinary = root.store("normal-authority").unwrap();
    let ordinary_launch =
        |spool, strict| authority_command(&root, &ordinary, &[regular], spool, 3, strict);
    stop(start(
        &root,
        ordinary_launch(None, false),
        "fresh ordinary authority",
    ));
    let ordinary_receipt = Receipt::read(&ordinary);
    refuse(
        &root,
        ordinary_launch(Some(&scratch), true),
        "large mode on existing ordinary authority",
    );
    assert_eq!(Receipt::read(&ordinary), ordinary_receipt);
    refuse(
        &root,
        launch(None, 3, true),
        "ordinary mode on existing large authority",
    );
    assert_eq!(Receipt::read(&dir), receipt);
    refuse(
        &root,
        authority_command(&root, &dir, &[], Some(&scratch), 3, true),
        "strict large reopen without explicit triples",
    );
    assert_eq!(Receipt::read(&dir), receipt);

    stop(second);
    let original_id = Store::open_large(&dedicated_dirs[1], MAX_BYTES, 1024, 4096, true)
        .unwrap()
        .member_id()
        .unwrap()
        .unwrap();
    refuse(
        &root,
        launch(Some(&scratch), 3, false),
        "large startup without strict reopen and with an absent member",
    );
    assert_eq!(Receipt::read(&dir), receipt);
    let fresh = root.store("fresh-with-owner-offline").unwrap();
    refuse(
        &root,
        authority_command(&root, &fresh, &[large], Some(&scratch), 3, false),
        "fresh large enrollment with an absent member",
    );
    unbound(&fresh);

    stop(start(
        &root,
        launch(Some(&scratch), 2, true),
        "large two-ack restart with one member offline",
    ));
    assert_eq!(Receipt::read(&dir), receipt);
    stop(first);
    refuse(
        &root,
        launch(Some(&scratch), 2, true),
        "large two-ack restart with two absent members",
    );
    refuse(
        &root,
        launch(Some(&scratch), 3, true),
        "strict large reopen with two absent members",
    );
    assert_eq!(Receipt::read(&dir), receipt);
    let first = start(
        &root,
        owner_command(&root, &dedicated_dirs[0], large[0], true, true),
        "first dedicated owner reopened",
    );

    let unpinned = root.store("unpinned-owner").unwrap();
    let mut command = owner_command(&root, &unpinned, large[1], false, false);
    command.env("FORGE_RETENTION", "fifo");
    let without_identity = start(&root, command, "owner without a replica identity");
    refuse(
        &root,
        launch(Some(&scratch), 3, true),
        "strict large reopen with an unpinned member",
    );
    assert_eq!(Receipt::read(&dir), receipt);
    stop(without_identity);
    assert_eq!(
        Store::open_existing(&unpinned, MAX_BYTES, 1024, 4096)
            .unwrap()
            .member_id()
            .unwrap(),
        None
    );

    let replacement = root.store("different-large-owner").unwrap();
    let mut store = Store::open_large(&replacement, MAX_BYTES, 1024, 4096, false).unwrap();
    let replacement_id = store.ensure_member_id().unwrap();
    assert_ne!(replacement_id, original_id);
    drop(store);
    let wrong = start(
        &root,
        owner_command(&root, &replacement, large[1], true, true),
        "different dedicated owner on the enrolled port",
    );
    refuse(
        &root,
        launch(Some(&scratch), 3, true),
        "strict large reopen with a changed member",
    );
    assert_eq!(Receipt::read(&dir), receipt);
    stop(wrong);

    let second = start(
        &root,
        owner_command(&root, &dedicated_dirs[1], large[1], true, true),
        "original dedicated owner reopened",
    );
    stop(start(
        &root,
        launch(Some(&scratch), 3, true),
        "strict authority with original pinned owners",
    ));
    assert_eq!(Receipt::read(&dir), receipt);
    scratch_empty(&scratch);
    [first, second, third]
        .into_iter()
        .chain(normal)
        .for_each(stop);
}
