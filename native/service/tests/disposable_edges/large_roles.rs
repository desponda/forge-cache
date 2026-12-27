//! Exercise fixed-roster large profile and spool admission through the CLI.
use super::*;
use forge_service::store::Store;
use std::{
    fs,
    os::unix::fs::{PermissionsExt, symlink},
};

fn layout(verb: &str, file: &Path, blobs: &str, actions: &str) -> Command {
    let mut cmd = command();
    cmd.arg(verb).arg(file).arg(blobs).arg(actions);
    cmd
}

fn edge_command(file: &Path, spool: Option<&Path>) -> Command {
    let mut cmd = command();
    cmd.arg("disposable-edge").arg(file).arg("0");
    if let Some(dir) = spool {
        cmd.arg("--spool").arg(dir);
    }
    cmd
}

fn action_command(verb: &str, file: &Path, port: u16, dir: &Path) -> Command {
    let mut cmd = command();
    cmd.arg(verb).arg(file).arg(port.to_string()).arg(dir);
    cmd
}

fn refused(cmd: &mut Command) {
    let result = process::output(cmd, START, 8192)
        .unwrap_or_else(|error| panic!("refused command {cmd:?}: {error}"));
    assert_eq!(result.status.code(), Some(1), "{cmd:?}: {result:?}");
    assert!(result.stdout.is_empty(), "{cmd:?}: {result:?}");
    assert!(!result.stderr.is_empty(), "{cmd:?}: {result:?}");
}

fn assert_empty(dir: &Path) {
    assert!(
        fs::read_dir(dir).unwrap().next().is_none(),
        "unexpected spool entry in {dir:?}"
    );
}

fn binding(dir: &Path) -> (u64, [u8; 32]) {
    let store = Store::open_existing(dir, 16 << 20, 1024, 4096).expect("strict action store");
    store
        .placement_receipt()
        .expect("valid placement binding")
        .expect("bound action store")
}

#[test]
fn disposable_large_requires_typed_owners_private_spools_and_exact_action_binding() {
    let root = TestRoot::new().unwrap();
    let [small_dir, large_dir, ac_a, ac_b] =
        ["small", "large", "ac-a", "ac-b"].map(|name| root.store(name).unwrap());
    let small_pin = prepare(&small_dir);
    let large_pin = setup(
        command()
            .args(["prepare-member", "--large"])
            .arg(&large_dir),
    );
    let large_pin = large_pin.strip_suffix('\n').expect("large member pin");
    assert_eq!(large_pin.len(), 64);
    assert_ne!(large_pin, small_pin);
    let ac_pins = [&ac_a, &ac_b].map(|dir| prepare(dir));
    let [small_socket, large_socket, ac_socket_a, ac_socket_b] = restart_ports::reserve().unwrap();
    let ac_ports = [&ac_socket_a, &ac_socket_b].map(|socket| socket.local_addr().unwrap().port());
    let actions = member_list(ac_ports, &ac_pins);

    let small_port = restart_ports::release(small_socket);
    let large_port = restart_ports::release(large_socket);
    let small_owner = owner(&root, &small_dir, small_port);
    let mut start_large = command();
    start_large
        .arg(&large_dir)
        .arg(large_port.to_string())
        .env("FORGE_LARGE_BLOBS", "1")
        .env("FORGE_REQUIRE_EXISTING_STORE", "1");
    let large_owner = root
        .start(start_large, START)
        .expect("strict large CAS owner");
    assert_eq!(large_owner.ready.address.port(), large_port);

    let small_members = format!("{small_port}={small_pin}");
    let large_members = format!("{large_port}={large_pin}");
    let wrong_pin = format!("{large_port}={small_pin}");
    let large = root.path().join("large.layout");
    for bad in [&small_members, &wrong_pin] {
        refused(&mut layout(
            "disposable-large-layout",
            &large,
            bad,
            &actions,
        ));
        assert_eq!(
            large.symlink_metadata().unwrap_err().kind(),
            ErrorKind::NotFound,
            "failed enrollment published a layout"
        );
    }
    setup(&mut layout(
        "disposable-large-layout",
        &large,
        &large_members,
        &actions,
    ));

    let standard = root.path().join("standard.layout");
    setup(&mut layout(
        "disposable-layout",
        &standard,
        &small_members,
        &actions,
    ));
    let spool = root.store("spool").unwrap().canonicalize().unwrap();
    refused(&mut edge_command(&standard, Some(&spool)));
    assert_empty(&spool);
    // The same standard layout remains usable through its stock invocation.
    stop(root.start(edge_command(&standard, None), START).unwrap());
    refused(&mut edge_command(&large, None));

    let public = root.store("public-spool").unwrap().canonicalize().unwrap();
    fs::set_permissions(&public, fs::Permissions::from_mode(0o755)).unwrap();
    let occupied = root
        .store("occupied-spool")
        .unwrap()
        .canonicalize()
        .unwrap();
    let sentinel = occupied.join("existing");
    fs::write(&sentinel, b"preserve").unwrap();
    let symlink_path = spool.with_file_name("linked-spool");
    symlink(&spool, &symlink_path).unwrap();
    let traversing = spool.join("../spool");
    for invalid in [&public, &occupied, &symlink_path, &traversing] {
        refused(&mut edge_command(&large, Some(invalid)));
    }
    refused(edge_command(&large, Some(Path::new("spool"))).current_dir(spool.parent().unwrap()));
    assert_eq!(fs::read(&sentinel).unwrap(), b"preserve");
    assert_empty(&public);
    assert_empty(&spool);

    let first = root
        .start(edge_command(&large, Some(&spool)), START)
        .expect("large edge on canonical private spool");
    refused(&mut edge_command(&large, Some(&spool)));
    let alternate = root.store("second-spool").unwrap().canonicalize().unwrap();
    stop(
        root.start(edge_command(&large, Some(&alternate)), START)
            .expect("second edge on separate spool"),
    );
    stop(first);
    stop(
        root.start(edge_command(&large, Some(&spool)), START)
            .expect("reuse empty spool after clean stop"),
    );
    assert_empty(&spool);
    assert_empty(&alternate);

    // The ordered ports and pins are identical. Changing only the profile
    // must still change the identity used by a bound action store.
    let same_roster = root.path().join("same-roster-standard.layout");
    setup(&mut layout(
        "disposable-layout",
        &same_roster,
        &large_members,
        &actions,
    ));
    let ac_port = restart_ports::release(ac_socket_a);
    setup(&mut action_command(
        "disposable-bind",
        &large,
        ac_port,
        &ac_a,
    ));
    let original = binding(&ac_a);
    assert_eq!(original.0, 1);
    for verb in ["disposable-bind", "disposable-actions"] {
        refused(&mut action_command(verb, &same_roster, ac_port, &ac_a));
        assert_eq!(binding(&ac_a), original, "{verb} changed the binding");
    }
    stop(authority(&root, &large, ac_port, &ac_a));
    drop(ac_socket_b);
    stop(large_owner);
    stop(small_owner);
}
