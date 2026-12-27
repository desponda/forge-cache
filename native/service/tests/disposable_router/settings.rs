use super::*;
use sha2::{Digest, Sha256};
use std::{
    fs::{self, File},
    io::Read,
    net::{Ipv4Addr, TcpListener},
    os::unix::fs::MetadataExt,
    path::PathBuf,
};

const BYTES: &str = "FORGE_FRONTEND_RAM_BYTES";
const ADMISSION: &str = "FORGE_FRONTEND_RAM_ADMISSION";
const COALESCE: &str = "FORGE_FRONTEND_RAM_COALESCE";

fn command(role: &str, args: &[&str]) -> Command {
    let mut command = cli();
    command.arg(role).args(args);
    command
}

fn setup(role: &str, args: &[&str]) {
    let output = process::output(&mut command(role, args), START, 4096).unwrap();
    assert!(output.status.success(), "{role}: {output:?}");
}

fn refused(command: &mut Command, reason: &str) {
    let output = process::output(command, START, 4096)
        .unwrap_or_else(|error| panic!("{command:?}: {error}"));
    assert_eq!(output.status.code(), Some(1), "{command:?}: {output:?}");
    assert!(output.stdout.is_empty(), "{command:?}: {output:?}");
    assert!(
        String::from_utf8_lossy(&output.stderr).contains(reason),
        "{command:?}: {output:?}"
    );
}

#[derive(Debug, Eq, PartialEq)]
struct Entry {
    path: PathBuf,
    inode: u64,
    mode: u32,
    modified: (i64, i64),
    digest: Option<[u8; 32]>,
}

fn snapshot(dir: &Path) -> Vec<Entry> {
    const FILE_LIMIT: u64 = 16 << 20;
    let mut entries = Vec::new();
    let mut pending = vec![dir.to_path_buf()];
    while let Some(path) = pending.pop() {
        let metadata = path.symlink_metadata().unwrap();
        let digest = if metadata.is_dir() {
            for child in fs::read_dir(&path).unwrap() {
                pending.push(child.unwrap().path());
                assert!(entries.len() + pending.len() <= 32);
            }
            None
        } else {
            assert!(metadata.is_file(), "{path:?}");
            let mut bytes = Vec::new();
            File::open(&path)
                .unwrap()
                .take(FILE_LIMIT + 1)
                .read_to_end(&mut bytes)
                .unwrap();
            assert!(bytes.len() as u64 <= FILE_LIMIT, "{path:?}");
            Some(Sha256::digest(&bytes).into())
        };
        entries.push(Entry {
            path,
            inode: metadata.ino(),
            mode: metadata.mode(),
            modified: (metadata.mtime(), metadata.mtime_nsec()),
            digest,
        });
    }
    entries.sort_unstable_by(|a, b| a.path.cmp(&b.path));
    entries
}

#[test]
fn disposable_ram_settings_are_validated_before_startup_or_mutation() {
    let root = TestRoot::new().unwrap();
    let [cas, authority, fresh, a, b] =
        ["cas", "authority", "fresh", "a", "b"].map(|name| root.store(name).unwrap());
    let cas_pin = prepare(&cas);
    let mut backend = owner(&root, &cas, 0);
    let cas_port = backend.ready.address.port().to_string();
    let authority = authority.to_str().unwrap();
    let fresh = fresh.to_str().unwrap();
    let [a_pin, b_pin] = [prepare(&a), prepare(&b)];
    let [a, b] = [a.to_str().unwrap(), b.to_str().unwrap()];
    let ports = [(); 2].map(|()| TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap());
    let [port_a, port_b] = ports
        .each_ref()
        .map(|socket| socket.local_addr().unwrap().port().to_string());
    let cas_members = format!("{cas_port}={cas_pin}");
    let action_members = format!("{port_a}={a_pin},{port_b}={b_pin}");
    let map = root.path().join("fixed.layout");
    let unused = root.path().join("unused.layout");
    let map = map.to_str().unwrap();

    setup("disposable-init", &[authority, &cas_port]);
    setup("disposable-layout", &[map, &cas_members, &action_members]);
    setup("disposable-bind", &[map, &port_a, a]);
    drop(ports);
    assert!(backend.terminate(START).unwrap().status.success());

    let serving = [("disposable-router", authority), ("disposable-edge", map)];
    // Establish that both original inputs can actually start with caching off.
    for (role, path) in serving {
        let mut start = command(role, &[path, "0"]);
        start
            .env(BYTES, "0")
            .env(ADMISSION, "second-hit")
            .env(COALESCE, "1");
        let mut service = root.start(start, START).unwrap();
        assert!(service.terminate(START).unwrap().status.success());
    }

    let roster = fs::read(Path::new(authority).join("placement.v1")).unwrap();
    let fingerprint = format!("{:x}", Sha256::digest(&roster));
    let non_public: [(&str, &[&str]); 7] = [
        ("disposable-init", &[fresh, &cas_port]),
        (
            "disposable-layout",
            &[unused.to_str().unwrap(), &cas_members, &action_members],
        ),
        ("disposable-bind", &[map, &port_b, b]),
        ("disposable-actions", &[map, &port_a, a]),
        ("disposable-capacity", &[authority]),
        ("disposable-edge-capacity", &[map]),
        (
            "disposable-replace",
            &[authority, "1", &fingerprint, "0", &cas_pin, &b_pin],
        ),
    ];
    let before = snapshot(root.path());
    for (role, args) in non_public {
        for (setting, value) in [(BYTES, "0"), (ADMISSION, "second-hit"), (COALESCE, "1")] {
            refused(
                command(role, args)
                    .current_dir(root.path())
                    .env(setting, value),
                &format!("{setting} is unsupported for {role}"),
            );
            assert_eq!(snapshot(root.path()), before, "{role} {setting}");
        }
    }

    for (role, path) in serving {
        let unknown = "FORGE_FRONTEND_RAM_UNKNOWN";
        refused(
            command(role, &[path, "0"])
                .current_dir(root.path())
                .env(unknown, "1"),
            &format!("{unknown} is unsupported for {role}"),
        );
        assert_eq!(snapshot(root.path()), before, "{role} {unknown}");
        for (setting, value, reason) in [
            (BYTES, "268435457", "must be between 0 and 268435456"),
            (BYTES, "-1", "must be an unsigned integer"),
            (ADMISSION, "second", "must be first-hit or second-hit"),
            (COALESCE, "2", "must be 0 or 1"),
        ] {
            refused(
                command(role, &[path, "0"])
                    .current_dir(root.path())
                    .env(BYTES, "0")
                    .env(setting, value),
                &format!("{setting} {reason}"),
            );
            assert_eq!(snapshot(root.path()), before, "{role} {setting}");
        }
    }
}
