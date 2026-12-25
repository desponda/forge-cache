use super::*;
use std::ffi::OsStr;

#[test]
fn exact_positional_contract() {
    let args = |raw: &[&str]| raw.iter().map(OsString::from).collect::<Vec<_>>();
    assert_eq!(
        paths(args(&[
            "./etcd",
            "bin/etcdctl",
            "path with spaces/forge",
            "./probe"
        ]))
        .unwrap(),
        ["./etcd", "bin/etcdctl", "path with spaces/forge", "./probe"].map(PathBuf::from)
    );
    for bad in [
        vec![],
        vec!["etcd", "etcdctl", "forge"],
        vec!["etcd", "etcdctl", "forge", ""],
        vec!["etcd", "etcdctl", "forge", "probe", "extra"],
    ] {
        assert_eq!(paths(args(&bad)).unwrap_err().to_string(), USAGE);
    }
}

#[test]
fn exact_forge_and_probe_commands() {
    let config = Path::new("/tmp/private root/quorum.conf");
    assert_eq!(
        init_args(config, [101, 102, 103], [104, 105, 106]),
        [
            "quorum-init",
            "/tmp/private root/quorum.conf",
            "101,102,103",
            "104,105,106"
        ]
        .map(OsString::from)
    );
    assert_eq!(
        owner_args(Path::new("/tmp/private root/owner-1")),
        ["/tmp/private root/owner-1", "0"].map(OsString::from)
    );
    assert_eq!(
        router_args(config),
        ["quorum-router", "/tmp/private root/quorum.conf", "0"].map(OsString::from)
    );
    for (mode, name, first, count) in [
        (Probe::Seed, "seed", 0, 12),
        (Probe::Seed, "seed", 12, 12),
        (Probe::Verify, "verify", 0, 24),
        (Probe::Unavailable, "unavailable", 24, 4),
        (Probe::ReadOnly, "read-only", 0, 24),
    ] {
        assert_eq!(
            mode.args(1234, first, count),
            [
                name.into(),
                "1234".into(),
                first.to_string(),
                count.to_string()
            ]
        );
    }
}

#[test]
fn etcd_member_has_private_explicit_topology() {
    let members = [
        Member {
            name: "m1",
            client: 1001,
            peer: 2001,
        },
        Member {
            name: "m2",
            client: 1002,
            peer: 2002,
        },
        Member {
            name: "m3",
            client: 1003,
            peer: 2003,
        },
    ];
    let args = etcd_args(
        members[1],
        members,
        Path::new("/tmp/private root/m2"),
        "private-token",
    );
    let expected = [
        "--name",
        "m2",
        "--listen-peer-urls",
        "http://127.0.0.1:2002",
        "--initial-advertise-peer-urls",
        "http://127.0.0.1:2002",
        "--listen-client-urls",
        "http://127.0.0.1:1002",
        "--advertise-client-urls",
        "http://127.0.0.1:1002",
        "--initial-cluster",
        "m1=http://127.0.0.1:2001,m2=http://127.0.0.1:2002,m3=http://127.0.0.1:2003",
        "--initial-cluster-state",
        "new",
        "--initial-cluster-token",
        "private-token",
        "--log-level",
        "warn",
        "--quota-backend-bytes",
        "16777216",
        "--max-wals",
        "2",
        "--max-snapshots",
        "2",
        "--data-dir",
        "/tmp/private root/m2",
    ];
    assert_eq!(args, expected.map(OsStr::new));
    assert_eq!(
        health_args(1002),
        [
            "--endpoints=http://127.0.0.1:1002",
            "--dial-timeout=1s",
            "--command-timeout=2s",
            "endpoint",
            "health"
        ]
        .map(String::from)
    );
}

#[test]
fn readiness_rejects_bad_address_and_unbound_port() {
    assert_eq!(process::ready_port(b"127.0.0.1:321").unwrap(), 321);
    assert_eq!(
        process::ready_port(b"127.0.0.1:321 inventory=127.0.0.1:322").unwrap(),
        321
    );
    for line in [
        "",
        "127.0.0.1:0",
        "0.0.0.0:321",
        "127.0.0.2:321",
        "[::1]:321",
        "ready 127.0.0.1:321",
    ] {
        assert_eq!(
            process::ready_port(line.as_bytes()).unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
    }
}

#[test]
fn proc_lookup_rejects_wildcard_nonlistening_and_wrong_port() {
    let table = "sl local_address rem_address st tx_queue tr retrnsmt uid timeout inode\n\
      0: 00000000:04D2 00000000:0000 0A 00000000:00000000 00:00000000 00000000 0 0 51\n\
      1: 0100007F:04D2 0100007F:1010 01 00000000:00000000 00:00000000 00000000 0 0 52\n\
      2: 0100007F:04D3 00000000:0000 0A 00000000:00000000 00:00000000 00000000 0 0 53\n";
    assert_eq!(process::listener_inode(table, 1234), None);
    assert_eq!(process::listener_inode(table, 1235), Some("53"));
    assert_eq!(process::listener_inode(table, 1236), None);
}
