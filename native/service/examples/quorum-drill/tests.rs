use super::*;
use std::ffi::OsStr;

#[test]
fn exact_positional_contract() {
    let args = |raw: &[&str]| raw.iter().map(OsString::from).collect::<Vec<_>>();
    assert_eq!(
        invocation(args(&[
            "./etcd",
            "bin/etcdctl",
            "path with spaces/forge",
            "./probe"
        ]))
        .unwrap()
        .0,
        ["./etcd", "bin/etcdctl", "path with spaces/forge", "./probe"].map(PathBuf::from)
    );
    let base = ["etcd", "etcdctl", "forge", "probe"];
    assert_eq!(invocation(args(&base)).unwrap().1, Mode::Basic);
    for (flag, mode) in [
        ("--cold-recovery", Mode::Cold),
        ("--endpoint-failover", Mode::Endpoint),
        ("--endpoint-mid-read", Mode::MidRead),
    ] {
        let mut input = args(&base);
        input.push(flag.into());
        assert_eq!(invocation(input.clone()).unwrap().1, mode);
        input.push("--endpoint-failover".into());
        assert!(invocation(input).is_err());
    }
    for bad in [
        vec![],
        vec!["etcd", "etcdctl", "forge"],
        vec!["etcd", "etcdctl", "forge", ""],
        vec!["etcd", "etcdctl", "forge", "probe", "extra"],
        vec![
            "etcd",
            "etcdctl",
            "forge",
            "probe",
            "--cold-recovery",
            "--cold-recovery",
        ],
    ] {
        assert_eq!(invocation(args(&bad)).unwrap_err().to_string(), USAGE);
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
        owner_args(Path::new("/tmp/private root/owner-1"), 0),
        ["/tmp/private root/owner-1", "0"].map(OsString::from)
    );
    assert_eq!(
        router_args(config, 0),
        ["quorum-router", "/tmp/private root/quorum.conf", "0"].map(OsString::from)
    );
    for (mode, name, first, count) in [
        (Probe::Seed, "seed", 0, 12),
        (Probe::Seed, "seed", 12, 12),
        (Probe::Verify, "verify", 0, 24),
        (Probe::Unavailable, "unavailable", 24, 4),
        (Probe::Missing, "missing", 24, 4),
        (Probe::Missing, "missing", COMPANION_FIRST, 24),
        (Probe::ReadOnly, "read-only", 0, 24),
        (Probe::OwnerOutage, "owner-outage", 0, OUTAGE_COUNT),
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
fn owner_outage_receipt_requires_every_refusal() {
    const OUTAGE: &str = concat!(
        r#"{"count":2,"first":0,"missing_records":0,"mode":"owner-outage","port":3214,"refused_action_reads":2,"refused_action_updates":2,"refused_blob_writes":6,"refused_first":0,"retryable_presence_probes":8,"schema":"forge-quorum-probe-v1","verified_bytes":0,"verified_records":0}"#,
        "\n"
    );
    let check = |receipt: &str| Probe::OwnerOutage.receipt(receipt.as_bytes(), 3214, 0, 2);
    assert!(check(OUTAGE).is_ok());
    for field in [
        "refused_action_reads",
        "refused_action_updates",
        "refused_blob_writes",
        "retryable_presence_probes",
    ] {
        let mut receipt: serde_json::Value = serde_json::from_str(OUTAGE).unwrap();
        receipt[field] = 0.into();
        assert!(check(&format!("{receipt}\n")).is_err(), "{field}");
    }
}

#[test]
fn receipts_bind_both_recovery_ranges_and_the_router_port() {
    const MINORITY_MISSING: &str = concat!(
        r#"{"count":4,"first":24,"missing_records":4,"mode":"missing","port":3214,"refused_action_reads":0,"refused_action_updates":0,"refused_blob_writes":0,"refused_first":null,"retryable_presence_probes":0,"schema":"forge-quorum-probe-v1","verified_bytes":0,"verified_records":0}"#,
        "\n"
    );
    const COMPANION_MISSING: &str = concat!(
        r#"{"count":24,"first":2147483648,"missing_records":24,"mode":"missing","port":3215,"refused_action_reads":0,"refused_action_updates":0,"refused_blob_writes":0,"refused_first":null,"retryable_presence_probes":0,"schema":"forge-quorum-probe-v1","verified_bytes":0,"verified_records":0}"#,
        "\n"
    );
    let check = |input: &str, port, first, count| {
        Probe::Missing.receipt(input.as_bytes(), port, first, count)
    };
    assert!(check(MINORITY_MISSING, 3214, 24, 4).is_ok());
    assert!(check(COMPANION_MISSING, 3215, COMPANION_FIRST, 24).is_ok());
    assert!(check(MINORITY_MISSING, 3214, 24, 3).is_err());
    assert!(check(COMPANION_MISSING, 3214, COMPANION_FIRST, 24).is_err());
    assert!(check(COMPANION_MISSING, 3215, 0, 24).is_err());
    assert!(
        check(
            &COMPANION_MISSING.replace(r#""missing_records":24"#, r#""missing_records":23"#),
            3215,
            COMPANION_FIRST,
            24
        )
        .is_err()
    );
    assert!(check(&format!("noise\n{MINORITY_MISSING}"), 3214, 24, 4).is_err());
    assert!(check(MINORITY_MISSING.trim_end(), 3214, 24, 4).is_err());
}

#[test]
fn receipts_require_exact_verified_bytes_and_refusal_counts() {
    const VERIFY: &str = concat!(
        r#"{"count":24,"first":0,"missing_records":0,"mode":"verify","port":3215,"refused_action_reads":0,"refused_action_updates":0,"refused_blob_writes":0,"refused_first":null,"retryable_presence_probes":0,"schema":"forge-quorum-probe-v1","verified_bytes":4052147,"verified_records":24}"#,
        "\n"
    );
    const READ_ONLY: &str = concat!(
        r#"{"count":24,"first":0,"missing_records":0,"mode":"read-only","port":3214,"refused_action_reads":0,"refused_action_updates":24,"refused_blob_writes":72,"refused_first":2147483648,"retryable_presence_probes":96,"schema":"forge-quorum-probe-v1","verified_bytes":4052147,"verified_records":24}"#,
        "\n"
    );
    const UNAVAILABLE: &str = concat!(
        r#"{"count":4,"first":24,"missing_records":0,"mode":"unavailable","port":3214,"refused_action_reads":4,"refused_action_updates":4,"refused_blob_writes":12,"refused_first":24,"retryable_presence_probes":0,"schema":"forge-quorum-probe-v1","verified_bytes":0,"verified_records":0}"#,
        "\n"
    );
    assert!(
        Probe::ReadOnly
            .receipt(READ_ONLY.as_bytes(), 3214, 0, 24)
            .is_ok()
    );
    assert!(
        Probe::Unavailable
            .receipt(UNAVAILABLE.as_bytes(), 3214, 24, 4)
            .is_ok()
    );
    assert!(
        Probe::Verify
            .receipt(VERIFY.as_bytes(), 3215, 0, 24)
            .is_ok()
    );
    assert!(
        Probe::Verify
            .receipt(VERIFY.as_bytes(), 3215, 1, 24)
            .is_err()
    );
    for (from, to) in [
        ("4052147", "4052146"),
        ("2147483648", "2147483649"),
        (r#""refused_blob_writes":72"#, r#""refused_blob_writes":71"#),
        (
            r#""retryable_presence_probes":96"#,
            r#""retryable_presence_probes":97"#,
        ),
    ] {
        assert!(
            Probe::ReadOnly
                .receipt(READ_ONLY.replace(from, to).as_bytes(), 3214, 0, 24)
                .is_err()
        );
    }
    assert!(
        Probe::Verify
            .receipt(READ_ONLY.as_bytes(), 3214, 0, 24)
            .is_err()
    );
}

#[test]
fn cold_reopen_uses_the_original_ports_as_positionals() {
    let data = Path::new("/tmp/private root/owner-1");
    let config = Path::new("/tmp/private root/quorum.conf");
    assert_eq!(owner_args(data, 104), [data.as_os_str(), OsStr::new("104")]);
    assert_eq!(
        router_args(config, 107),
        [
            OsStr::new("quorum-router"),
            config.as_os_str(),
            OsStr::new("107")
        ]
    );
}

#[test]
fn cold_evidence_rejects_replaced_store_files_and_unbounded_config() {
    let root = Root::new().unwrap();
    let store = root.store("owner").unwrap();
    let config = root.0.join("quorum.conf");
    assert!(config_bytes(&config).is_err());
    fs::write(&config, [0; 4097]).unwrap();
    assert!(config_bytes(&config).is_err());
    fs::write(&config, b"expected config").unwrap();
    assert_eq!(config_bytes(&config).unwrap(), b"expected config");

    let index = store.join("index.v1.redb");
    fs::write(&index, []).unwrap();
    assert!(owner_files(&store).is_err());
    fs::write(store.join("payload.v1.seg"), []).unwrap();
    let original = owner_files(&store).unwrap();
    fs::rename(&index, store.join("retired-index")).unwrap();
    fs::write(&index, []).unwrap();
    assert_ne!(owner_files(&store).unwrap(), original);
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
