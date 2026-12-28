use super::*;

fn settings(vars: &[(&str, &str)]) -> Result<Settings> {
    Settings::parse(vars.iter().map(|&(k, v)| (k.into(), v.into())))
}

#[test]
fn pool_forwards_exactly_one_explicit_ack_policy() {
    let key = "FORGE_MIRROR_ACKS";
    for value in ["3", "2"] {
        let parsed = settings(&[(key, value)]).unwrap();
        assert_eq!(
            parsed.env,
            vec![(OsString::from(key), OsString::from(value))]
        );
        for duplicate in ["2", "3"] {
            assert!(settings(&[(key, value), (key, duplicate)]).is_err());
        }
    }
    assert!(settings(&[]).is_err());
    for value in ["", "1", "4", "03", "+3", "3 ", " 2"] {
        assert!(settings(&[(key, value)]).is_err(), "{value:?}");
    }
}

#[test]
fn only_supported_pool_settings_reach_workers() {
    let accepted = settings(&[
        ("FORGE_MIRROR_ACKS", "2"),
        ("FORGE_INVENTORY_PORT", "0"),
        ("FORGE_FRONTEND_RAM_BYTES", "65536"),
        ("FORGE_FRONTEND_RAM_ADMISSION", "second-hit"),
        ("FORGE_FRONTEND_RAM_COALESCE", "1"),
        ("IGNORED", "unrelated"),
    ])
    .unwrap();
    assert!(accepted.inventory);
    assert_eq!(accepted.env.len(), 5);
    assert!(!settings(&[("FORGE_MIRROR_ACKS", "2")]).unwrap().inventory);
    for unsupported in [
        ("FORGE_INVENTORY_PORT", "19001"),
        ("FORGE_FRONTEND_METRICS_PORT", "0"),
        ("FORGE_REQUIRE_EXISTING_STORE", "1"),
        ("FORGE_DIRECTORY_OUTPUTS", "1"),
    ] {
        assert!(settings(&[("FORGE_MIRROR_ACKS", "2"), unsupported]).is_err());
    }
    for invalid in ["0", "65536", "-1", ""] {
        assert!(address(invalid).is_err());
    }
}

#[test]
fn pool_forwards_only_valid_local_verification_values() {
    for value in ["0", "1"] {
        let parsed =
            settings(&[("FORGE_MIRROR_ACKS", "2"), ("FORGE_LOCAL_VERIFY", value)]).unwrap();
        assert!(
            parsed
                .env
                .iter()
                .any(|(key, actual)| { key == "FORGE_LOCAL_VERIFY" && actual == value })
        );
    }
    for value in ["2", "invalid", ""] {
        assert!(
            settings(&[("FORGE_MIRROR_ACKS", "2"), ("FORGE_LOCAL_VERIFY", value)]).is_err(),
            "invalid local verification setting {value:?} reached workers"
        );
    }
}

#[test]
fn accepts_only_the_original_nonblocking_socket_and_endpoint() {
    let parent = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let std::net::SocketAddr::V4(addr) = parent.local_addr().unwrap() else {
        panic!("expected IPv4");
    };
    let inode = fstat(&parent).unwrap().st_ino;
    assert!(inherited(&parent, addr, inode).is_err());
    parent.set_nonblocking(true).unwrap();
    assert!(inherited(&parent, addr, inode ^ 1).is_err());
    assert!(
        inherited(
            &parent,
            SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, addr.port()),
            inode
        )
        .is_err()
    );
    let left = inherited(&parent, addr, inode).unwrap();
    let right = inherited(&parent, addr, inode).unwrap();
    drop(parent);
    drop(left);
    let client = std::net::TcpStream::connect(addr).unwrap();
    assert_eq!(right.accept().unwrap().1, client.local_addr().unwrap());
}

#[test]
fn pool_accepts_scratch_only_for_the_large_profile() {
    let plain = settings(&[("FORGE_MIRROR_ACKS", "2")]).unwrap();
    assert!(plain.scratch_path(false).unwrap().is_none());
    assert!(plain.scratch_path(true).is_err());
    let with_scratch =
        settings(&[("FORGE_MIRROR_ACKS", "2"), (SPOOL_SETTING, "/scratch")]).unwrap();
    assert_eq!(
        with_scratch.scratch_path(true).unwrap(),
        Some(Path::new("/scratch"))
    );
    assert!(with_scratch.scratch_path(false).is_err());
    assert!(!with_scratch.env.iter().any(|(key, _)| key == SPOOL_SETTING));

    let local_verify = settings(&[
        ("FORGE_MIRROR_ACKS", "2"),
        (SPOOL_SETTING, "/scratch"),
        ("FORGE_LOCAL_VERIFY", "1"),
    ])
    .unwrap();
    assert_eq!(
        local_verify.scratch_path(true).unwrap(),
        Some(Path::new("/scratch"))
    );
    assert!(local_verify.scratch_path(false).is_err());
    for bad in [
        vec![("FORGE_MIRROR_ACKS", "2"), (SPOOL_SETTING, "relative")],
        vec![("FORGE_MIRROR_ACKS", "2"), (SPOOL_SETTING, "")],
        vec![
            ("FORGE_MIRROR_ACKS", "2"),
            (SPOOL_SETTING, "/one"),
            (SPOOL_SETTING, "/two"),
        ],
    ] {
        assert!(settings(&bad).is_err());
    }
}
