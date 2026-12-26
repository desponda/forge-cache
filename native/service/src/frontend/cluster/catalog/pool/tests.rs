use super::*;

fn settings(vars: &[(&str, &str)]) -> Result<Settings> {
    Settings::parse(vars.iter().map(|&(k, v)| (k.into(), v.into())))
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
        ("FORGE_MIRROR_ACKS", "3"),
        ("FORGE_INVENTORY_PORT", "19001"),
        ("FORGE_FRONTEND_METRICS_PORT", "0"),
        ("FORGE_REQUIRE_EXISTING_STORE", "1"),
        ("FORGE_DIRECTORY_OUTPUTS", "1"),
    ] {
        assert!(settings(&[("FORGE_MIRROR_ACKS", "2"), unsupported]).is_err());
    }
    assert!(settings(&[]).is_err());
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
