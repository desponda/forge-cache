use super::*;
use crate::cas_dir::Dir;

pub(in crate::frontend::cluster::catalog) fn large_config(groups: usize) -> Config {
    Config {
        cluster_id: 1555,
        member_ids: [8003, 8001, 8002],
        endpoints: [23792, 23790, 23791],
        groups: (0..groups as u16)
            .map(|group| [41003, 41001, 41002].map(|port| port + group * 3))
            .collect(),
        two_copy: true,
        striped: false,
        members: Members {
            large: true,
            ids: (1..=(groups * 3) as u8).map(|id| [id; 32]).collect(),
            generation: 1,
            added: Vec::new(),
        },
    }
}

#[test]
fn large_two_copy_has_a_distinct_golden_fingerprint_and_preserves_pin_order() {
    let dir = Dir::new();
    let magic = b"forge-catalog-config-2L\0";
    for groups in [1, 2] {
        let path = dir.0.join(format!("catalog-{groups}"));
        let config = large_config(groups);
        let bytes = config.encode().unwrap();
        assert!(bytes.starts_with(magic));
        if groups == 1 {
            assert_eq!(
                format!("{:x}", Sha256::digest(&bytes)),
                "235c6c4a1c3149e4501b5faab4055dc77210380770d478ddd47994a2dd6885d0"
            );
        }
        let mut standard = config.clone();
        standard.members.large = false;
        let standard_bytes = standard.encode().unwrap();
        assert_eq!(bytes.len(), standard_bytes.len());
        assert_eq!(
            bytes[magic.len()..bytes.len() - 32],
            standard_bytes[magic.len()..bytes.len() - 32]
        );
        assert!(!Config::decode(&standard_bytes).unwrap().members.large);
        config.save(&path).unwrap();
        let loaded = Config::load(&path).unwrap();
        assert!(loaded.two_copy && loaded.members.large);
        assert!(!loaded.striped);
        assert_eq!(loaded.groups, config.groups);
        assert_eq!(loaded.members, config.members);
        assert_eq!(loaded.encode().unwrap(), bytes);
        assert!(loaded.validate(config.groups[0][0]).is_err());
        assert!(loaded.validate(config.endpoints[0]).is_err());

        let mut substituted = bytes;
        substituted[..magic.len()].copy_from_slice(b"forge-catalog-config-2a\0");
        assert!(Config::decode(&substituted).is_err());
    }
}

#[test]
fn large_loading_refuses_wrong_policy_roster_and_invalid_pins() {
    let mut strict = large_config(1);
    strict.two_copy = false;
    assert!(strict.encode().is_err());
    for groups in [0, 3, 4, 8] {
        assert!(large_config(groups).encode().is_err());
    }
    // A valid checksum does not make a four-group large bootstrap eligible.
    let mut four = large_config(4);
    four.members.large = false;
    let mut bytes = four.encode().unwrap();
    bytes.truncate(bytes.len() - 32);
    bytes[..24].copy_from_slice(b"forge-catalog-config-2L\0");
    let checksum = Sha256::digest(&bytes);
    bytes.extend(checksum);
    assert!(Config::decode(&bytes).is_err());

    let mut bad_pin = large_config(2);
    bad_pin.members.ids[3] = bad_pin.members.ids[0];
    assert!(bad_pin.encode().is_err());
    bad_pin.members.ids[3] = [0; 32];
    assert!(bad_pin.encode().is_err());
}
