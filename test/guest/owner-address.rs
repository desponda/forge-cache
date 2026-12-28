// Portable regression for the resolver shared by serving and maintenance.
#[cfg(feature = "guest-lab")]
#[allow(dead_code)]
#[path = "../../native/service/src/guest.rs"]
mod guest;
#[path = "../../native/service/src/frontend/owner_address.rs"]
mod owner_address;

use std::net::{Ipv4Addr, SocketAddrV4};

fn main() {
    for port in [19101, 19102, 19103, 19501] {
        assert_eq!(
            owner_address::resolve(port).unwrap(),
            SocketAddrV4::new(Ipv4Addr::LOCALHOST, port)
        );
    }

    #[cfg(feature = "guest-lab")]
    {
        // Explicit profile selection is required even for fixed guest ports.
        guest::router(false);
        let voters = [19201, 19202, 19203];
        assert!(guest::validate_catalog(voters, &[[19101, 19102, 19103]]).is_ok());
        assert!(guest::validate_catalog(voters, &[[19501, 19502, 19503]]).is_err());
        assert!(guest::validate(&[[19102, 19101, 19103]]).is_err());
        for (port, last_octet) in (19101..=19112).zip((2..=46).step_by(4)) {
            assert_eq!(
                owner_address::resolve(port).unwrap(),
                SocketAddrV4::new(Ipv4Addr::new(192, 0, 2, last_octet), port)
            );
        }
        assert!(owner_address::resolve(19501).is_err());
    }
}
