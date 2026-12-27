//! Durable root identity and canonical roster for a disposable live fleet.
use super::{
    Result,
    manifest::{fields, finish},
};
use sha2::{Digest, Sha256, digest::Output};
use std::{fmt::Write as _, fs::File, io::Read};

const ROOT: &str = "forge-disposable-live-root-v1";
const ROSTER: &str = "forge-disposable-live-fleet-v1";
const COUNTS: std::ops::RangeInclusive<usize> = 2..=8;
const HEX_LEN: usize = 64;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Identity {
    pub(super) local: [u8; 32],
    pub(super) count: usize,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Fleet {
    pub(super) local: [u8; 32],
    pub(super) digest: [u8; 32],
    pub(super) roots: Vec<[u8; 32]>,
}

impl Identity {
    pub(super) fn new(count: &str) -> Result<Self> {
        let count = parse_count(count)?;
        let mut local = [0; 32];
        File::open("/dev/urandom")?.read_exact(&mut local)?;
        if local == [0; 32] {
            return Err("invalid disposable live root entropy".into());
        }
        Ok(Self { local, count })
    }

    pub(super) fn encode(&self, base: [u8; 32]) -> Vec<u8> {
        let mut body = header(ROOT, base);
        writeln!(body, "root {} {:x}", self.count, hex(self.local)).expect("writing to String");
        finish(body)
    }

    pub(super) fn decode(base: [u8; 32], bytes: &[u8]) -> Result<Self> {
        let root = field(ROOT, base, bytes)?
            .strip_prefix("root ")
            .and_then(|root| root.split_once(' '))
            .ok_or("invalid disposable live root record")?;
        Ok(Self {
            count: parse_count(root.0)?,
            local: parse_id(root.1)?,
        })
    }
}

impl Fleet {
    pub(super) fn bind(base: [u8; 32], identity: &Identity, entries: &str) -> Result<Self> {
        let mut roots = parse_roots(identity.count, entries)?;
        roots.sort_unstable();
        validate_roots(identity, &roots)?;
        let digest = Sha256::digest(encode_roster(base, &roots)).into();
        Ok(Self {
            local: identity.local,
            digest,
            roots,
        })
    }

    pub(super) fn encode(&self, base: [u8; 32]) -> Vec<u8> {
        encode_roster(base, &self.roots)
    }

    pub(super) fn decode(base: [u8; 32], identity: &Identity, bytes: &[u8]) -> Result<Self> {
        let entries = field(ROSTER, base, bytes)?
            .strip_prefix("roots ")
            .ok_or("missing disposable live fleet roots")?;
        let roots = parse_roots(identity.count, entries)?;
        validate_roots(identity, &roots)?;
        Ok(Self {
            local: identity.local,
            digest: Sha256::digest(bytes).into(),
            roots,
        })
    }
}

fn parse_count(value: &str) -> Result<usize> {
    let [digit @ b'2'..=b'8'] = value.as_bytes() else {
        return Err("disposable live fleet count must be a canonical integer from 2 to 8".into());
    };
    Ok(usize::from(*digit - b'0'))
}

fn parse_id(text: &str) -> Result<[u8; 32]> {
    let id = crate::parse_hash(text)?;
    if id == [0; 32] {
        return Err("disposable live root ID must be nonzero".into());
    }
    Ok(id)
}

fn parse_roots(count: usize, entries: &str) -> Result<Vec<[u8; 32]>> {
    if !COUNTS.contains(&count) || entries.len() != (HEX_LEN + 1) * count - 1 {
        return Err("disposable live fleet root count differs from its enrollment".into());
    }
    let roots = entries
        .split(',')
        .map(parse_id)
        .collect::<Result<Vec<_>>>()?;
    if roots.len() != count {
        return Err("disposable live fleet root count differs from its enrollment".into());
    }
    Ok(roots)
}

fn validate_roots(identity: &Identity, roots: &[[u8; 32]]) -> Result<()> {
    if roots.windows(2).any(|pair| pair[0] >= pair[1]) {
        return Err("disposable live fleet roots must be distinct and sorted".into());
    }
    if roots.binary_search(&identity.local).is_err() {
        return Err("disposable live fleet does not include this root".into());
    }
    Ok(())
}

fn hex(value: [u8; 32]) -> Output<Sha256> {
    Output::<Sha256>::from(value)
}

fn header(kind: &str, base: [u8; 32]) -> String {
    format!("{kind}\nbase {:x}\n", hex(base))
}

fn encode_roster(base: [u8; 32], roots: &[[u8; 32]]) -> Vec<u8> {
    let mut body = header(ROSTER, base);
    body.push_str("roots ");
    for (index, &id) in roots.iter().enumerate() {
        if index != 0 {
            body.push(',');
        }
        write!(body, "{:x}", hex(id)).expect("writing to String");
    }
    body.push('\n');
    finish(body)
}

fn field<'a>(kind: &str, base: [u8; 32], bytes: &'a [u8]) -> Result<&'a str> {
    match fields(base, bytes)? {
        (found, Some(field)) if found == kind => Ok(field),
        _ => Err("invalid disposable live fleet record".into()),
    }
}

#[cfg(test)]
mod tests {
    use super::super::manifest::MAX_BYTES;
    use super::*;

    const BASE: [u8; 32] = [0xab; 32];
    const FIRST: Identity = Identity {
        local: [1; 32],
        count: 2,
    };
    const SECOND: Identity = Identity {
        local: [0xcd; 32],
        count: 2,
    };

    #[test]
    fn root_and_roster_have_independent_exact_wire_examples() -> Result<()> {
        let base = "ab".repeat(32);
        let first = "01".repeat(32);
        let second = "cd".repeat(32);
        let identity = format!(
            "forge-disposable-live-root-v1\nbase {base}\nroot 2 {first}\nsha256 \
             1ff1e97822fe6ad4703fe10067e8ec9036325e6802c24c933992620c96bef188\n"
        );
        assert_eq!(FIRST.encode(BASE), identity.as_bytes());
        assert_eq!(Identity::decode(BASE, identity.as_bytes())?, FIRST);

        let entries = format!("{first},{second}");
        let roster = format!(
            "forge-disposable-live-fleet-v1\nbase {base}\nroots {entries}\nsha256 \
             2bfce32562b7b56eb6e834d3a2e2c37cbfebf308194e132e6a341cdc70e3d201\n"
        );
        let digest =
            crate::parse_hash("34a0a770839305fe9793c91de5fea7f4453eaff871fa338f4330ae36915f5b27")?;
        for (root, order) in [
            (&FIRST, format!("{second},{first}")),
            (&SECOND, entries.clone()),
        ] {
            let fleet = Fleet::bind(BASE, root, &order)?;
            assert_eq!(fleet.local, root.local);
            assert_eq!(fleet.roots, [FIRST.local, SECOND.local]);
            assert_eq!(fleet.digest, digest);
            assert_eq!(fleet.encode(BASE), roster.as_bytes());
            assert_eq!(Fleet::decode(BASE, root, roster.as_bytes())?, fleet);
        }
        Ok(())
    }

    // Give invalid bodies a valid checksum so they reach format validation.
    fn checked(body: &str) -> Vec<u8> {
        format!("{body}sha256 {:x}\n", Sha256::digest(body)).into_bytes()
    }

    #[test]
    fn root_decode_refuses_invalid_counts_and_identities() -> Result<()> {
        let base = "ab".repeat(32);
        let id = "cd".repeat(32);
        for count in ["", "1", "9", "02", "+2", "2 ", "２"] {
            assert!(Identity::new(count).is_err(), "{count:?}");
            let body = format!("forge-disposable-live-root-v1\nbase {base}\nroot {count} {id}\n");
            assert!(
                Identity::decode(BASE, &checked(&body)).is_err(),
                "{count:?}"
            );
        }
        for bad in ["00".repeat(32), id.to_uppercase(), id[..63].to_owned()] {
            let body = format!("forge-disposable-live-root-v1\nbase {base}\nroot 2 {bad}\n");
            assert!(Identity::decode(BASE, &checked(&body)).is_err());
        }
        let root = Identity::new("8")?;
        assert_eq!(root.count, 8);
        assert_ne!(root.local, [0; 32]);
        assert_eq!(Identity::decode(BASE, &root.encode(BASE))?, root);
        Ok(())
    }

    #[test]
    fn bind_and_decode_refuse_wrong_membership_and_noncanonical_records() -> Result<()> {
        let base = "ab".repeat(32);
        let first = "01".repeat(32);
        let second = "cd".repeat(32);
        let third = "ef".repeat(32);
        let entries = format!("{first},{second}");
        for bad in [
            format!("{first},{first}"),
            format!("{second},{third}"),
            format!("{},{first}", "00".repeat(32)),
            format!("{first},{}", second.to_uppercase()),
            format!("{entries},"),
            format!("{entries},{third}"),
            first.clone(),
        ] {
            assert!(Fleet::bind(BASE, &FIRST, &bad).is_err(), "{bad}");
            let body = format!("forge-disposable-live-fleet-v1\nbase {base}\nroots {bad}\n");
            assert!(
                Fleet::decode(BASE, &FIRST, &checked(&body)).is_err(),
                "{bad}"
            );
        }
        let reversed =
            format!("forge-disposable-live-fleet-v1\nbase {base}\nroots {second},{first}\n");
        assert!(Fleet::decode(BASE, &FIRST, &checked(&reversed)).is_err());

        let wire = Fleet::bind(BASE, &FIRST, &entries)?.encode(BASE);
        assert!(Fleet::decode([7; 32], &FIRST, &wire).is_err());
        assert!(Identity::decode([7; 32], &FIRST.encode(BASE)).is_err());
        assert!(Fleet::decode(BASE, &FIRST, &FIRST.encode(BASE)).is_err());
        assert!(Identity::decode(BASE, &wire).is_err());
        assert!(Fleet::decode(BASE, &FIRST, &wire[..wire.len() - 1]).is_err());
        assert!(Fleet::decode(BASE, &FIRST, &[b'a'; MAX_BYTES + 1]).is_err());
        let mut damaged = wire.clone();
        damaged[0] ^= 1;
        assert!(Fleet::decode(BASE, &FIRST, &damaged).is_err());

        let extra =
            format!("forge-disposable-live-fleet-v1\nbase {base}\nroots {entries}\nextra\n");
        assert!(Fleet::decode(BASE, &FIRST, &checked(&extra)).is_err());
        Ok(())
    }

    #[test]
    fn eight_roots_fit_and_bind_from_every_enrolled_root() -> Result<()> {
        let ids = (1u8..=8).map(|byte| [byte; 32]).collect::<Vec<_>>();
        let entries = ids
            .iter()
            .rev()
            .map(|&id| format!("{:x}", hex(id)))
            .collect::<Vec<_>>()
            .join(",");
        let first = Identity {
            local: ids[0],
            count: 8,
        };
        let wire = Fleet::bind(BASE, &first, &entries)?.encode(BASE);
        assert!(wire.len() <= MAX_BYTES);
        for &local in &ids {
            let root = Identity { local, count: 8 };
            let fleet = Fleet::bind(BASE, &root, &entries)?;
            assert_eq!(fleet.roots, ids);
            assert_eq!(fleet.encode(BASE), wire);
            assert_eq!(Fleet::decode(BASE, &root, &wire)?, fleet);
        }
        Ok(())
    }
}
