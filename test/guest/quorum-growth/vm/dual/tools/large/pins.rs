//! Extract pins from the controller's independently checked CONFIG files.
use super::{Phase, Result, invalid};
use std::{
    fs::{self, File},
    io::Read,
    path::Path,
};

const BASE_MAGIC: &[u8] = b"forge-catalog-config-2L\0";
const ROUTE_MAGIC: &[u8] = b"forge-catalog-routes-v1\0";
const MEMBERS_V1: &[u8] = b"forge-members-v1\0";
const MEMBERS_V2: &[u8] = b"forge-members-v2\0";
const PORTS: [u16; 6] = [19101, 19102, 19103, 19104, 19105, 19106];
const BASE_BYTES: usize = 205;
const LEGACY_BYTES: usize = 153;
const GROWN_BYTES: usize = 258;
const ROUTE_HEADER: usize = 68;

fn load(path: &Path) -> Result<Vec<u8>> {
    let metadata = fs::symlink_metadata(path)?;
    if !metadata.is_file() || metadata.len() >= 512 {
        return Err(invalid("expected a bounded regular CONFIG witness").into());
    }
    let mut data = Vec::new();
    File::open(path)?.take(512).read_to_end(&mut data)?;
    if data.len() == 512 {
        return Err(invalid("oversized large CONFIG witness").into());
    }
    Ok(data)
}

pub(super) fn read(phase: Phase, base: &Path, route: &Path) -> Result<Option<[String; 6]>> {
    parse(phase, &load(base)?, &load(route)?)
}

fn parse(phase: Phase, base: &[u8], route: &[u8]) -> Result<Option<[String; 6]>> {
    if base.len() != BASE_BYTES
        || !base.starts_with(BASE_MAGIC)
        || base[32..40] != 1u64.to_le_bytes()
        || base[70] != 1
        || !PORTS[..3]
            .iter()
            .enumerate()
            .all(|(slot, port)| base[71 + 34 * slot..73 + 34 * slot] == port.to_le_bytes())
    {
        return Err(invalid("wrong large bootstrap profile or source roster").into());
    }
    let old: [[u8; 32]; 3] =
        std::array::from_fn(|i| base[73 + i * 34..105 + i * 34].try_into().unwrap());
    check_unique(&old)?;
    if phase == Phase::Seed {
        if route != base {
            return Err(invalid("seed route differs from the bootstrap").into());
        }
        return Ok(None);
    }
    let pending = phase == Phase::Pending;
    let current = if pending { LEGACY_BYTES } else { GROWN_BYTES };
    let next = if pending { GROWN_BYTES } else { 0 };
    if route.len() != ROUTE_HEADER + current + next + 32
        || !route.starts_with(ROUTE_MAGIC)
        || route[56..58] != (current as u16).to_le_bytes()
        || route[58..60] != (next as u16).to_le_bytes()
        || route[60..68] != [0; 8]
    {
        return Err(invalid("wrong large CONFIG phase or envelope").into());
    }
    if pending {
        let original = &route[ROUTE_HEADER..ROUTE_HEADER + LEGACY_BYTES];
        if !original.starts_with(MEMBERS_V1)
            || original[17..25] != 1u64.to_le_bytes()
            || !original[25..121]
                .chunks_exact(32)
                .eq(old.iter().map(|pin| pin.as_slice()))
        {
            return Err(invalid("pending CONFIG changed the original roster").into());
        }
    }
    let grown = &route[ROUTE_HEADER + if pending { current } else { 0 }..][..GROWN_BYTES];
    if !grown.starts_with(MEMBERS_V2)
        || grown[17..25] != 2u64.to_le_bytes()
        || grown[25] != 1
        || grown[32..34] != 1u16.to_le_bytes()
        || !PORTS[3..]
            .iter()
            .enumerate()
            .all(|(slot, port)| grown[26 + 2 * slot..28 + 2 * slot] == port.to_le_bytes())
    {
        return Err(invalid("wrong appended owner triple or weight").into());
    }
    let all: [[u8; 32]; 6] =
        std::array::from_fn(|i| grown[34 + i * 32..66 + i * 32].try_into().unwrap());
    check_unique(&all)?;
    if all[..3] != old {
        return Err(invalid("grown CONFIG changed the original pins").into());
    }
    Ok(Some(all.map(|pin| {
        pin.iter().map(|byte| format!("{byte:02x}")).collect()
    })))
}

fn check_unique(pins: &[[u8; 32]]) -> Result<()> {
    if pins
        .iter()
        .enumerate()
        .any(|(i, pin)| *pin == [0; 32] || pins[..i].contains(pin))
    {
        return Err(invalid("zero or repeated owner pin").into());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prepared_and_committed_pin_order_follows_the_original_and_appended_triples() {
        let mut base = [0; BASE_BYTES];
        base[..24].copy_from_slice(BASE_MAGIC);
        base[32] = 1;
        base[70] = 1;
        let mut old = [0; LEGACY_BYTES];
        old[..17].copy_from_slice(MEMBERS_V1);
        old[17] = 1;
        let mut added = [0; GROWN_BYTES];
        added[..17].copy_from_slice(MEMBERS_V2);
        added[17] = 2;
        added[25] = 1;
        added[32] = 1;
        for i in 0..6 {
            let pin = [i as u8 + 1; 32];
            added[34 + 32 * i..66 + 32 * i].copy_from_slice(&pin);
            if i < 3 {
                base[71 + 34 * i..73 + 34 * i].copy_from_slice(&PORTS[i].to_le_bytes());
                base[73 + 34 * i..105 + 34 * i].copy_from_slice(&pin);
                old[25 + 32 * i..57 + 32 * i].copy_from_slice(&pin);
            } else {
                added[26 + 2 * (i - 3)..28 + 2 * (i - 3)].copy_from_slice(&PORTS[i].to_le_bytes());
            }
        }
        let wrap = |current: &[u8], next: &[u8]| {
            let mut out = vec![0; ROUTE_HEADER];
            out[..24].copy_from_slice(ROUTE_MAGIC);
            out[56..58].copy_from_slice(&(current.len() as u16).to_le_bytes());
            out[58..60].copy_from_slice(&(next.len() as u16).to_le_bytes());
            out.extend_from_slice(current);
            out.extend_from_slice(next);
            out.extend_from_slice(&[0; 32]);
            out
        };
        let pending = wrap(&old, &added);
        let active = wrap(&added, &[]);
        let expected = std::array::from_fn(|i| format!("0{}", i + 1).repeat(32));
        assert_eq!(
            parse(Phase::Pending, &base, &pending).unwrap(),
            Some(expected.clone())
        );
        assert_eq!(
            parse(Phase::Active, &base, &active).unwrap(),
            Some(expected)
        );
        assert!(parse(Phase::Seed, &base, &base).unwrap().is_none());
        assert!(parse(Phase::Cold, &base, &pending).is_err());
        let mut wrong = active;
        wrong[ROUTE_HEADER + 34] ^= 1;
        assert!(parse(Phase::Active, &base, &wrong).is_err());
        wrong[ROUTE_HEADER + 34] ^= 1;
        wrong[ROUTE_HEADER + 32] = 2;
        assert!(parse(Phase::Active, &base, &wrong).is_err());
    }
}
