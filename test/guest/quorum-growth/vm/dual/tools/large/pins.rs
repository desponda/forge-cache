//! Extract pins from the controller's independently checked CONFIG files.
use super::{LOST_SLOT, Phase, Result, invalid};
use std::{
    fs::{self, File},
    io::Read,
    path::Path,
};

const BASE_MAGIC: &[u8] = b"forge-catalog-config-2L\0";
const ROUTE_MAGIC: &[u8] = b"forge-catalog-routes-v1\0";
const REPLACED_MAGIC: &[u8] = b"forge-catalog-routes-v2\0";
const MEMBERS_V1: &[u8] = b"forge-members-v1\0";
const MEMBERS_V2: &[u8] = b"forge-members-v2\0";
const PORTS: [u16; 6] = [19101, 19102, 19103, 19104, 19105, 19106];
const BASE_BYTES: usize = 205;
const LEGACY_BYTES: usize = 153;
const GROWN_BYTES: usize = 258;
const ROUTE_HEADER: usize = 68;
const CHANGE_BYTES: usize = 2 + 8 + 1 + 32 + 32;

pub(super) struct Roster {
    pub(super) pins: [String; 6],
    pub(super) retired: Option<String>,
}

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

pub(super) fn read(phase: Phase, base: &Path, route: &Path) -> Result<Option<Roster>> {
    let base = load(base)?;
    let route = load(route)?;
    if phase == Phase::DiskRecovered {
        return replacement(&base, &route).map(Some);
    }
    Ok(parse(phase, &base, &route)?.map(|pins| Roster {
        pins,
        retired: None,
    }))
}

fn bootstrap(base: &[u8]) -> Result<[[u8; 32]; 3]> {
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
    Ok(old)
}

fn parse(phase: Phase, base: &[u8], route: &[u8]) -> Result<Option<[String; 6]>> {
    let old = bootstrap(base)?;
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
            || original[25..121].as_chunks::<32>().0 != old
        {
            return Err(invalid("pending CONFIG changed the original roster").into());
        }
    }
    let grown = &route[ROUTE_HEADER + if pending { current } else { 0 }..][..GROWN_BYTES];
    let all = grown_pins(grown, 2, old)?;
    Ok(Some(all.map(hex)))
}

fn grown_pins(grown: &[u8], generation: u64, original: [[u8; 32]; 3]) -> Result<[[u8; 32]; 6]> {
    if !grown.starts_with(MEMBERS_V2)
        || grown[17..25] != generation.to_le_bytes()
        || grown[25] != 1
        || grown[32..34] != 1u16.to_le_bytes()
        || !PORTS[3..]
            .iter()
            .enumerate()
            .all(|(slot, port)| grown[26 + 2 * slot..28 + 2 * slot] == port.to_le_bytes())
    {
        return Err(invalid("wrong appended owner triple, generation or weight").into());
    }
    let all: [[u8; 32]; 6] =
        std::array::from_fn(|i| grown[34 + i * 32..66 + i * 32].try_into().unwrap());
    check_unique(&all)?;
    if all[..3] != original {
        return Err(invalid("grown CONFIG changed the original pins").into());
    }
    Ok(all)
}

fn hex(pin: [u8; 32]) -> String {
    pin.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn replacement(base: &[u8], route: &[u8]) -> Result<Roster> {
    let original = bootstrap(base)?;
    if route.len() != ROUTE_HEADER + CHANGE_BYTES + GROWN_BYTES + 32
        || !route.starts_with(REPLACED_MAGIC)
        || route[56..58] != (GROWN_BYTES as u16).to_le_bytes()
        || route[58..68] != [0; 10]
    {
        return Err(invalid("expected an active replacement CONFIG envelope").into());
    }
    let (change, tail) = route[ROUTE_HEADER..].split_at(CHANGE_BYTES);
    if change[..2] != [1, 0]
        || change[2..10] != 3u64.to_le_bytes()
        || usize::from(change[10]) != LOST_SLOT
    {
        return Err(invalid("expected one completed generation-3 change at owner4").into());
    }
    let retired: [u8; 32] = change[11..43].try_into().unwrap();
    let pins = grown_pins(&tail[..GROWN_BYTES], 3, original)?;
    if retired == [0; 32] || pins.contains(&retired) || pins[LOST_SLOT] != change[43..75] {
        return Err(invalid("replacement lineage and current pins disagree").into());
    }
    Ok(Roster {
        pins: pins.map(hex),
        retired: Some(hex(retired)),
    })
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

    fn members() -> ([u8; BASE_BYTES], [u8; LEGACY_BYTES], [u8; GROWN_BYTES]) {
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
        (base, old, added)
    }

    #[test]
    fn prepared_and_committed_pin_order_follows_the_original_and_appended_triples() {
        let (base, old, added) = members();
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

    #[test]
    fn recovered_routes_require_exact_slot_four_lineage_and_completed_generation() {
        let (base, _, mut added) = members();
        added[17] = 3;
        added[34 + 32 * 3..66 + 32 * 3].fill(7);
        let mut route = vec![0; ROUTE_HEADER + CHANGE_BYTES];
        route[..24].copy_from_slice(REPLACED_MAGIC);
        route[56..58].copy_from_slice(&(GROWN_BYTES as u16).to_le_bytes());
        route[68] = 1;
        route[70] = 3;
        route[78] = 3;
        route[79..111].fill(4);
        route[111..143].fill(7);
        route.extend_from_slice(&added);
        route.extend_from_slice(&[0; 32]);
        let roster = replacement(&base, &route).unwrap();
        assert_eq!(roster.retired.as_deref(), Some("04".repeat(32).as_str()));
        assert_eq!(
            roster.pins,
            [1, 2, 3, 7, 5, 6].map(|i| format!("0{i}").repeat(32))
        );
        for (offset, invalid) in [
            (24 + 32, 0),  // Wrong member size.
            (68, 2),       // Additional replacements.
            (69, 1),       // Still rebuilding.
            (70, 2),       // Wrong selection generation.
            (78, 4),       // Replaced a different slot.
            (111, 4),      // Current pin and lineage disagree.
            (143 + 17, 2), // Current generation differs from the lineage.
        ] {
            let mut corrupt = route.clone();
            corrupt[offset] = invalid;
            assert!(replacement(&base, &corrupt).is_err(), "offset {offset}");
        }
        let mut retired_other_owner = route.clone();
        retired_other_owner[79..111].fill(5);
        assert!(replacement(&base, &retired_other_owner).is_err());
        let mut changed_bootstrap_owner = route.clone();
        changed_bootstrap_owner[143 + 34..143 + 66].fill(8);
        assert!(replacement(&base, &changed_bootstrap_owner).is_err());
        assert!(replacement(&base, &route[..route.len() - 1]).is_err());
        assert!(parse(Phase::DiskLoss, &base, &route).is_err());
    }
}
