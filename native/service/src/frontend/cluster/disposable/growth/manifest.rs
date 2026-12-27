//! Canonical records for the one-time disposable CAS append.
use super::super::layout::parse_members;
use super::{Layout, Result, Stage};
use sha2::{Digest, Sha256, digest::Output};
use std::fmt::Write as _;

pub(super) const MAX_BYTES: usize = 2048;
const MAX_CAS: usize = 8;
const STAGE: &str = "forge-disposable-live-stage-v1";
const IDENTITY: &str = "forge-disposable-live-identity-v1";
const ACTIVE: &str = "forge-disposable-live-active-v1";

pub(super) fn encode(map: &Layout, entries: &str) -> Result<Vec<u8>> {
    // Seven canonical PORT=PIN additions plus framing fit within MAX_BYTES.
    additions(map, entries)?;
    let body = format!(
        "{STAGE}\nbase {:x}\nadd {entries}\n",
        Output::<Sha256>::from(map.digest)
    );
    Ok(finish(body))
}

pub(super) fn decode(map: &Layout, bytes: &[u8]) -> Result<Stage> {
    let (kind, field) = fields(map.digest, bytes)?;
    if kind != STAGE {
        return Err("invalid disposable live stage header".into());
    }
    let entries = field
        .and_then(|line| line.strip_prefix("add "))
        .ok_or("missing disposable live stage additions")?;
    Ok(Stage {
        profile: map.profile,
        added: additions(map, entries)?,
        id: Sha256::digest(bytes).into(),
    })
}

pub(super) fn seal(base: [u8; 32], stage: Option<[u8; 32]>) -> Vec<u8> {
    let base = Output::<Sha256>::from(base);
    finish(match stage {
        None => format!("{IDENTITY}\nbase {base:x}\n"),
        Some(id) => format!(
            "{ACTIVE}\nbase {base:x}\nstage {:x}\n",
            Output::<Sha256>::from(id)
        ),
    })
}

pub(super) fn parse_seal(base: [u8; 32], bytes: &[u8]) -> Result<Option<[u8; 32]>> {
    match fields(base, bytes)? {
        (IDENTITY, None) => Ok(None),
        (ACTIVE, Some(field)) => {
            let hash = field
                .strip_prefix("stage ")
                .ok_or("invalid disposable live stage seal")?;
            Ok(Some(crate::parse_hash(hash)?))
        }
        _ => Err("invalid disposable live seal".into()),
    }
}

fn additions(map: &Layout, entries: &str) -> Result<Vec<(u16, [u8; 32])>> {
    if entries.len() > MAX_BYTES
        || entries.is_empty()
        || map.blobs.is_empty()
        || entries.split(',').count() > MAX_CAS.saturating_sub(map.blobs.len())
    {
        return Err("disposable live stage must add owners within the eight CAS slot limit".into());
    }
    let added = parse_members(entries)?;
    for (index, &(port, pin)) in added.iter().enumerate() {
        if map
            .blobs
            .iter()
            .chain(&map.actions)
            .chain(&added[..index])
            .any(|&(existing_port, existing_pin)| port == existing_port || pin == existing_pin)
        {
            return Err("disposable live stage requires distinct new ports and pins".into());
        }
    }
    Ok(added)
}

pub(super) fn finish(mut body: String) -> Vec<u8> {
    let checksum = Sha256::digest(body.as_bytes());
    writeln!(body, "sha256 {checksum:x}").expect("writing to String");
    body.into_bytes()
}

// Return the domain and optional third line. Match LF framing exactly and
// check the complete body before passing its fields to any caller.
pub(super) fn fields(base: [u8; 32], bytes: &[u8]) -> Result<(&str, Option<&str>)> {
    if bytes.len() > MAX_BYTES {
        return Err("disposable live record exceeds 2 KiB".into());
    }
    let text = std::str::from_utf8(bytes)?;
    let (body, checksum) = text
        .strip_suffix('\n')
        .and_then(|text| text.rsplit_once("\nsha256 "))
        .ok_or("missing disposable live record checksum")?;
    let expected: [u8; 32] = Sha256::new()
        .chain_update(body)
        .chain_update(b"\n")
        .finalize()
        .into();
    if crate::parse_hash(checksum)? != expected {
        return Err("disposable live record checksum mismatch".into());
    }
    let mut lines = body.split('\n');
    let kind = lines
        .next()
        .ok_or("missing disposable live record header")?;
    let identity = lines
        .next()
        .and_then(|line| line.strip_prefix("base "))
        .ok_or("missing disposable live base digest")?;
    if crate::parse_hash(identity)? != base {
        return Err("disposable live record names a different base layout".into());
    }
    let field = lines.next();
    if lines.next().is_some() {
        return Err("extra field in disposable live record".into());
    }
    Ok((kind, field))
}

#[cfg(test)]
mod tests {
    use super::*;

    const BASE: [u8; 32] = [0x11; 32];

    fn map() -> Layout {
        Layout {
            profile: crate::frontend::cluster::disposable::layout::Profile::Standard,
            digest: BASE,
            blobs: vec![(19101, [1; 32])],
            actions: vec![(19081, [2; 32]), (19082, [3; 32])],
        }
    }

    fn addition(port: u16, byte: u8) -> String {
        format!("{port}={}", format!("{byte:02x}").repeat(32))
    }

    // Build adversarial fixtures with freshly computed checksums instead of
    // relying on the product encoder to produce invalid records.
    fn checked(body: &str) -> Vec<u8> {
        format!("{body}sha256 {:x}\n", Sha256::digest(body)).into_bytes()
    }

    #[test]
    fn stage_binds_the_whole_record_and_keeps_append_order() -> Result<()> {
        let map = map();
        let first = addition(19203, 0xa5);
        let second = addition(19202, 0xb6);
        let entries = format!("{first},{second}");
        let expected = format!(
            "forge-disposable-live-stage-v1\nbase {}\nadd {entries}\nsha256 \
             3024c9d28005e3e82bd89c2d6e2d4a46841c210c3e5d01d764c9fa51508b67de\n",
            "11".repeat(32)
        );
        let bytes = encode(&map, &entries)?;
        assert_eq!(bytes, expected.as_bytes());
        let stage = decode(&map, &bytes)?;
        assert_eq!(stage.added, [(19203, [0xa5; 32]), (19202, [0xb6; 32])]);
        assert_eq!(
            stage.id,
            crate::parse_hash("fc02dbc8b6e95a77b4d6d741951f41dab6bd27b3304fe8df3c2f529faf24ef11")?
        );
        let reversed = decode(&map, &encode(&map, &format!("{second},{first}"))?)?;
        assert_eq!(reversed.added, [(19202, [0xb6; 32]), (19203, [0xa5; 32])]);
        assert_ne!(stage.id, reversed.id);
        let other = Layout {
            digest: [9; 32],
            ..map
        };
        assert!(decode(&other, &bytes).is_err());
        Ok(())
    }

    #[test]
    fn additions_refuse_bad_members_and_aliases_in_both_directions() -> Result<()> {
        let map = map();
        let new = addition(19201, 0x0a);
        for invalid in [
            String::new(),
            addition(0, 5),
            addition(19201, 0),
            new.replacen("19201", "019201", 1),
            new.replacen("19201", "65536", 1),
            new.to_ascii_uppercase(),
            format!("{new},"),
            format!("{new},{}", addition(19201, 9)),
            format!("{new},{}", addition(19202, 0x0a)),
            addition(19101, 8),
            addition(19201, 1),
            addition(19081, 8),
            addition(19201, 2),
        ] {
            assert!(encode(&map, &invalid).is_err(), "{invalid:?}");
            let raw = checked(&format!(
                "forge-disposable-live-stage-v1\nbase {}\nadd {invalid}\n",
                "11".repeat(32)
            ));
            assert!(decode(&map, &raw).is_err(), "{invalid:?}");
        }
        let entries = (0..7)
            .map(|i| addition(19201 + i, 10 + i as u8))
            .collect::<Vec<_>>()
            .join(",");
        assert_eq!(decode(&map, &encode(&map, &entries)?)?.added.len(), 7);
        let ninth = format!("{entries},{}", addition(19209, 25));
        assert!(encode(&map, &ninth).is_err());
        let raw = checked(&format!(
            "forge-disposable-live-stage-v1\nbase {}\nadd {ninth}\n",
            "11".repeat(32)
        ));
        assert!(decode(&map, &raw).is_err());
        Ok(())
    }

    #[test]
    fn seals_bind_their_role_and_exact_base() -> Result<()> {
        let identity = seal(BASE, None);
        let active = seal(BASE, Some([0x22; 32]));
        let base = "11".repeat(32);
        let stage = "22".repeat(32);
        assert_eq!(
            identity,
            format!(
                "forge-disposable-live-identity-v1\nbase {base}\nsha256 \
                 71ea25d114ce914f73910b4ae9d1cad847f6673001a7b0f165676697b078288b\n"
            )
            .as_bytes()
        );
        assert_eq!(
            active,
            format!(
                "forge-disposable-live-active-v1\nbase {base}\nstage {stage}\nsha256 \
                 5c7c4373af2f563d204def8906ea0fe2d00a6608eef1fcf253004493cbd92bcc\n"
            )
            .as_bytes()
        );
        assert_eq!(parse_seal(BASE, &identity)?, None);
        assert_eq!(parse_seal(BASE, &active)?, Some([0x22; 32]));
        let map = map();
        assert!(decode(&map, &identity).is_err());
        assert!(decode(&map, &active).is_err());
        assert!(parse_seal(BASE, &encode(&map, &addition(19201, 0x0a))?).is_err());
        for bytes in [&identity, &active] {
            assert!(parse_seal([0x12; 32], bytes).is_err());
        }
        for body in [
            format!("forge-disposable-live-identity-v1\nbase {base}\nstage {stage}\n"),
            format!("forge-disposable-live-active-v1\nbase {base}\n"),
            format!(
                "forge-disposable-live-active-v1\nbase {base}\nstage {}\n",
                "AA".repeat(32)
            ),
            format!("forge-disposable-live-active-v1\nbase {base}\nstage {stage}\nextra\n"),
        ] {
            assert!(parse_seal(BASE, &checked(&body)).is_err(), "{body:?}");
        }
        Ok(())
    }

    #[test]
    fn records_refuse_incomplete_noncanonical_and_oversized_bytes() -> Result<()> {
        let map = map();
        let stage = encode(&map, &addition(19201, 0x0a))?;
        let active = seal(BASE, Some(decode(&map, &stage)?.id));
        for canonical in [&stage, &active] {
            let mut tampered = canonical.to_vec();
            tampered[0] ^= 1;
            let crlf = std::str::from_utf8(canonical)?
                .replace('\n', "\r\n")
                .into_bytes();
            for bytes in [
                canonical[..canonical.len() - 1].to_vec(),
                [canonical.as_slice(), b"\n"].concat(),
                [canonical.as_slice(), &[0xff]].concat(),
                tampered,
                crlf,
                vec![b'x'; MAX_BYTES + 1],
            ] {
                assert!(decode(&map, &bytes).is_err());
                assert!(parse_seal(BASE, &bytes).is_err());
            }
        }
        Ok(())
    }
}
