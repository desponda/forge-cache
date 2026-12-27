use super::*;

const GENESIS: &str = "62c9713ff46f1e9ae5caa42f8bb1c0e325a5a3b4492cced968dd7149ed7f69b5";
const FIRST: &str = "8e7c8b37982c8d4704fe9780ca12a04786d2c799adf3743302d755486d3627be";
const REPLACE: &str = "a478118384a2d01f5b380a94228320e44478713bcb2b73726b00d6cde0e47cbe";
const SECOND: &str = "707a68485b6f4f1b29fcac19b11f4327f7d4122e2a941b73547794441b52f4b4";

fn fixture() -> (Layout, Fleet) {
    (
        Layout {
            digest: [0x11; 32],
            profile: super::super::super::Profile::Standard,
            blobs: vec![(19101, [2; 32])],
            actions: vec![(19201, [0xa; 32]), (19202, [0xb; 32])],
        },
        Fleet {
            local: [7; 32],
            digest: [0x22; 32],
            roots: vec![[7; 32], [8; 32]],
        },
    )
}

fn member(port: u16, byte: u8) -> String {
    format!("{port}={}", format!("{byte:02x}").repeat(32))
}

fn activate(prepared: &Epoch, map: &Layout, fleet: &Fleet) -> Epoch {
    let mut active = prepared.clone();
    active.prepared = false;
    assert!(active.follows(prepared, map, fleet));
    assert_eq!(active.id(map, fleet), prepared.id(map, fleet));
    assert_eq!(
        Epoch::decode(map, fleet, &active.encode(map, fleet)).unwrap(),
        active
    );
    active
}

fn golden(version: u8, generation: u64, parent: &str, payload: &str, seal: &str) -> Vec<u8> {
    let layout = "11".repeat(32);
    let fleet = "22".repeat(32);
    format!(
        "forge-disposable-roster-v{version}\n{layout} {fleet} {generation} {parent}\n{payload}sha256 {seal}\n"
    )
    .into_bytes()
}

#[test]
fn golden_v1_replacement_and_v2_append_keep_distinct_durable_heads() -> Result<()> {
    let (map, fleet) = fixture();
    let a = member(19101, 2);
    let b = member(19102, 3);
    let c = member(19103, 4);
    let d = member(19104, 5);
    let e = member(19105, 6);
    let genesis = Epoch::initial(&map);
    let first = genesis.append(&map, &fleet, &b)?;
    assert!(first.append(&map, &fleet, &c).is_err());
    let replaced =
        activate(&first, &map, &fleet).replace(&map, &fleet, "1", &"03".repeat(32), &c)?;
    let prior = activate(&replaced, &map, &fleet);
    let second = prior.append(&map, &fleet, &d)?;
    assert!(second.follows(&prior, &map, &fleet));
    assert_eq!(second.before_append(), 2);
    let final_epoch =
        activate(&second, &map, &fleet).replace(&map, &fleet, "0", &"02".repeat(32), &e)?;

    let cases = [
        (
            genesis,
            vec![1],
            GENESIS,
            golden(
                1,
                0,
                &"00".repeat(32),
                &format!("initial\n{a}\nactive\n"),
                "7ff014f59db5441d4afcb99ead8cc016fd3213fe8bdc4ef7de9e4d43930e661e",
            ),
        ),
        (
            first,
            vec![1, 2],
            FIRST,
            golden(
                1,
                1,
                GENESIS,
                &format!("append\n{a},{b}\nprepared\n"),
                "4a9f7ce2a04508d493f646c459bc952cdbaffd66a8aa7825d80a6975e8de0fd8",
            ),
        ),
        (
            prior,
            vec![1, 2],
            REPLACE,
            golden(
                1,
                2,
                FIRST,
                &format!("replace 1 {b}\n{a},{c}\nactive\n"),
                "00e8b3d650a33806460b9fa8b7172d8fea0a6f25e5108ef228e3972298ff666b",
            ),
        ),
        (
            second,
            vec![1, 2, 3],
            SECOND,
            golden(
                2,
                3,
                REPLACE,
                &format!("append\nwidths 1 2 3\n{a},{c},{d}\nprepared\n"),
                "00b1cfbfb5accacd20e7979b33f564146966d1b2fdbf85dd58e94b8fbd5dae72",
            ),
        ),
        (
            final_epoch,
            vec![1, 2, 3],
            "70f2d7992748ca00c91c80bee0a186fec4862a36b9c212fe8b29bb0dc89a0bcd",
            golden(
                2,
                4,
                SECOND,
                &format!("replace 0 {a}\nwidths 1 2 3\n{e},{c},{d}\nprepared\n"),
                "d10baf57402aed255101cdb1a80146fc9f5a007b1933f779ed90eac278c42b7a",
            ),
        ),
    ];
    for (value, widths, head, bytes) in cases {
        assert_eq!(value.widths, widths);
        assert_eq!(hex(value.id(&map, &fleet)), head);
        assert_eq!(value.encode(&map, &fleet), bytes);
        assert_eq!(Epoch::decode(&map, &fleet, &bytes)?, value);
    }
    Ok(())
}

#[test]
fn limits_and_transitions_preserve_history_prefix_and_parent() -> Result<()> {
    let (map, fleet) = fixture();
    let mut prior = Epoch::initial(&map);
    for width in 2..=8 {
        let next = prior.append(&map, &fleet, &member(19100 + width as u16, width as u8 + 1))?;
        assert_eq!(next.before_append(), width - 1);
        assert_eq!(next.widths, (1..=width).collect::<Vec<_>>());
        assert!(next.follows(&prior, &map, &fleet));
        assert_eq!(
            Epoch::decode(&map, &fleet, &next.encode(&map, &fleet))?,
            next
        );

        let mut invalid = next.clone();
        invalid.owners.swap(0, width - 1);
        assert!(!invalid.follows(&prior, &map, &fleet));
        invalid = next.clone();
        invalid.widths.remove(width - 1);
        assert!(!invalid.follows(&prior, &map, &fleet));
        invalid = next.clone();
        invalid.parent = [0xff; 32];
        assert!(!invalid.follows(&prior, &map, &fleet));

        prior = activate(&next, &map, &fleet);
        if width == 4 {
            let replaced =
                prior.replace(&map, &fleet, "2", &"04".repeat(32), &member(19999, 0xff))?;
            assert_eq!(replaced.widths, prior.widths);
            assert!(replaced.follows(&prior, &map, &fleet));
            let mut flattened = replaced.clone();
            flattened.widths = vec![1, 4];
            assert!(!flattened.follows(&prior, &map, &fleet));
            let mut drifted = replaced.clone();
            drifted.owners[0] = (19998, [0xee; 32]);
            assert!(!drifted.follows(&prior, &map, &fleet));
            prior = activate(&replaced, &map, &fleet);
        }
    }
    assert!(prior.encode(&map, &fleet).len() < manifest::MAX_BYTES);
    assert!(prior.append(&map, &fleet, &member(19109, 9)).is_err());
    let mut exhausted = prior.clone();
    exhausted.generation = u64::MAX;
    assert!(
        exhausted
            .replace(&map, &fleet, "7", &"09".repeat(32), &member(19109, 0xf8))
            .is_err()
    );
    Ok(())
}

#[test]
fn decoding_rejects_resealed_wrong_widths_domains_and_impossible_generations() -> Result<()> {
    let (map, fleet) = fixture();
    let genesis = Epoch::initial(&map);
    let first = activate(
        &genesis.append(&map, &fleet, &member(19102, 3))?,
        &map,
        &fleet,
    );
    let second = first.append(
        &map,
        &fleet,
        &format!("{},{}", member(19103, 4), member(19104, 5)),
    )?;
    let bytes = second.encode(&map, &fleet);
    let raw = std::str::from_utf8(&bytes)?;
    let (body, _) = raw.rsplit_once("sha256 ").unwrap();
    let reseal = |text: &str| format!("{text}sha256 {:x}\n", Sha256::digest(text)).into_bytes();

    for bad in [
        "",
        "widths 1 4\n",
        "widths 1 2 3\n",
        "widths 1 2 4 4\n",
        "widths 1 4 2 4\n",
        "widths 0 2 4\n",
        "widths 2 3 4\n",
        "widths 1 02 4\n",
        "widths 1 2 4 5 6 7 8 9 10\n",
        "widths 1 2 18446744073709551616\n",
        "widths 1  2 4\n",
    ] {
        assert!(
            Epoch::decode(&map, &fleet, &reseal(&body.replace("widths 1 2 4\n", bad))).is_err(),
            "{bad:?}"
        );
    }
    for bad in [
        body.replacen("roster-v2", "roster-v1", 1),
        body.replacen("roster-v2", "roster-v3", 1),
        body.replacen(" 2 ", " 1 ", 1),
        body.replacen(" 2 ", " 01 ", 1),
        format!("{body}\n"),
    ] {
        assert!(
            Epoch::decode(&map, &fleet, &reseal(&bad)).is_err(),
            "{bad:?}"
        );
    }
    let mut malformed = activate(&second, &map, &fleet).replace(
        &map,
        &fleet,
        "3",
        &"05".repeat(32),
        &member(19105, 6),
    )?;
    malformed.generation = 2;
    assert!(Epoch::decode(&map, &fleet, &malformed.encode(&map, &fleet)).is_err());

    let mut foreign = fleet.clone();
    foreign.digest = [0x55; 32];
    assert!(Epoch::decode(&map, &foreign, &bytes).is_err());
    let mut forged = first;
    forged.parent = [0x55; 32];
    assert!(Epoch::decode(&map, &fleet, &forged.encode(&map, &fleet)).is_err());
    assert!(Epoch::decode(&map, &fleet, &bytes[..bytes.len() - 1]).is_err());
    assert!(Epoch::decode(&map, &fleet, &vec![0; manifest::MAX_BYTES + 1]).is_err());
    Ok(())
}

#[test]
fn wide_heads_bind_widths_and_reject_resealed_downgrades() -> Result<()> {
    let (map, fleet) = fixture();
    let genesis = Epoch::initial(&map);
    let additions = (12u8..=19)
        .map(|i| member(19100 + u16::from(i), i))
        .collect::<Vec<_>>()
        .join(",");
    assert!(
        genesis
            .append(&map, &fleet, &format!("{additions},{}", member(19210, 22)))
            .is_err()
    );
    let prepared = genesis.append(&map, &fleet, &additions)?;
    assert_eq!(prepared.widths, [1, 9]);
    assert!(prepared.follows(&genesis, &map, &fleet));
    let bytes = prepared.encode(&map, &fleet);
    assert_eq!(Epoch::decode(&map, &fleet, &bytes)?, prepared);
    assert!(bytes.starts_with(b"forge-disposable-roster-v3\n"));
    let active = activate(&prepared, &map, &fleet);
    let replaced = active.replace(&map, &fleet, "8", &"13".repeat(32), &member(19876, 21))?;
    assert!(replaced.follows(&active, &map, &fleet));
    activate(&replaced, &map, &fleet);
    let text = std::str::from_utf8(&bytes)?;
    let (body, _) = text.rsplit_once("sha256 ").unwrap();
    for bad in [
        body.replace(V3, V2),
        body.replace(V3, V1),
        body.replace("widths 1 9", "widths 1 8 9"),
        body.replace("widths 1 9", "widths 1 09"),
        body.replace("widths 1 9", "widths 1 10"),
    ] {
        assert!(Epoch::decode(&map, &fleet, &manifest::finish(bad)).is_err());
    }
    Ok(())
}

#[test]
fn maximum_rolling_record_fits_without_relaxing_legacy_limits() -> Result<()> {
    let (map, fleet) = fixture();
    let mut epoch = Epoch::initial(&map);
    epoch.owners.extend((1..ROLLING_LIMIT).map(|i| {
        let mut pin = [0; 32];
        pin[..2].copy_from_slice(&(i as u16).to_le_bytes());
        (20000 + i as u16, pin)
    }));
    epoch.widths = (1..=ROLLING_LIMIT).collect();
    epoch.parent = [1; 32];
    epoch.generation = u64::MAX - 1;
    epoch.change = Change::Append;
    assert!(epoch.append(&map, &fleet, &member(19999, 19)).is_err());
    let last = ROLLING_LIMIT - 1;
    let next = epoch.replace(
        &map,
        &fleet,
        &last.to_string(),
        &hex(epoch.owners[last].1),
        &member(19999, 19),
    )?;
    let bytes = next.encode(&map, &fleet);
    assert!((manifest::MAX_BYTES + 1..=WIDE_HEAD_BYTES).contains(&bytes.len()));
    assert_eq!(Epoch::decode(&map, &fleet, &bytes)?, next);
    for pos in [0, bytes.len() / 2, bytes.len() - 2] {
        let mut corrupt = bytes.clone();
        corrupt[pos] ^= 1;
        assert!(Epoch::decode(&map, &fleet, &corrupt).is_err());
    }
    let mut invalid = epoch.clone();
    invalid.owners[256] = invalid.owners[last];
    assert!(Epoch::decode(&map, &fleet, &invalid.encode(&map, &fleet)).is_err());
    invalid = epoch.clone();
    invalid.widths.drain(1..=8);
    assert!(Epoch::decode(&map, &fleet, &invalid.encode(&map, &fleet)).is_err());
    invalid = epoch;
    invalid.owners.push((19999, [19; 32]));
    invalid.widths.push(ROLLING_LIMIT + 1);
    assert!(Epoch::decode(&map, &fleet, &invalid.encode(&map, &fleet)).is_err());
    let (mut typed, _) = fixture();
    typed.digest = [0x55; 32];
    typed.profile = super::super::super::Profile::Turnover;
    assert!(Epoch::decode(&typed, &fleet, &invalid.encode(&typed, &fleet)).is_err());
    Ok(())
}

#[test]
fn typed_layout_uses_the_same_wide_heads_and_refuses_foreign_records() -> Result<()> {
    use super::super::super::Profile;

    let (standard, fleet) = fixture();
    let (mut map, _) = fixture();
    map.digest = [0x55; 32];
    map.profile = Profile::Turnover;
    let genesis = Epoch::initial(&map);
    let additions = (2..=9)
        .map(|slot| member(19100 + u16::from(slot), slot + 20))
        .collect::<Vec<_>>();
    let eight = genesis.append(&map, &fleet, &additions[..7].join(","))?;
    let eight = activate(&eight, &map, &fleet);
    let nine = eight.append(&map, &fleet, &additions[7])?;
    let bytes = nine.encode(&map, &fleet);
    assert_eq!(nine.widths, [1, 8, 9]);
    assert!(bytes.starts_with(b"forge-disposable-roster-v3\n"));
    assert_eq!(Epoch::decode(&map, &fleet, &bytes)?, nine);
    assert!(Epoch::decode(&standard, &fleet, &bytes).is_err());
    let text = std::str::from_utf8(&bytes)?;
    let (body, _) = text.rsplit_once("sha256 ").unwrap();
    for magic in [V1, V2, "forge-disposable-roster-v4"] {
        let unsupported = manifest::finish(body.replacen(V3, magic, 1));
        assert!(Epoch::decode(&map, &fleet, &unsupported).is_err());
    }
    Ok(())
}
