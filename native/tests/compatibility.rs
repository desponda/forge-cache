use forge_storage::split;

// Fixed lengths from src/store.mjs split() v1, independent of native Gear constants.
fn check(input: &[u8], lengths: &[usize]) {
    let mut parts = split(input);
    let mut offset = 0;
    let mut restored = Vec::with_capacity(input.len());
    for &len in lengths {
        let part = parts.next().expect("missing chunk");
        assert_eq!(part.len(), len, "boundary at offset {offset}");
        let source = &input[offset..offset + len];
        assert_eq!(part.as_ptr(), source.as_ptr(), "copied or reordered chunk");
        restored.extend_from_slice(part);
        offset += len;
    }
    assert!(parts.next().is_none(), "unexpected extra chunk");
    assert_eq!(restored, input);
}

#[test]
fn empty_and_minimum_boundary() {
    check(&[], &[]);
    for len in [1, 16_383, 16_384, 16_385] {
        check(&vec![7; len], &[len]);
    }
    // These two bytes trigger a Gear cut immediately after the skipped prefix.
    let mut data = vec![0; 16_390];
    data[16_384..16_386].copy_from_slice(&[104, 108]);
    check(&data, &[16_386, 4]);
}

#[test]
fn maximum_and_repeated_chunks() {
    let data = vec![7; 524_289];
    check(&data[..262_143], &[262_143]);
    check(&data[..262_144], &[262_144]);
    check(&data[..262_145], &[262_144, 1]);
    check(&data[..524_288], &[262_144, 262_144]);
    check(&data, &[262_144, 262_144, 1]);
}

#[test]
fn seed_42_recovers_boundaries_after_prefix_edit() {
    let mut state = 42_u32;
    let mut data = vec![b'!'];
    for _ in 0..524_288 {
        state = state.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
        data.push((state >> 24) as u8);
    }
    check(
        &data[1..],
        &[141_528, 54_025, 50_968, 57_993, 128_664, 36_626, 54_484],
    );
    check(
        &data,
        &[141_529, 54_025, 50_968, 57_993, 128_664, 36_626, 54_484],
    );
}
