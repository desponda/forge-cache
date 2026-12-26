use super::*;

fn change(operation: Operation) -> Change {
    Change {
        operation,
        generation: 0x0807_0605_0403_0201,
        attempt: 0x1817_1615_1413_1211,
        owner: 0x1234,
        candidate: [0x3c; 32],
    }
}

#[test]
fn replacement_frame_has_a_canonical_zero_generation_escape() {
    let mut expected = [0u8; 72];
    expected[16..40].copy_from_slice(&[
        2, 0, 0x34, 0x12, 0, 0, 0, 0, 1, 2, 3, 4, 5, 6, 7, 8, 0x11, 0x12, 0x13, 0x14, 0x15, 0x16,
        0x17, 0x18,
    ]);
    expected[40..].fill(0x3c);
    assert_eq!(change(Operation::Resume).encode(), expected);
    for (phase, opcode, operation) in [
        ("begin", 1, Operation::Begin),
        ("resume", 2, Operation::Resume),
        ("abort", 3, Operation::Abort),
        ("restore", 4, Operation::Restore),
    ] {
        expected[16] = opcode;
        assert_eq!(Operation::parse(phase).unwrap(), operation);
        assert_eq!(change(operation).encode(), expected);
        assert_eq!(Change::decode(&expected).unwrap(), change(operation));
    }
    for phase in ["", "BEGIN", " resume", "restore ", "copy"] {
        assert!(Operation::parse(phase).is_err());
    }
}

#[test]
fn replacement_frame_rejects_invalid_length_opcode_reserved_bytes_and_fields() {
    let valid = change(Operation::Begin).encode();
    for end in 0..72 {
        assert!(
            Change::decode(&valid[..end]).is_err(),
            "prefix length {end}"
        );
    }
    let mut oversized = valid.to_vec();
    oversized.push(0);
    assert!(Change::decode(&oversized).is_err());
    for opcode in [0, 5, 255] {
        let mut frame = valid;
        frame[16] = opcode;
        assert!(Change::decode(&frame).is_err(), "opcode {opcode}");
    }
    for offset in (0..16).chain([17, 20, 21, 22, 23]) {
        let mut frame = valid;
        frame[offset] = 1;
        assert!(Change::decode(&frame).is_err(), "reserved offset {offset}");
    }
    for field in [18..20, 24..32, 32..40, 40..72] {
        let mut frame = valid;
        frame[field].fill(0);
        assert!(Change::decode(&frame).is_err());
    }
}
