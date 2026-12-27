use super::Segment;
use crate::{
    MAX,
    segment::{append_fault, cas_dir::Dir, location},
};
use std::{
    fs,
    io::ErrorKind,
    panic::{AssertUnwindSafe, catch_unwind, panic_any},
};

const PACKED_LIMIT: usize = 4 << 20;

#[test]
fn packed_append_accepts_both_exact_caps_and_preserves_chunk_offsets() {
    let dir = Dir::new();
    let path = dir.0.join("segment");
    let mut packed = vec![0; PACKED_LIMIT];
    for (i, chunk) in packed.chunks_exact_mut(MAX).enumerate() {
        chunk.fill(i as u8 + 1);
    }
    let singles = std::array::from_fn::<_, 64, _>(|i| 240 - i as u8);
    let total = (PACKED_LIMIT + singles.len()) as u64;
    let prefix = b"old";
    let capacity = prefix.len() as u64 + total;
    let mut segment = Segment::create(&path, capacity).unwrap();
    let old = segment.append(prefix).unwrap();
    let start = segment
        .append_transaction(total, |window| {
            window.write_packed(&packed, &[MAX; PACKED_LIMIT / MAX])?;
            window.write_packed(&singles, &[1; 64])
        })
        .unwrap();
    assert_eq!(start, prefix.len() as u64);
    assert_eq!(segment.len(), capacity);
    drop(segment);

    let segment = Segment::open(&path, capacity).unwrap();
    assert_eq!(segment.len(), capacity);
    assert_eq!(segment.read(&old).unwrap(), prefix);
    for (i, chunk) in packed.chunks_exact(MAX).enumerate() {
        let offset = start + (i * MAX) as u64;
        assert_eq!(segment.read(&location(offset, chunk)).unwrap(), chunk);
    }
    for (i, byte) in singles.iter().enumerate() {
        let offset = start + (PACKED_LIMIT + i) as u64;
        let expected = [*byte];
        assert_eq!(
            segment.read(&location(offset, &expected)).unwrap(),
            expected
        );
    }
}

#[test]
fn packed_append_preserves_the_unaligned_prefix_and_exact_eof() {
    let dir = Dir::new();
    let path = dir.0.join("segment");
    let original = b"previous data at an unaligned end";
    let start = original.len() as u64;
    let end = start + 9;
    let mut segment = Segment::create(&path, end).unwrap();
    let old = segment.append(original).unwrap();

    assert_eq!(
        segment
            .append_transaction(9, |window| {
                window.write_packed(b"abcde", &[1, 4])?;
                window.write_packed(b"fghi", &[3, 1])
            })
            .unwrap(),
        start
    );
    assert_eq!(segment.len(), end);
    drop(segment);

    let segment = Segment::open(&path, end).unwrap();
    assert_eq!(segment.len(), end);
    assert_eq!(segment.read(&old).unwrap(), original);
    for (offset, expected) in [(0, b"a".as_slice()), (1, b"bcde"), (5, b"fgh"), (8, b"i")] {
        assert_eq!(
            segment.read(&location(start + offset, expected)).unwrap(),
            expected
        );
    }
    assert_eq!(
        fs::read(&path).unwrap(),
        [original.as_slice(), b"abcdefghi"].concat()
    );
}

#[test]
fn malformed_packed_groups_stick_without_reserving_or_writing() {
    let dir = Dir::new();
    let path = dir.0.join("segment");
    // One shared allocation exercises the first byte beyond the pack limit.
    let input = vec![7; PACKED_LIMIT + 1];
    let mut too_wide = vec![MAX; PACKED_LIMIT / MAX];
    too_wide.push(1);
    let capacity = input.len() as u64 + 3;
    let mut segment = Segment::create(&path, capacity).unwrap();
    segment.append(b"old").unwrap();

    for (name, bytes, lengths, offered) in [
        ("empty group", &input[..0], &[][..], 1),
        ("too many chunks", &input[..65], &[1; 65], 65),
        ("zero length", &input[..1], &[0, 1], 1),
        ("oversize chunk", &input[..MAX + 1], &[MAX + 1], MAX + 1),
        (
            "oversize pack",
            input.as_slice(),
            too_wide.as_slice(),
            input.len(),
        ),
        ("sum too small", &input[..4], &[1, 2], 4),
        ("sum too large", &input[..3], &[2, 2], 4),
        ("exceeds reservation", &input[..4], &[2, 2], 3),
    ] {
        let result = segment.append_transaction(offered as u64, |window| {
            assert_eq!(
                window.write_packed(bytes, lengths).unwrap_err().kind(),
                ErrorKind::InvalidInput,
                "{name}"
            );
            assert!(window.write_packed(b"x", &[1]).is_err(), "{name}");
            assert!(window.write_group(&[b"x"]).is_err(), "{name}");
            Ok(())
        });
        assert!(result.is_err(), "{name}");
        assert_eq!(segment.len(), 3, "{name}");
        assert_eq!(fs::read(&path).unwrap(), b"old", "{name}");
        segment.ensure_writable().unwrap();
    }
    assert_eq!(
        segment
            .append_transaction(1, |w| w.write_packed(b"x", &[1]))
            .unwrap(),
        3
    );
    assert_eq!(fs::read(&path).unwrap(), b"oldx");
}

#[test]
fn packed_write_error_fences_the_append_and_recovery_keeps_only_written_bytes() {
    let dir = Dir::new();
    for (name, fault_at, suffix) in [("first", 3, b"".as_slice()), ("later", 6, b"abc")] {
        let path = dir.0.join(name);
        let mut segment = Segment::create(&path, 32).unwrap();
        let old = segment.append(b"old").unwrap();
        let fault = append_fault::Point::WriteAt(fault_at);
        let result = append_fault::at(fault, || {
            segment.append_transaction(7, |window| {
                let result = window
                    .write_packed(b"abc", &[1, 2])
                    .and_then(|()| window.write_packed(b"defg", &[2, 2]));
                assert_eq!(result.unwrap_err().kind(), ErrorKind::Other);
                assert!(window.write_packed(b"defg", &[2, 2]).is_err());
                Ok(())
            })
        });
        assert!(result.is_err());
        assert_eq!(segment.len(), 10);
        assert!(segment.ensure_writable().is_err());
        assert!(segment.committed_reader(4).is_err());
        assert_eq!(
            segment.committed_reader(3).unwrap().read(&old).unwrap(),
            b"old"
        );
        let physical = [b"old".as_slice(), suffix].concat();
        assert_eq!(fs::read(&path).unwrap(), physical);
        drop(segment);

        let mut reopened = Segment::open(&path, 32).unwrap();
        assert_eq!(reopened.len(), physical.len() as u64);
        reopened.discard_unpublished_tail(3).unwrap();
        assert_eq!(reopened.read(&old).unwrap(), b"old");
        assert_eq!(fs::read(&path).unwrap(), b"old");
    }
}

#[test]
fn unwinding_after_packed_append_fences_publication_until_reopen() {
    let dir = Dir::new();
    let path = dir.0.join("segment");
    let prefix = b"old";
    let start = prefix.len() as u64;
    let end = start + 7;
    let mut segment = Segment::create(&path, end).unwrap();
    let old = segment.append(prefix).unwrap();
    let result = catch_unwind(AssertUnwindSafe(|| {
        segment.append_transaction(7, |window| {
            window.write_packed(b"abc", &[2, 1])?;
            panic_any(17_u32);
        })
    }));
    let unwind = result.unwrap_err();
    assert_eq!(unwind.downcast_ref::<u32>(), Some(&17));
    assert_eq!(segment.len(), end);
    assert!(segment.ensure_writable().is_err());
    assert!(segment.committed_reader(start + 1).is_err());
    assert_eq!(
        segment.committed_reader(start).unwrap().read(&old).unwrap(),
        prefix
    );
    assert!(
        segment
            .append_transaction(1, |_| panic!("fenced append accepted a retry"))
            .is_err()
    );
    drop(segment);

    let mut reopened = Segment::open(&path, end).unwrap();
    assert_eq!(reopened.len(), start + 3);
    assert_eq!(fs::read(&path).unwrap(), b"oldabc");
    reopened.discard_unpublished_tail(start).unwrap();
    reopened.ensure_writable().unwrap();
    assert_eq!(reopened.read(&old).unwrap(), prefix);
    assert_eq!(fs::read(&path).unwrap(), prefix);
}
