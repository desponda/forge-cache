use super::{ErrorKind, Location, Segment, append_fault, cas_dir, location};
use std::{
    fs,
    panic::{AssertUnwindSafe, catch_unwind, panic_any},
    path::Path,
};

const PREFIX: &[u8] = b"kept";
const PREFIX_END: u64 = PREFIX.len() as u64;
const TOTAL: u64 = 8;
const CAPACITY: u64 = 16;

fn assert_recovery(path: &Path, mut segment: Segment, kept: &Location, tail: &[u8]) {
    let bytes = [PREFIX, tail].concat();
    assert_eq!(segment.len(), PREFIX_END + TOTAL);
    assert_eq!(fs::read(path).unwrap(), bytes);
    assert_eq!(segment.read(kept).unwrap(), PREFIX);
    assert!(segment.ensure_writable().is_err());
    assert!(segment.reader().is_err());
    assert!(segment.committed_reader(PREFIX_END + 1).is_err());
    let prefix = segment.committed_reader(PREFIX_END).unwrap();
    assert_eq!(prefix.read(kept).unwrap(), PREFIX);
    assert!(prefix.read(&location(PREFIX_END, b"abc")).is_err());
    drop(prefix);

    assert!(
        segment
            .append_transaction(1, |_| panic!("fenced retry reached its fill callback"))
            .is_err()
    );
    assert!(segment.append(b"x").is_err());
    assert!(segment.discard_unpublished_tail(PREFIX_END).is_err());
    assert_eq!(segment.len(), PREFIX_END + TOTAL);
    assert_eq!(fs::read(path).unwrap(), bytes);
    drop(segment);

    let actual_end = bytes.len() as u64;
    let mut reopened = Segment::open(path, CAPACITY).unwrap();
    assert_eq!(reopened.read(kept).unwrap(), PREFIX);
    assert_eq!(reopened.len(), actual_end);
    let free = CAPACITY - actual_end;
    assert_eq!(
        reopened
            .append_transaction(free + 1, |_| panic!(
                "capacity refusal reached its fill callback"
            ))
            .unwrap_err()
            .kind(),
        ErrorKind::StorageFull
    );
    let next = [b'x'; CAPACITY as usize];
    let next = &next[..free as usize];
    assert_eq!(
        reopened
            .append_transaction(free, |window| window.write_group(&[next]))
            .unwrap(),
        actual_end
    );
    assert_eq!(reopened.len(), CAPACITY);
    assert_eq!(fs::read(path).unwrap(), [bytes.as_slice(), next].concat());
}

#[test]
fn later_group_write_failure_keeps_only_the_written_suffix() {
    let dir = cas_dir::Dir::new();
    let path = dir.0.join("segment");
    let mut segment = Segment::create(&path, CAPACITY).unwrap();
    let kept = segment.append(PREFIX).unwrap();
    let reader = segment.reader().unwrap();
    let fault = append_fault::Point::WriteAt(PREFIX_END + 3);
    let error = append_fault::at(fault, || {
        segment.append_transaction(TOTAL, |window| {
            window.write_group(&[b"abc"])?;
            window.write_group(&[b"de", b"fgh"])
        })
    })
    .unwrap_err();
    assert_eq!(error.to_string(), "injected append I/O error");
    assert_eq!(reader.read(&kept).unwrap(), PREFIX);
    assert!(reader.read(&location(PREFIX_END, b"abc")).is_err());
    drop(reader);
    assert_recovery(&path, segment, &kept, b"abc");
}

#[test]
fn sync_faults_occur_after_all_groups_finish() {
    use append_fault::Point::{AfterSync, BeforeSync};
    let dir = cas_dir::Dir::new();
    for (name, point) in [("before", BeforeSync), ("after", AfterSync)] {
        let path = dir.0.join(name);
        let mut segment = Segment::create(&path, CAPACITY).unwrap();
        let kept = segment.append(PREFIX).unwrap();
        let mut filled = false;
        let error = append_fault::at(point, || {
            segment.append_transaction(TOTAL, |window| {
                window.write_group(&[b"abc"])?;
                window.write_group(&[b"de", b"fgh"])?;
                filled = true;
                Ok(())
            })
        })
        .unwrap_err();
        assert!(filled, "{name} sync fault reached before fill completed");
        assert_eq!(error.to_string(), "injected append I/O error");
        assert_recovery(&path, segment, &kept, b"abcdefgh");
    }
}

#[test]
fn swallowed_write_fault_cannot_be_retried_inside_the_window() {
    let dir = cas_dir::Dir::new();
    let path = dir.0.join("segment");
    let mut segment = Segment::create(&path, CAPACITY).unwrap();
    let kept = segment.append(PREFIX).unwrap();
    let fault = append_fault::Point::WriteAt(PREFIX_END + 3);
    let result = append_fault::at(fault, || {
        segment.append_transaction(TOTAL, |window| {
            window.write_group(&[b"abc"])?;
            let error = window.write_group(&[b"defgh"]).unwrap_err();
            assert_eq!(error.to_string(), "injected append I/O error");
            // The injection fires once. Retrying here tests the window's
            // own failure latch, even though the callback reports success.
            assert!(window.write_group(&[b"defgh"]).is_err());
            Ok(())
        })
    });
    assert!(result.is_err());
    assert_recovery(&path, segment, &kept, b"abc");
}

#[test]
fn unwinding_after_the_last_write_still_fences_the_append() {
    struct InterruptedFill;

    let dir = cas_dir::Dir::new();
    let path = dir.0.join("segment");
    let mut segment = Segment::create(&path, CAPACITY).unwrap();
    let kept = segment.append(PREFIX).unwrap();
    let unwind = catch_unwind(AssertUnwindSafe(|| {
        segment.append_transaction(TOTAL, |window| {
            window.write_group(&[b"abc"])?;
            window.write_group(&[b"defgh"])?;
            panic_any(InterruptedFill);
        })
    }));
    assert!(unwind.is_err_and(|payload| payload.is::<InterruptedFill>()));
    assert_recovery(&path, segment, &kept, b"abcdefgh");
}

#[test]
fn one_successful_transaction_spans_a_full_four_mib_group_and_its_tail() {
    const CHUNK: usize = 64 << 10;
    const GROUP: usize = 4 << 20;
    let dir = cas_dir::Dir::new();
    let path = dir.0.join("segment");
    let data: Vec<_> = (0..64).map(|n| vec![n; CHUNK]).collect();
    let slices: Vec<_> = data.iter().map(Vec::as_slice).collect();
    let tail = b"next group";
    let bytes = (GROUP + tail.len()) as u64;
    let final_end = PREFIX_END + bytes;
    let mut segment = Segment::create(&path, final_end).unwrap();
    let kept = segment.append(PREFIX).unwrap();
    let start = segment
        .append_transaction(bytes, |window| {
            window.write_group(&slices)?;
            window.write_group(&[tail])
        })
        .unwrap();
    assert_eq!(start, PREFIX_END);
    assert_eq!(segment.len(), final_end);
    segment.validate_for_maintenance().unwrap();
    drop(segment);

    let segment = Segment::open(&path, final_end).unwrap();
    assert_eq!(segment.len(), final_end);
    let reader = segment.reader().unwrap();
    assert_eq!(reader.read(&kept).unwrap(), PREFIX);
    for (index, chunk) in slices.iter().enumerate() {
        let offset = PREFIX_END + (index * CHUNK) as u64;
        assert_eq!(reader.read(&location(offset, chunk)).unwrap(), *chunk);
    }
    let tail_offset = PREFIX_END + GROUP as u64;
    assert_eq!(reader.read(&location(tail_offset, tail)).unwrap(), tail);
}
