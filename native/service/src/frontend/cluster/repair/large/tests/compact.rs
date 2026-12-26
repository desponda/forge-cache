use super::*;

fn check_wire(
    lab: &Lab,
    reads: [usize; 3],
    source: usize,
    verifies: [usize; 3],
    writes: [usize; 3],
) {
    assert_eq!(
        lab.owners.each_ref().map(|owner| owner.reads.load(Relaxed)),
        reads,
        "ByteStream Read calls"
    );
    assert_eq!(lab.verifies(), verifies, "ContentVerifier Verify calls");
    assert_eq!(lab.writes(), writes, "ByteStream Write calls");
    assert_eq!(
        lab.owners
            .each_ref()
            .map(|owner| owner.read_bytes.load(Relaxed)),
        std::array::from_fn(|slot| if slot == source { SIZE } else { 0 }),
        "only the source streams data"
    );
    assert_eq!(
        lab.owners
            .each_ref()
            .map(|owner| owner.written_bytes.load(Relaxed)),
        writes.map(|count| count * SIZE),
        "each dispatched write carries the full body exactly once"
    );

    assert_eq!(
        lab.lease.files_created(),
        lab.startup_files + 1,
        "one source scratch file"
    );
    let _first = lab.lease.create(SIZE as u64).expect("first scratch slot");
    let _second = lab.lease.create(SIZE as u64).expect("second scratch slot");
}

#[tokio::test]
async fn compact_large_repair_restores_exactly_the_missing_copies() {
    struct Case {
        present: [bool; 3],
        reads: [usize; 3],
        source: usize,
        verifies: [usize; 3],
        writes: [usize; 3],
    }

    for case in [
        Case {
            present: [false, true, true],
            reads: [1, 1, 0],
            source: 1,
            verifies: [1, 0, 1],
            writes: [1, 0, 0],
        },
        Case {
            present: [true, true, false],
            reads: [1, 0, 0],
            source: 0,
            verifies: [0, 1, 2],
            writes: [0, 0, 1],
        },
        Case {
            present: [false, true, false],
            reads: [1, 1, 0],
            source: 1,
            verifies: [1, 0, 2],
            writes: [1, 0, 1],
        },
        Case {
            present: [true, true, true],
            reads: [1, 0, 0],
            source: 0,
            verifies: [0, 1, 1],
            writes: [0, 0, 0],
        },
    ] {
        let lab = Lab::start(case.present.map(|present| (present, Fault::None))).await;
        assert!(matches!(lab.copy(0, true).await, Ok(n) if n == case.writes.iter().sum::<usize>()));
        check_wire(&lab, case.reads, case.source, case.verifies, case.writes);
        assert!(
            lab.owners.iter().all(|owner| owner.present.load(Relaxed)),
            "every exact copy must exist before repair can succeed"
        );
    }
}

#[tokio::test]
async fn compact_large_repair_rejects_bad_survivor_receipt_before_upload() {
    for fault in [Fault::BadVerifyDigest, Fault::BadVerifyPin] {
        let lab = Lab::start([(false, Fault::None), (true, Fault::None), (true, fault)]).await;
        let failure = lab
            .copy(0, true)
            .await
            .expect_err("survivor proof must fail");
        assert_eq!(failure.member, 2);
        assert_eq!(failure.status.code(), Code::DataLoss);
        check_wire(&lab, [1, 1, 0], 1, [0, 0, 1], [0, 0, 0]);
        assert!(!lab.owners[0].present.load(Relaxed));
    }
}

#[tokio::test]
async fn compact_large_repair_rejects_bad_or_lost_destination_receipt_after_upload() {
    for (fault, code) in [
        (Fault::BadVerifyDigest, Code::DataLoss),
        (Fault::BadVerifyPin, Code::DataLoss),
        (Fault::LostVerifyReadback, Code::Unavailable),
    ] {
        let lab = Lab::start([(false, fault), (true, Fault::None), (false, Fault::None)]).await;
        let failure = lab
            .copy(0, true)
            .await
            .expect_err("post-write proof must fail");
        assert_eq!(failure.member, 0);
        assert_eq!(failure.status.code(), code);
        check_wire(&lab, [1, 1, 0], 1, [1, 0, 1], [1, 0, 0]);
        assert!(
            lab.owners[0].present.load(Relaxed),
            "upload was acknowledged"
        );
        assert!(
            !lab.owners[2].present.load(Relaxed),
            "extra upload dispatched"
        );
    }
}

#[tokio::test]
async fn compact_large_repair_can_roll_back_when_returning_owner_lacks_verify() {
    // The returning survivor retains its pin and large ByteStream support.
    // Visit the missing destination first so a premature write is visible.
    let lab = Lab::start([
        (false, Fault::None),
        (true, Fault::None),
        (true, Fault::VerifyUnimplemented),
    ])
    .await;
    let failure = lab
        .copy(0, true)
        .await
        .expect_err("compact repair must fail closed without Verify");
    assert_eq!(failure.member, 2);
    assert_eq!(failure.status.code(), Code::Unimplemented);
    check_wire(&lab, [1, 1, 0], 1, [0, 0, 1], [0, 0, 0]);
    assert!(!lab.owners[0].present.load(Relaxed));

    let files_before = lab.lease.files_created();
    assert!(matches!(lab.copy(0, false).await, Ok(1)));
    assert_eq!(lab.verifies(), [0, 0, 1]);
    assert_eq!(lab.writes(), [1, 0, 0]);
    assert_eq!(
        lab.owners.each_ref().map(|owner| owner.reads.load(Relaxed)),
        [3, 2, 1],
        "rollback must read the old owner and stream the new destination proof"
    );
    assert_eq!(
        lab.owners
            .each_ref()
            .map(|owner| owner.read_bytes.load(Relaxed)),
        [SIZE, 2 * SIZE, SIZE]
    );
    assert_eq!(
        lab.owners
            .each_ref()
            .map(|owner| owner.written_bytes.load(Relaxed)),
        [SIZE, 0, 0]
    );
    assert!(lab.owners.iter().all(|owner| owner.present.load(Relaxed)));
    assert_eq!(lab.lease.files_created() - files_before, 1);
    let _first = lab.lease.create(SIZE as u64).expect("first scratch slot");
    let _second = lab.lease.create(SIZE as u64).expect("second scratch slot");
}
