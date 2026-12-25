use super::*;

fn options(args: &[&str]) -> Result<Options> {
    Options::parse(args.iter().copied().map(OsString::from).collect())
}

#[test]
fn matrix_options_keep_original_defaults_and_resource_caps() {
    let default = options(&["--model-only"]).unwrap();
    assert_eq!(default.counts, [64, 1024]);
    assert_eq!((default.size, default.trials), (4096, 1));
    let live = options(&[
        "--objects=64,1024",
        "./forge",
        "--object-bytes",
        "16384",
        "--trials",
        "3",
        "--no-owner-phases",
    ])
    .unwrap();
    assert_eq!(live.counts, [64, 1024]);
    assert_eq!((live.size, live.trials), (16384, 3));
    assert!(!live.phases);
    for args in [
        &["--model-only", "./forge"][..],
        &["--objects=64,64", "--model-only"],
        &["--objects=1,2,3,4,5", "--model-only"],
        &["--objects=0001", "--model-only"],
        &["--objects=4097", "--object-bytes=16384", "--model-only"],
        &[
            "--objects=16381,16382,16383,16384",
            "--trials=5",
            "--model-only",
        ],
        &["--trials=6", "--model-only"],
    ] {
        assert!(options(args).is_err(), "{args:?}");
    }
}

#[test]
fn corpus_matches_the_node_model_at_both_sizes() {
    for (count, size, expected) in [
        (
            1,
            4096,
            "356800052b3a22dd2f083a8c348c08d59a0ef6b65190bb664b88b1ec31432c4b",
        ),
        (
            64,
            4096,
            "e8fa9c14a387ac451739f18ba964034c9c52a2d9b2d8ce9c0d7799236ec8bceb",
        ),
        (
            1024,
            4096,
            "e6b8676de3403ee4c1fbc9679108340ea9dfc2252cfd3055fdc3f18f26e4d58b",
        ),
        (
            1,
            16384,
            "a59b07531254e1d0cc7a2ec38486c697c4be9001eeaf8e26769a24abc6f12862",
        ),
    ] {
        assert_eq!(Corpus::new(count, size).unwrap().fingerprint, expected);
    }
}

#[test]
fn source_work_counts_unique_payload_and_profile_audits() {
    let tracked = Profile::Tracked.source_work(1024, 4096);
    assert_eq!(tracked["liveObjects"], 1024);
    assert_eq!(tracked["occupancyChunkRows"], 0);
    assert_eq!(tracked["auditManifestReferences"], 1024);
    assert_eq!(tracked["auditSha256InputBytes"], 8 << 20);
    assert_eq!(
        Profile::Inventory.source_work(7, 4096)["occupancyChunkRows"],
        7
    );
    assert_eq!(Profile::Fifo.source_work(7, 4096)["retentionQueueRows"], 7);
    assert_eq!(
        Profile::Default.source_work(7, 4096)["auditSegmentReadBytes"],
        0
    );
}
