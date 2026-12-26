use super::*;
use tonic::Code;

fn options(count: usize) -> Options {
    let args = [
        "/forge",
        "/catalog",
        "2",
        "100000",
        &count.to_string(),
        "1",
        "19000",
        "19001",
    ]
    .map(str::to_owned);
    Options::parse(&args).unwrap()
}

#[test]
fn equal_rpc_totals_cannot_hide_replayed_or_misassigned_objects() {
    let options = options(3);
    let make_phase = |indices: &[usize]| Phase {
        elapsed: 30,
        lanes: vec![wave::Lane {
            index: 0,
            endpoint: 0,
            slots: indices
                .iter()
                .map(|&index| wave::Slot {
                    ns: 5,
                    indices: vec![index],
                    outcome: rpc::Observation {
                        transport: Code::Ok,
                        items: Some(vec![Code::Ok]),
                        fatal: None,
                        rpc_exhaustion: None,
                    },
                })
                .collect(),
        }],
    };
    let plan = options.indices();
    let collect = |indices: &[usize]| make_phase(indices).collect(&options, &[19000], &plan, 1);
    let measured = collect(&[0, 1, 2]).unwrap();
    assert_eq!(measured.value["rpc_calls"], 3);
    assert_eq!(measured.confirmed, BTreeSet::from([0, 1, 2]));
    for bad in [[0, 1, 1], [0, 1, 3], [0, 2, 1]] {
        let error = collect(&bad)
            .err()
            .expect("misassigned RPC evidence accepted");
        assert_eq!(
            error.to_string(),
            "client 0 RPC sequence differs from fixture"
        );
    }
}

#[tokio::test]
async fn expired_reconciliation_keeps_exact_unattempted_keys_without_a_channel() {
    let options = options(7);
    let blobs: Vec<_> = (0..options.count)
        .map(|i| Blob::new(options.first + i as u64))
        .collect();
    // Treat this as the union of write acknowledgements and catalog rows.
    // An unrelated offered key (6) and the measured successes stay out.
    let accepted = [vec![0, 1, 2, 3, 4, 5]];
    let measured = BTreeSet::from([0, 2, 4]);
    let report = reconcile::run(
        &options,
        &blobs,
        &accepted,
        &measured,
        &[],
        &[19001],
        Instant::now() - crate::RUN_LIMIT,
    )
    .await;
    assert_eq!(report["rpc_calls"], 0);
    assert_eq!(report["offered_items"], 3);
    assert_eq!(report["attempted_items"], 0);
    assert_eq!(report["not_attempted_items"], 3);
    assert_eq!(report["verified_items"], 0);
    assert_eq!(report["clients"][0]["rpc"]["port"], 19001);
    assert_eq!(report["clients"][0]["not_attempted_items"], 3);
    assert_eq!(
        report["unreconciled_keys"],
        json!([
            {"id": 100001, "sha256": blobs[1].digest.hash, "size_bytes": 4096},
            {"id": 100003, "sha256": blobs[3].digest.hash, "size_bytes": 4096},
            {"id": 100005, "sha256": blobs[5].digest.hash, "size_bytes": 4096},
        ])
    );
}
