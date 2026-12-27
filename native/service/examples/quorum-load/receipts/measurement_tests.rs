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

#[test]
fn successful_latency_pools_calls_across_uneven_lanes() {
    let mut options = options(9);
    options.clients = 4;
    let plan = options.indices();
    let ports = [19000, 19001, 19000, 19001];
    let slot = |ns, indices: &[usize], transport, items, rpc_exhaustion| wave::Slot {
        ns,
        indices: indices.to_vec(),
        outcome: rpc::Observation {
            transport,
            items,
            rpc_exhaustion,
            fatal: None,
        },
    };
    let ok = |ns, indices: &[usize]| {
        slot(
            ns,
            indices,
            Code::Ok,
            Some(vec![Code::Ok; indices.len()]),
            None,
        )
    };
    let lanes = [
        vec![ok(200, &plan[0])],
        vec![slot(
            20,
            &plan[1],
            Code::Ok,
            Some(vec![Code::Ok, Code::Aborted]),
            None,
        )],
        vec![slot(
            10,
            &plan[2],
            Code::ResourceExhausted,
            None,
            Some("owner_unary_queue"),
        )],
        vec![ok(400, &plan[3][..2]), ok(300, &plan[3][2..])],
    ];
    let report = Phase {
        elapsed: 900,
        lanes: lanes
            .into_iter()
            .enumerate()
            .map(|(index, slots)| wave::Lane {
                index,
                endpoint: index,
                slots,
            })
            .collect(),
    }
    .collect(&options, &ports, &plan, 2)
    .unwrap()
    .value;
    assert_eq!(report["rpc_calls"], 5);
    assert_eq!(report["rpc_ns"], json!({"p50":200,"p95":400,"p99":400}));
    assert_eq!(report["successful_rpc_calls"], 3);
    assert_eq!(
        report["successful_rpc_ns"],
        json!({"p50":300,"p95":400,"p99":400})
    );
    assert_eq!(report["clients"][1]["rpc"]["partial_rpcs"], 1);
    assert_eq!(
        report["clients"][2]["rpc"]["rpc_statuses"]["RESOURCE_EXHAUSTED"],
        1
    );
    for client in [1, 2] {
        assert_eq!(report["clients"][client]["rpc"]["successful_rpc_calls"], 0);
        assert!(report["clients"][client]["rpc"]["successful_rpc_ns"].is_null());
    }
    assert_eq!(
        report["clients"][3]["rpc"]["samples_ns_sorted"],
        json!([300, 400])
    );
    assert_eq!(
        report["clients"][3]["rpc"]["successful_rpc_ns"],
        json!({"p50":300,"p95":400,"p99":400})
    );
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

#[test]
fn exact_indices_cannot_hide_a_wrong_endpoint_or_a_contradictory_ack() {
    let mut options = options(8);
    options.clients = 4;
    let plan = options.indices();
    let ports = [19000, 19001, 19000, 19001];
    let collect = |endpoint, transport, items: Vec<Code>| {
        Phase {
            elapsed: 30,
            lanes: plan
                .iter()
                .enumerate()
                .map(|(client, indices)| {
                    let (endpoint, transport, items) = if client == 0 {
                        (endpoint, transport, items.clone())
                    } else {
                        (client, Code::Ok, vec![Code::Aborted; indices.len()])
                    };
                    wave::Lane {
                        index: client,
                        endpoint,
                        slots: vec![wave::Slot {
                            ns: 15,
                            indices: indices.clone(),
                            outcome: rpc::Observation {
                                transport,
                                items: Some(items),
                                fatal: None,
                                rpc_exhaustion: None,
                            },
                        }],
                    }
                })
                .collect(),
        }
        .collect(&options, &ports, &plan, 2)
    };
    let valid = collect(0, Code::Ok, vec![Code::Ok, Code::Aborted]).unwrap();
    assert_eq!(valid.confirmed, BTreeSet::from([0]));
    assert_eq!(valid.value["clients"][0]["rpc"]["port"], 19000);
    assert!(
        collect(1, Code::Ok, vec![Code::Ok; 2]).is_err(),
        "accepted successes mislabeled as results from another router"
    );
    assert!(collect(usize::MAX, Code::Ok, vec![Code::Ok; 2]).is_err());
    assert!(collect(0, Code::Unavailable, vec![Code::Ok; 2]).is_err());
    assert!(collect(0, Code::Ok, vec![Code::Ok]).is_err());
}

#[tokio::test]
async fn partial_acknowledgements_and_pending_repairs_keep_exact_readback_evidence() {
    use std::collections::VecDeque;

    let options = options(6);
    let blobs: Vec<_> = (0..options.count)
        .map(|index| Blob::new(options.first + index as u64))
        .collect();
    let expected: BTreeMap<_, _> = blobs
        .iter()
        .enumerate()
        .map(|(index, blob)| (blob.digest.hash.as_str(), index))
        .collect();
    let before = Cut {
        generation: 1,
        epoch: 5,
        revision: 6,
    };
    let mut rows: Vec<_> = [1, 4]
        .iter()
        .map(|&index| {
            json!({
                "sha256": blobs[index].digest.hash,
                "size": "4096",
                "mod_revision": "8",
            })
        })
        .collect();
    rows.sort_unstable_by(|left, right| left["sha256"].as_str().cmp(&right["sha256"].as_str()));
    let page = json!({
        "schema": "forge-quorum-inventory-v1", "kind": "receipts",
        "placement_revision": 5, "generation": 1, "revision": 8,
        "entries": rows, "remaining": 0, "next_cursor": null,
    });
    let status = json!({
        "state": "active", "acks": 2, "generation": 1, "revision": 5,
        "objects": 2, "actions": 0, "repairs": 1,
    });
    let mut calls = VecDeque::from([
        ("quorum-inventory", &["receipts", "64", "-"][..], page),
        ("quorum-status", &[][..], status),
    ]);
    let audit = audit(&options, &before, &expected, async |verb, args| {
        let (wanted_verb, wanted_args, reply) = calls.pop_front().expect("unexpected audit RPC");
        assert_eq!((verb, args), (wanted_verb, wanted_args));
        Ok(reply)
    })
    .await
    .unwrap();
    assert!(calls.is_empty());
    assert_eq!(audit.committed, BTreeSet::from([1, 4]));
    assert_eq!(audit.repairs, 1);

    // 0 has a reply but no receipt. 4 has a receipt but no reply. Neither
    // should be dropped, and refused keys outside both sets stay excluded.
    let acks = BTreeSet::from([0, 1]);
    let lanes = options.indices();
    assert_eq!(readback_plan(&lanes, &acks, Some(&audit)), [vec![0, 1, 4]]);
    assert_eq!(readback_plan(&lanes, &acks, None), [vec![0, 1]]);

    // Exactly matching the complete ledger and verifying all bytes still
    // fails while the owner has a pending ticket.
    let audit = Audit {
        committed: (0..options.count).collect(),
        ..audit
    };
    let all = || Report {
        confirmed: audit.committed.clone(),
        fatal: false,
        elapsed: 1,
        value: Value::Null,
    };
    assert!(!trial_passed(options.count, &all(), &all(), Some(&audit)));
    assert!(trial_passed(
        options.count,
        &all(),
        &all(),
        Some(&Audit {
            repairs: 0,
            ..audit
        })
    ));
}
