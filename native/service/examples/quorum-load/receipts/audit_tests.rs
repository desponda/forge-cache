use super::*;
use tonic::Code;

fn options(count: usize, clients: usize) -> Options {
    Options::parse(&[
        "/forge".to_owned(),
        "/catalog".to_owned(),
        "2".to_owned(),
        "100000".to_owned(),
        count.to_string(),
        clients.to_string(),
        "19000".to_owned(),
        "19001".to_owned(),
    ])
    .unwrap()
}

#[test]
fn inventory_refuses_malformed_or_inconsistent_cut_fields() {
    let valid = json!({
        "schema": "forge-quorum-inventory-v1",
        "kind": "receipts",
        "generation": 7,
        "placement_revision": 40,
        "revision": 42,
    });
    assert_eq!(
        cut(&valid).unwrap(),
        Cut {
            generation: 7,
            epoch: 40,
            revision: 42,
        }
    );
    for (field, value) in [
        ("schema", json!("forge-quorum-inventory-v2")),
        ("kind", json!("actions")),
        ("generation", json!(0)),
        ("generation", json!(-1)),
        ("placement_revision", json!("40")),
        ("placement_revision", json!(0)),
        ("revision", json!(39)),
        ("revision", json!(i64::MAX as u64 + 1)),
        ("revision", Value::Null),
    ] {
        let mut malformed = valid.clone();
        malformed[field] = value;
        assert!(cut(&malformed).is_err(), "accepted {malformed}");
    }
    for field in [
        "schema",
        "kind",
        "generation",
        "placement_revision",
        "revision",
    ] {
        let mut missing = valid.clone();
        missing.as_object_mut().unwrap().remove(field);
        assert!(cut(&missing).is_err(), "accepted missing {field}");
    }
}

#[test]
fn status_must_match_placement_policy_and_exact_receipt_count() {
    let cut = Cut {
        generation: 7,
        epoch: 40,
        revision: 42,
    };
    let options = options(4, 1);
    let status = json!({
        "state": "active", "acks": 2, "generation": 7,
        "revision": 40, "objects": 4, "actions": 0,
    });
    assert!(status_ok(&status, &options, &cut, 4));
    for (field, value) in [
        ("state", json!("prepared")),
        ("acks", json!(3)),
        ("generation", json!(8)),
        ("revision", json!(42)),
        ("objects", json!(5)),
        ("objects", json!("4")),
        ("actions", json!(1)),
    ] {
        let mut mismatch = status.clone();
        mismatch[field] = value;
        assert!(!status_ok(&mismatch, &options, &cut, 4), "{mismatch}");
    }
    assert!(!status_ok(&status, &options, &cut, 0));
}

fn slot(
    ns: u64,
    indices: &[usize],
    transport: Code,
    items: Option<Vec<Code>>,
    fatal: Option<&'static str>,
) -> wave::Slot {
    wave::Slot {
        ns,
        indices: indices.to_vec(),
        outcome: rpc::Observation {
            transport,
            rpc_exhaustion: None,
            items,
            fatal,
        },
    }
}

#[test]
fn phase_keeps_slowest_refusal_and_distinguishes_unknown_from_negative_items() {
    let options = options(8, 4);
    let phase = Phase {
        elapsed: 110,
        lanes: vec![
            wave::Lane {
                index: 0,
                endpoint: 0,
                slots: vec![slot(
                    10,
                    &[0, 1],
                    Code::Ok,
                    Some(vec![Code::Ok, Code::Aborted]),
                    None,
                )],
            },
            wave::Lane {
                index: 1,
                endpoint: 1,
                slots: vec![slot(100, &[2, 3], Code::DeadlineExceeded, None, None)],
            },
            wave::Lane {
                index: 2,
                endpoint: 2,
                slots: vec![slot(5, &[4, 5], Code::Ok, Some(vec![Code::Ok; 2]), None)],
            },
            wave::Lane {
                index: 3,
                endpoint: 3,
                slots: vec![slot(
                    40,
                    &[6, 7],
                    Code::Ok,
                    None,
                    Some("duplicate digest in batch reply"),
                )],
            },
        ],
    };
    let report = phase
        .collect(
            &options,
            &[19000, 19001, 19000, 19001],
            &options.indices(),
            BATCH,
        )
        .unwrap();
    assert!(report.fatal);
    assert_eq!(report.confirmed, BTreeSet::from([0, 4, 5]));
    assert_eq!(report.elapsed, 110);
    assert_eq!(report.value["rpc_calls"], 4);
    assert_eq!(
        report.value["rpc_ns"],
        json!({"p50": 10, "p95": 100, "p99": 100})
    );

    let clients = report.value["clients"].as_array().unwrap();
    assert_eq!(clients.len(), 4);
    assert_eq!(clients[0]["confirmed_ids"], json!([100000]));
    assert_eq!(
        clients[0]["rpc"]["item_statuses"],
        json!({"OK": 1, "ABORTED": 1})
    );
    assert_eq!(clients[0]["rpc"]["items_without_verdict"], 0);
    assert_eq!(clients[0]["rpc"]["partial_rpcs"], 1);
    assert_eq!(clients[1]["confirmed_ids"], json!([]));
    assert_eq!(
        clients[1]["rpc"]["rpc_statuses"],
        json!({"DEADLINE_EXCEEDED": 1})
    );
    assert_eq!(clients[1]["rpc"]["item_statuses"], json!({}));
    assert_eq!(clients[1]["rpc"]["items_without_verdict"], 2);
    assert_eq!(clients[2]["confirmed_ids"], json!([100004, 100005]));
    assert_eq!(clients[2]["rpc"]["port"], clients[0]["rpc"]["port"]);
    assert_eq!(clients[3]["confirmed_ids"], json!([]));
    assert_eq!(clients[3]["rpc"]["items_without_verdict"], 2);
    assert_eq!(
        clients[3]["rpc"]["fatal"],
        "duplicate digest in batch reply"
    );
}

#[test]
fn rpc_exhaustion_totals_follow_actual_router_ports() {
    let options = options(8, 4);
    let plan = options.indices();
    let ports = [19001, 19000, 19001, 19000];
    let causes = [
        "owner_unary_queue",
        "metadata_rpc_limit",
        "owner_unary_queue",
        "other",
    ];
    let report = Phase {
        elapsed: 100,
        lanes: plan
            .iter()
            .enumerate()
            .map(|(i, items)| {
                let mut call = slot(10, items, Code::ResourceExhausted, None, None);
                call.outcome.rpc_exhaustion = Some(causes[i]);
                wave::Lane {
                    index: i,
                    endpoint: i,
                    slots: vec![call],
                }
            })
            .collect(),
    }
    .collect(&options, &ports, &plan, BATCH)
    .unwrap();
    assert!(report.confirmed.is_empty());
    assert_eq!(report.value["rpc_calls"], 4);
    assert_eq!(
        report.value["rpc_resource_exhausted_by_router"],
        json!({
            "19000": {"metadata_rpc_limit": 1, "other": 1},
            "19001": {"owner_unary_queue": 2},
        })
    );
    let lane = &report.value["clients"][0]["rpc"];
    assert_eq!(
        lane["rpc_resource_exhausted"],
        json!({"owner_unary_queue": 1})
    );
    assert_eq!(lane["rpc_statuses"], json!({"RESOURCE_EXHAUSTED": 1}));
    assert_eq!(lane["item_statuses"], json!({}));
    assert_eq!(lane["items_without_verdict"], 2);
}

#[test]
fn matched_objects_can_have_different_rpc_shapes_and_weak_tail_support() {
    let batch_sizes = |count, clients| {
        let mut sizes = options(count, clients)
            .indices()
            .iter()
            .flat_map(|lane| lane.chunks(16).map(|batch| batch.len()))
            .collect::<Vec<_>>();
        sizes.sort_unstable();
        sizes
    };
    for clients in [1, 4, 16] {
        assert_eq!(batch_sizes(1024, clients), vec![16; 64]);
    }
    assert_eq!(batch_sizes(1027, 1), [vec![3], vec![16; 64]].concat());
    for clients in [4, 16] {
        assert_eq!(
            batch_sizes(1027, clients),
            [vec![1; 3], vec![16; 64]].concat()
        );
    }

    assert!(wave::percentiles(&[]).is_null());
    let samples: Vec<u64> = (1..=256).collect();
    assert_eq!(
        wave::percentiles(&samples[..64]),
        json!({"p50":32,"p95":61,"p99":64})
    );
    assert_eq!(
        wave::percentiles(&samples),
        json!({"p50":128,"p95":244,"p99":254})
    );
}

#[test]
fn terminal_cursor_must_be_present_and_explicitly_null() {
    assert_eq!(
        next_cursor(&json!({"next_cursor": null}), 0, "old").unwrap(),
        None
    );
    assert_eq!(
        next_cursor(&json!({"next_cursor": "new"}), 1, "old").unwrap(),
        Some("new")
    );
    for (page, remaining) in [
        (json!({}), 0),
        (json!({"next_cursor": "old"}), 1),
        (json!({"next_cursor": ""}), 1),
        (json!({"next_cursor": null}), 1),
        (json!({"next_cursor": "new"}), 0),
    ] {
        assert!(next_cursor(&page, remaining, "old").is_err(), "{page}");
    }
}
