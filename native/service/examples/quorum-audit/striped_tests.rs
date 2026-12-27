use super::*;

const DEBT_COUNT: &[u8] = b"/forge/v1/debt";
const BORN: u64 = 54;

fn lane_key(lane: usize) -> Vec<u8> {
    format!("/forge/v1/slots/{lane}").into_bytes()
}

fn words(values: &[u64]) -> Vec<u8> {
    values.iter().copied().flat_map(u64::to_be_bytes).collect()
}

fn set_value(document: &mut Value, key: &[u8], payload: &[u64]) {
    get_row(document, key)["value"] = json!(base64(&seal(key, &words(payload))));
}

fn get_row<'a>(document: &'a mut Value, key: &[u8]) -> &'a mut Value {
    let expected = base64(key);
    document["kvs"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|row| row["key"] == expected)
        .unwrap()
}

fn row_with_origin(key: &[u8], value: &[u8], origin: u64, latest: u64, version: u64) -> Value {
    let mut result = row(key, value, latest, version);
    result["create_revision"] = json!(origin);
    result
}

fn bind(config: &mut [u8], magic: &[u8]) {
    config[..magic.len()].copy_from_slice(magic);
    let end = config.len() - 32;
    let checksum = Sha256::digest(&config[..end]);
    config[end..].copy_from_slice(&checksum);
}

fn snapshot(two_ack: bool, post_race: bool) -> (Vec<u8>, Value, [u64; 8]) {
    let (mut config, mut snapshot) = if post_race {
        post_race_fixture()
    } else {
        fixture()
    };
    bind(
        &mut config,
        if two_ack {
            format::STRIPED_TWO_ACK
        } else {
            format::STRIPED
        },
    );
    let fingerprint = Sha256::digest(&config);
    let rows = snapshot["kvs"].as_array_mut().unwrap();
    let mut counts = [0; 8];
    let mut cuts: [BTreeSet<u64>; 8] = std::array::from_fn(|_| BTreeSet::new());
    let mut action_bytes = 0;
    let mut actions = 0;
    for row in rows.iter_mut() {
        let key = encoded(row, "key", 52).unwrap();
        if key == CONFIG {
            row["value"] = json!(base64(&config));
        } else if let Some(digest) = key.strip_prefix(BLOB) {
            let lane = usize::from(digest[0] & 7);
            counts[lane] += 1;
            cuts[lane].insert(row["mod_revision"].as_u64().unwrap());
            row["value"] = json!(base64(&seal(&key, &fingerprint)));
        } else if key.starts_with(ACTION) {
            let value = encoded(row, "value", MAX_CONFIG).unwrap();
            action_bytes += format::payload(&key, &value).unwrap().len() as u64;
            actions += 1;
        }
    }
    let usage = rows.last_mut().unwrap();
    assert_eq!(usage["key"], base64(USAGE));
    usage["value"] = json!(base64(&seal(USAGE, &words(&[actions, action_bytes]))));
    usage["version"] = json!(if post_race { 73 } else { 49 });
    for (id, revisions) in cuts.iter().enumerate() {
        let key = lane_key(id);
        rows.push(row_with_origin(
            &key,
            &seal(&key, &words(&[counts[id], 8192])),
            BORN,
            revisions.last().copied().unwrap_or(BORN),
            revisions.len() as u64 + 1,
        ));
    }
    if two_ack {
        rows.push(row(DEBT_COUNT, &seal(DEBT_COUNT, &words(&[0])), BORN, 1));
    }
    snapshot["count"] = json!(rows.len());
    (config, snapshot, counts)
}

fn add_renewed_ticket(config: &[u8], document: &mut Value) -> (Vec<u8>, usize) {
    let receipt = encoded(&document["kvs"][1], "key", 52).unwrap();
    let digest = receipt.strip_prefix(BLOB).unwrap();
    let lane = usize::from(digest[0] & 7);
    let ticket = [b"/forge/v1/d/".as_slice(), digest].concat();
    let next = document["header"]["revision"].as_u64().unwrap() + 1;
    let counter = get_row(document, DEBT_COUNT);
    counter["mod_revision"] = json!(next);
    counter["version"] = json!(2);
    set_value(document, DEBT_COUNT, &[1]);
    let lane_row = get_row(document, &lane_key(lane));
    lane_row["mod_revision"] = json!(next + 1);
    lane_row["version"] = json!(lane_row["version"].as_u64().unwrap() + 2);
    let rows = document["kvs"].as_array_mut().unwrap();
    rows.push(row_with_origin(
        &ticket,
        &seal(&ticket, &Sha256::digest(config)),
        next,
        next + 1,
        2,
    ));
    document["count"] = json!(rows.len());
    document["header"]["revision"] = json!(next + 1);
    (ticket, lane)
}

#[test]
fn striped_profiles_recount_exact_corpus_and_keep_legacy_output_contract() {
    let (legacy, old) = fixture();
    let prior = check(&legacy, &old).unwrap();
    assert!(prior.get("receipt_lanes").is_none());
    for two_ack in [false, true] {
        for post_race in [false, true] {
            let (config, mut snapshot, counts) = snapshot(two_ack, post_race);
            let mut tickets = 0;
            if two_ack {
                add_renewed_ticket(&config, &mut snapshot);
                tickets = 1;
            }
            snapshot["kvs"].as_array_mut().unwrap().reverse();
            let report =
                audit(&serde_json::to_vec(&snapshot).unwrap(), &config, post_race).unwrap();
            assert_eq!(report["blob_keys"], counts.iter().sum::<u64>());
            assert_eq!(report["repair_tickets"], tickets);
            assert_eq!(report["action_bytes"], if post_race { 7493 } else { 5620 });
            for (id, count) in counts.into_iter().enumerate() {
                assert_eq!(
                    report["receipt_lanes"][id],
                    json!({"lane":id,"used":count,"limit":8192})
                );
            }
        }
    }
}

#[test]
fn striped_rejects_redistributed_counts_and_invalid_lane_limits_or_origin() {
    let (config, clean, counts) = snapshot(false, false);
    let mut document = clean.clone();
    set_value(&mut document, &lane_key(0), &[counts[0] + 1, 8192]);
    set_value(&mut document, &lane_key(1), &[counts[1] - 1, 8192]);
    rejects(&config, &document, "lane usage differs");

    let mut document = clean.clone();
    set_value(&mut document, &lane_key(0), &[counts[0], 8193]);
    rejects(&config, &document, "limits do not sum");

    let mut document = clean.clone();
    get_row(&mut document, &lane_key(0))["create_revision"] = json!(BORN - 1);
    rejects(&config, &document, "lane origin differs");

    let mut document = clean.clone();
    let counter = get_row(&mut document, &lane_key(0));
    *counter = row(
        &lane_key(0),
        &seal(&lane_key(0), &words(&[counts[0], 8192])),
        BORN,
        1,
    );
    rejects(&config, &document, "newer than its striped lane");

    let mut document = clean;
    set_value(&mut document, USAGE, &[72, 24, 5620]);
    rejects(&config, &document, "invalid usage record length");
}

#[test]
fn striped_refuses_partial_ranges_and_noncanonical_lane_keys() {
    let (config, clean, counts) = snapshot(true, false);
    let mut document = clean.clone();
    document["more"] = json!(true);
    rejects(&config, &document, "complete catalog range");

    let mut document = clean;
    let alternate = b"/forge/v1/slots/07";
    *get_row(&mut document, &lane_key(7)) = row(
        alternate,
        &seal(alternate, &words(&[counts[7], 8192])),
        BORN,
        1,
    );
    rejects(&config, &document, "invalid striped lane key");
}

#[test]
fn striped_debt_requires_matching_receipt_count_seal_and_revision() {
    let (config, mut valid, _) = snapshot(true, false);
    let (ticket, lane) = add_renewed_ticket(&config, &mut valid);
    let mut document = valid.clone();
    set_value(&mut document, DEBT_COUNT, &[0]);
    rejects(&config, &document, "counter origin or count differs");

    let mut document = valid.clone();
    get_row(&mut document, DEBT_COUNT)["create_revision"] = json!(BORN - 1);
    rejects(&config, &document, "counter origin or count differs");

    let mut document = valid.clone();
    let wrong = [b"/forge/v1/d/".as_slice(), &[0xcd; 32], &7u64.to_be_bytes()].concat();
    let revision = valid["header"]["revision"].as_u64().unwrap();
    *get_row(&mut document, &ticket) =
        row(&wrong, &seal(&wrong, &Sha256::digest(&config)), revision, 1);
    rejects(&config, &document, "no matching receipt");

    let mut document = valid.clone();
    get_row(&mut document, &ticket)["value"] = json!(base64(&seal(&ticket, &[0; 32])));
    rejects(&config, &document, "repair ticket fingerprint differs");

    let mut document = valid.clone();
    get_row(&mut document, &ticket)["create_revision"] = json!(BORN);
    rejects(&config, &document, "ticket creation is outside");

    let mut document = valid;
    get_row(&mut document, &lane_key(lane))["mod_revision"] = json!(revision - 1);
    rejects(&config, &document, "newer than its striped lane");
}

#[test]
fn striped_rejects_disallowed_bootstrap_and_rewritten_config() {
    let (config, clean, _) = snapshot(false, false);
    for magic in [b"forge-catalog-config-2a\0", b"forge-catalog-config-2L\0"] {
        let mut unsupported = config.clone();
        bind(&mut unsupported, magic);
        rejects(&unsupported, &clean, "invalid configuration magic");
    }

    let mut changed = clean.clone();
    let row = get_row(&mut changed, CONFIG);
    row["version"] = json!(2);
    row["mod_revision"] = json!(BORN + 1);
    rejects(&config, &changed, "immutable catalog key was modified");

    let mut changed = clean.clone();
    let mut second = config.clone();
    bind(&mut second, format::STRIPED_TWO_ACK);
    get_row(&mut changed, CONFIG)["value"] = json!(base64(&second));
    rejects(&config, &changed, "configuration differs");

    let original = serde_json::to_string(&clean).unwrap();
    let duplicate = format!("{{\"count\":{},{}", clean["count"], &original[1..]);
    assert!(
        audit(duplicate.as_bytes(), &config, false)
            .unwrap_err()
            .contains("duplicate JSON field")
    );
}
