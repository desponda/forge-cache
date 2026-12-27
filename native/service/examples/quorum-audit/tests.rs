use super::*;
use sha2::{Digest as _, Sha256};

fn base64(bytes: &[u8]) -> String {
    const ALPHABET: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut result = String::new();
    for chunk in bytes.chunks(3) {
        let first = chunk[0];
        let second = chunk.get(1).copied().unwrap_or(0);
        let third = chunk.get(2).copied().unwrap_or(0);
        result.push(ALPHABET[(first >> 2) as usize] as char);
        result.push(ALPHABET[(((first & 3) << 4) | (second >> 4)) as usize] as char);
        result.push(if chunk.len() >= 2 {
            ALPHABET[(((second & 15) << 2) | (third >> 6)) as usize] as char
        } else {
            '='
        });
        result.push(if chunk.len() == 3 {
            ALPHABET[(third & 63) as usize] as char
        } else {
            '='
        });
    }
    result
}

fn seal(key: &[u8], payload: &[u8]) -> Vec<u8> {
    let digest = Sha256::new()
        .chain_update(b"forge-catalog-record\0")
        .chain_update([1])
        .chain_update((key.len() as u64).to_be_bytes())
        .chain_update(key)
        .chain_update((payload.len() as u64).to_be_bytes())
        .chain_update(payload)
        .finalize();
    [&[1][..], &digest[..], payload].concat()
}

fn configuration() -> Vec<u8> {
    let mut config = format::MAGIC.to_vec();
    config.extend(101u64.to_le_bytes());
    config.extend(1u64.to_le_bytes());
    for id in 201u64..204 {
        config.extend(id.to_le_bytes());
        config.extend((id as u16).to_le_bytes());
    }
    config.push(1);
    for i in 1u8..4 {
        config.extend((9090 + u16::from(i)).to_le_bytes());
        config.extend([i; 32]);
    }
    config.extend(Sha256::digest(&config));
    config
}

fn row(key: &[u8], value: &[u8], modified: u64, version: u64) -> Value {
    json!({
        "key": base64(key),
        "value": base64(value),
        "create_revision": modified - (version - 1),
        "mod_revision": modified,
        "version": version,
    })
}

fn fixture() -> (Vec<u8>, Value) {
    let config = configuration();
    let fingerprint = Sha256::digest(&config);
    let (blobs, actions) = corpus::expected();
    let mut rows = vec![row(CONFIG, &config, 54, 1)];
    // Model 48 publication transactions for 72 blobs, followed by two
    // consecutive mutations per action. Each transaction also updates usage.
    for (i, (hash, size)) in blobs.into_iter().enumerate() {
        let key = [BLOB, &hash[..], &size.to_be_bytes()].concat();
        let i = i as u64;
        let revision = 55 + if i < 48 { i / 2 } else { i - 24 };
        rows.push(row(&key, &seal(&key, &fingerprint), revision, 1));
    }
    let mut action_bytes = 0;
    for (i, ((hash, size), payload)) in actions.into_iter().enumerate() {
        let key = [ACTION, &hash[..], &size.to_be_bytes()].concat();
        rows.push(row(&key, &seal(&key, &payload), 104 + 2 * i as u64, 2));
        action_bytes += payload.len() as u64;
    }
    let usage = [72, 24, action_bytes].map(u64::to_be_bytes).concat();
    rows.push(row(USAGE, &seal(USAGE, &usage), 150, 97));
    let document = json!({
        "header": {"cluster_id": 101, "member_id": 202, "revision": 150, "raft_term": 5},
        "count": rows.len(),
        "kvs": rows,
    });
    (config, document)
}

fn check(config: &[u8], snapshot: &Value) -> Result<Value> {
    audit(&serde_json::to_vec(snapshot).unwrap(), config, false)
}

fn rejects(config: &[u8], snapshot: &Value, label: &str) {
    let message = check(config, snapshot).unwrap_err();
    assert!(message.contains(label), "expected {label}, got {message}");
}

#[test]
fn expected_probe_keys_match_the_pinned_first_record() {
    let hex = |bytes: &[u8]| {
        bytes
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>()
    };
    let (blobs, actions) = corpus::expected();
    let valid_blobs: BTreeSet<_> = blobs
        .into_iter()
        .map(|(hash, size)| (hex(&hash), size))
        .collect();
    for (hash, size) in [
        (
            "8633d1d22692163e3ed044c38e229a0ffe7e605778daf266286080dab0b38b7a",
            64,
        ),
        (
            "8f18fef122d75b7109eb8e2a5a1905e3bce903f453df26be957656ba33fe6bfc",
            131_089,
        ),
        (
            "18f763c6421c42ef4cfc90938c86bef7cf2f5807b944b09d38d2ba5ce40cb9e6",
            73,
        ),
    ] {
        assert!(valid_blobs.contains(&(hash.into(), size)));
    }
    let first_action = actions
        .iter()
        .find_map(|((hash, size), payload)| {
            (hex(hash) == "b0bbb8231c3dcabb57911f7ed1d81959c80cd3fb7c7e151e8f308c130a20a132"
                && *size == 30)
                .then_some(payload)
        })
        .expect("pinned record zero action");
    assert_eq!(first_action.len(), 232);
    assert_eq!(
        hex(&Sha256::digest(first_action)),
        "cec79ba402bd68268eaa7d43f8c1ec9690fdce31ea44db23e7133efea2af9105"
    );
}

#[test]
fn exact_snapshot_accepts_both_omitted_and_explicit_zero_leases() {
    let (config, mut document) = fixture();
    document["kvs"][1]["lease"] = json!(0);
    document["more"] = json!(false);
    document["kvs"].as_array_mut().unwrap().reverse();
    let parsed = check(&config, &document).unwrap();
    assert_eq!(
        parsed,
        json!({"revision": 150, "records": 24, "blob_keys": 72,
        "action_keys": 24, "action_bytes": 5620,
        "config_sha256": format!("{:x}", Sha256::digest(&config)),
        "owner_pins": ["01".repeat(32), "02".repeat(32), "03".repeat(32)]})
    );
}

#[test]
fn usage_and_config_revisions_fence_every_published_row() {
    let (config, valid) = fixture();
    let mut stale_usage = valid.clone();
    stale_usage["kvs"][97]["mod_revision"] = json!(149);
    stale_usage["kvs"][97]["version"] = json!(96);
    rejects(&config, &stale_usage, "newer than the usage revision");

    let mut late_blob = valid.clone();
    late_blob["header"]["revision"] = json!(151);
    late_blob["kvs"][1]["create_revision"] = json!(151);
    late_blob["kvs"][1]["mod_revision"] = json!(151);
    rejects(&config, &late_blob, "newer than the usage revision");

    let mut wrong_origin = valid.clone();
    wrong_origin["kvs"][97]["create_revision"] = json!(55);
    wrong_origin["kvs"][97]["version"] = json!(96);
    rejects(
        &config,
        &wrong_origin,
        "configuration and usage creation revisions",
    );

    let mut early_blob = valid;
    early_blob["kvs"][1]["create_revision"] = json!(54);
    early_blob["kvs"][1]["mod_revision"] = json!(54);
    rejects(&config, &early_blob, "created before or with the catalog");
}

#[test]
fn incomplete_extra_malformed_and_wrong_cluster_snapshots_fail() {
    let (config, valid) = fixture();
    let mut document = valid.clone();
    document["count"] = json!(97);
    rejects(&config, &document, "complete catalog rows");
    document = valid.clone();
    document["more"] = json!(true);
    rejects(&config, &document, "complete catalog rows");
    document = valid.clone();
    document["kvs"].as_array_mut().unwrap().pop();
    rejects(&config, &document, "complete catalog rows");
    document = valid.clone();
    document["kvs"][2] = document["kvs"][1].clone();
    rejects(&config, &document, "duplicate catalog key");
    document = valid.clone();
    document["kvs"][1] = row(
        b"/forge/v1/x/readonly",
        &seal(b"/forge/v1/x/readonly", b""),
        55,
        1,
    );
    rejects(&config, &document, "unexpected catalog key prefix");
    document = valid.clone();
    document["header"]["cluster_id"] = json!(0);
    rejects(&config, &document, "pinned catalog");
    document["header"]["cluster_id"] = json!(101);
    document["header"]["member_id"] = json!(300);
    rejects(&config, &document, "pinned catalog");
    let valid_wire = serde_json::to_vec(&valid).unwrap();
    assert!(audit(&valid_wire[..valid_wire.len() - 1], &config, false).is_err());
    assert!(bounded(&[0u8; 5][..], 4).is_err());
}

#[test]
fn misbound_config_receipts_and_action_values_fail_even_with_valid_checksums() {
    let (config, valid) = fixture();
    let mut document = valid.clone();
    let mut bad_config = config.clone();
    let body_len = bad_config.len() - 32;
    bad_config[body_len - 1] ^= 1;
    rejects(&bad_config, &valid, "configuration checksum");
    let digest = Sha256::digest(&bad_config[..body_len]);
    bad_config[body_len..].copy_from_slice(&digest);
    document["kvs"][0] = row(CONFIG, &bad_config, 54, 1);
    rejects(&config, &document, "configuration differs");

    let blob_key = encoded(&valid["kvs"][1], "key", 60).unwrap();
    document = valid.clone();
    document["kvs"][1] = row(&blob_key, &seal(&blob_key, &[0; 32]), 55, 1);
    rejects(&config, &document, "blob fingerprint");
    let mut wrong_size = blob_key.clone();
    let last = wrong_size.last_mut().unwrap();
    *last ^= 1;
    document["kvs"][1] = row(
        &wrong_size,
        &seal(&wrong_size, &Sha256::digest(&config)),
        55,
        1,
    );
    rejects(
        &config,
        &document,
        "unexpected blob digest or declared size",
    );

    document = valid.clone();
    document["kvs"][1]["version"] = json!(2);
    document["kvs"][1]["mod_revision"] = json!(56);
    rejects(&config, &document, "immutable catalog key");
    document = valid.clone();
    document["kvs"][1]["lease"] = json!(5);
    rejects(&config, &document, "nonzero lease");
    document = valid.clone();
    document["kvs"][1]["mod_revision"] = json!(151);
    rejects(&config, &document, "invalid catalog key revision");

    let key = encoded(&valid["kvs"][73], "key", 60).unwrap();
    let mut value = encoded(&valid["kvs"][73], "value", MAX_CONFIG).unwrap();
    *value.last_mut().unwrap() ^= 1;
    document = valid.clone();
    document["kvs"][73] = row(&key, &value, 104, 2);
    rejects(&config, &document, "record checksum");
    document["kvs"][73] = row(&key, &seal(&key, &value[33..]), 104, 2);
    rejects(&config, &document, "final committed result");

    document = valid;
    let usage = [72u64, 24, 1000].map(u64::to_be_bytes).concat();
    document["kvs"][97] = row(USAGE, &seal(USAGE, &usage), 150, 97);
    rejects(&config, &document, "usage does not match");
}

fn post_race_fixture() -> (Vec<u8>, Value) {
    let (config, mut document) = fixture();
    let mut new_blobs = BTreeSet::new();
    let race = corpus::race(&mut new_blobs);
    let fingerprint = Sha256::digest(&config);
    let rows = document["kvs"].as_array_mut().unwrap();
    rows.pop();
    for (i, (hash, size)) in new_blobs.into_iter().enumerate() {
        let key = [BLOB, &hash[..], &size.to_be_bytes()].concat();
        rows.push(row(&key, &seal(&key, &fingerprint), 151 + i as u64, 1));
    }
    let mut action_bytes = 5620;
    for ((hash, size), action) in race {
        let key = [ACTION, &hash[..], &size.to_be_bytes()].concat();
        let payload = &action.candidates[action.round % 2];
        action_bytes += payload.len() as u64;
        rows.push(row(
            &key,
            &seal(&key, payload),
            225 + 3 * action.round as u64,
            3,
        ));
    }
    assert_eq!(action_bytes, 7493);
    let usage = [144, 32, action_bytes].map(u64::to_be_bytes).concat();
    rows.push(row(USAGE, &seal(USAGE, &usage), 246, 193));
    document["count"] = json!(rows.len());
    document["header"]["revision"] = json!(246);
    (config, document)
}

#[test]
fn post_race_snapshot_requires_exact_rows_and_winner_values() {
    let (config, snapshot) = post_race_fixture();
    let check = |snapshot: &Value| audit(&serde_json::to_vec(snapshot).unwrap(), &config, true);
    let receipt = check(&snapshot).unwrap();
    assert_eq!(receipt["records"], 48);
    assert_eq!(receipt["blob_keys"], 144);
    assert_eq!(receipt["action_keys"], 32);
    assert_eq!(receipt["action_bytes"], 7493);
    assert_eq!(receipt["race_winners"], json!([1, 2, 1, 2, 1, 2, 1, 2]));

    let mut mutated = snapshot.clone();
    mutated["kvs"].as_array_mut().unwrap().remove(97);
    assert!(check(&mutated).unwrap_err().contains("178 complete"));

    let race_index = 169;
    let key = encoded(&snapshot["kvs"][race_index], "key", 60).unwrap();
    let wrong = encoded(&snapshot["kvs"][race_index + 1], "value", MAX_CONFIG).unwrap();
    mutated = snapshot.clone();
    let modified = number(&snapshot["kvs"][race_index], "mod_revision").unwrap();
    mutated["kvs"][race_index] = row(&key, &seal(&key, &wrong[33..]), modified, 3);
    assert!(check(&mutated).unwrap_err().contains("either exact winner"));

    mutated = snapshot.clone();
    mutated["kvs"][race_index]["version"] = json!(2);
    assert!(check(&mutated).unwrap_err().contains("two overwrites"));
}

#[test]
fn decoder_rejects_noncanonical_padding_and_bounds() {
    assert_eq!(format::base64("Zg==", 1).unwrap(), b"f");
    assert_eq!(format::base64("Zm8=", 2).unwrap(), b"fo");
    assert_eq!(format::base64("Zm9v", 3).unwrap(), b"foo");
    for bad in ["Zg=", "Zh==", "Zm9=", "Zg==AAAA", "Zg=-", "====", "AAA!"] {
        assert!(format::base64(bad, 12).is_err(), "{bad}");
    }
    assert!(format::base64("Zm9v", 2).is_err());
}

#[path = "striped_tests.rs"]
mod striped_tests;
