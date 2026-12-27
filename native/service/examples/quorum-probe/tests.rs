use super::*;
use std::collections::BTreeSet;

#[test]
fn cli_bounds_primary_and_reserved_ranges() {
    let opts = Options::parse(["seed", "65535", "2147483616", "32"]).unwrap();
    assert_eq!(
        (opts.port, opts.first, opts.count),
        (65535, REFUSAL_BASE - 32, 32)
    );
    let opts = Options::parse(["action-hit", "9093", "2147483616", "32"]).unwrap();
    assert_eq!(opts.mode.name(), "action-hit");
    assert_eq!(opts.first + opts.count, REFUSAL_BASE);
    let opts = Options::parse(["missing", "1", "4294967264", "32"]).unwrap();
    assert_eq!(opts.first + opts.count - 1, MAX_ID);
    let opts = Options::parse(["owner-audit", "19101", "2147483648", "8"]).unwrap();
    assert_eq!(
        (opts.mode, opts.port, opts.first, opts.count),
        (Mode::OwnerAudit, 19101, REFUSAL_BASE, 8)
    );
    for args in [
        ["unexpected", "1", "0", "1"],
        ["verify", "0", "0", "1"],
        ["verify", "65536", "0", "1"],
        ["verify", "1", "-1", "1"],
        ["verify", "1", "0", "0"],
        ["verify", "1", "0", "33"],
        ["action-hit", "1", "2147483647", "2"],
        ["action-hit", "1", "0", "33"],
        ["read-only", "1", "2147483647", "2"],
        ["unavailable", "1", "2147483648", "1"],
        ["seed", "1", "2147483648", "1"],
        ["missing", "1", "4294967295", "2"],
        ["missing", "1", "18446744073709551615", "2"],
        ["owner-audit", "0", "2147483648", "8"],
        ["owner-audit", "19101", "4294967295", "2"],
        ["owner-audit", "19101", "2147483648", "33"],
    ] {
        assert!(Options::parse(args).is_err(), "accepted {args:?}");
    }
}

#[test]
fn fixture_pins_payloads_and_reserves_disjoint_refusal_ids() {
    let record = Record::new(0);
    assert_eq!(
        record.action.hash,
        "b0bbb8231c3dcabb57911f7ed1d81959c80cd3fb7c7e151e8f308c130a20a132"
    );
    for (blob, (size, hash)) in record.blobs().into_iter().zip([
        (
            64,
            "8633d1d22692163e3ed044c38e229a0ffe7e605778daf266286080dab0b38b7a",
        ),
        (
            131089,
            "8f18fef122d75b7109eb8e2a5a1905e3bce903f453df26be957656ba33fe6bfc",
        ),
        (
            73,
            "18f763c6421c42ef4cfc90938c86bef7cf2f5807b944b09d38d2ba5ce40cb9e6",
        ),
    ]) {
        assert_eq!(blob.digest.size_bytes, size);
        assert_eq!(blob.digest.hash, hash);
    }
    let mut seen = BTreeSet::new();
    for id in [
        0,
        1,
        REFUSAL_BASE - 1,
        REFUSAL_BASE,
        REFUSAL_BASE + 1,
        MAX_ID,
    ] {
        let record = Record::new(id);
        let [output, stdout, stderr] = record.blobs();
        let before = record.result(true);
        let after = record.result(false);
        assert_ne!(before, after);
        assert_eq!(before.stdout_digest, Some(stderr.digest.clone()));
        assert_eq!(after.stdout_digest, Some(stdout.digest.clone()));
        assert_eq!(after.stderr_digest, Some(stderr.digest.clone()));
        assert_eq!(after.output_files[0].digest, Some(output.digest.clone()));
        for digest in [
            &output.digest,
            &stdout.digest,
            &stderr.digest,
            &record.action,
        ] {
            assert!(
                seen.insert(digest.hash.clone()),
                "shared digest for record {id}"
            );
        }
    }
}

#[test]
fn action_lookup_requires_exact_replacement() {
    let record = Record::new(17);
    let latest = record.result(false);
    assert!(check_action("get", Ok(latest.clone()), &latest).is_ok());
    assert!(check_action("get", Ok(record.result(true)), &latest).is_err());
    let mut broken = latest.clone();
    broken.stderr_digest = None;
    assert!(check_action("get", Ok(broken), &latest).is_err());
}
