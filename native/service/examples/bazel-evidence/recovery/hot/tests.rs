use super::*;
use sha2::{Digest, Sha256};

#[test]
fn frontend_announces_two_fresh_loopback_listeners() {
    let router = "127.0.0.1:9000".parse().unwrap();
    let valid = b"127.0.0.1:9001 metrics=127.0.0.1:9002\n";
    assert_eq!(
        announcement(valid, router).unwrap(),
        (
            "127.0.0.1:9001".parse().unwrap(),
            "127.0.0.1:9002".parse().unwrap()
        )
    );
    for invalid in [
        &valid[..valid.len() - 1],
        b"0.0.0.0:9001 metrics=127.0.0.1:9002\n",
        b"127.0.0.1:9000 metrics=127.0.0.1:9002\n",
        b"127.0.0.1:9001 metrics=127.0.0.1:9000\n",
        b"127.0.0.1:9001 metrics=127.0.0.1:9001\n",
        b"127.0.0.1:9001 metrics=127.0.0.1:0\n",
        b"127.0.0.1:9001 metrics=127.0.0.1:9002\nextra\n",
    ] {
        assert!(announcement(invalid, router).is_err(), "{invalid:?}");
    }
}

#[test]
fn fixture_artifacts_have_distinct_digests_and_exact_resident_bytes() {
    let artifact = |data: &[u8]| Artifact {
        sha256: format!("{:x}", Sha256::digest(data)),
        bytes: data.len(),
    };
    let a = artifact(b"one");
    let b = artifact(b"two!");
    let c = artifact(b"three!");
    assert_eq!(artifact_bytes([&a, &b, &c]).unwrap(), 13);
    let duplicate = Artifact {
        sha256: a.sha256.clone(),
        bytes: a.bytes + 1,
    };
    assert!(artifact_bytes([&a, &b, &duplicate]).is_err());
    assert!(artifact_bytes([&a, &b, &artifact(b"")]).is_err());
    let malformed = Artifact {
        sha256: c.sha256.to_ascii_uppercase(),
        bytes: c.bytes,
    };
    assert!(artifact_bytes([&a, &b, &malformed]).is_err());
    let too_large = Artifact {
        bytes: MAX_ARTIFACT + 1,
        ..c
    };
    assert!(artifact_bytes([&a, &b, &too_large]).is_err());
}

const WARM: &str = concat!(
    "# TYPE forge_cache_frontend_ram_resident_bytes gauge\n",
    "forge_cache_frontend_ram_resident_bytes 13\n",
    "forge_cache_frontend_ram_resident_keys 3\n",
    "forge_cache_frontend_ram_hits_total 24\n",
    "forge_cache_frontend_ram_misses_total 3\n",
    "forge_cache_frontend_ram_verified_fills_total 3\n",
    "forge_cache_frontend_ram_failures_total 0\n",
    "forge_cache_frontend_ram_evictions_total 0\n",
    "forge_cache_frontend_ram_coalesced_joins_total 0\n",
);

#[test]
fn reject_duplicate_missing_and_noncanonical_metrics() {
    for invalid in [
        format!("{WARM}forge_cache_frontend_ram_hits_total 24\n"),
        WARM.replace("forge_cache_frontend_ram_verified_fills_total 3\n", ""),
        WARM.replace("hits_total 24", "hits_total 024"),
        WARM.replace("hits_total 24", "hits_total 24.0"),
        WARM.replace("hits_total 24", "hits_total{extra=\"true\"} 24"),
    ] {
        assert!(Metrics::parse(&invalid).is_err(), "{invalid}");
    }
}

#[test]
fn all_accounting_fields_must_match_the_read_phase() {
    let warm = Metrics {
        bytes: 13,
        keys: 3,
        hits: 24,
        misses: 3,
        fills: 3,
        ..Metrics::default()
    };
    Metrics::parse(WARM).unwrap().expect("warm", warm).unwrap();
    for (before, after) in [
        ("resident_bytes 13", "resident_bytes 14"),
        ("resident_keys 3", "resident_keys 2"),
        ("hits_total 24", "hits_total 23"),
        ("misses_total 3", "misses_total 4"),
        ("verified_fills_total 3", "verified_fills_total 4"),
        ("failures_total 0", "failures_total 1"),
        ("evictions_total 0", "evictions_total 1"),
        ("coalesced_joins_total 0", "coalesced_joins_total 1"),
    ] {
        let counters = Metrics::parse(&WARM.replacen(before, after, 1)).unwrap();
        assert!(counters.expect("warm", warm).is_err(), "{after}");
    }
}
