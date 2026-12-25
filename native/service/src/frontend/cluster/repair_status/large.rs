use super::*;
use crate::cas_dir::Dir;
use sha2::{Digest as _, Sha256};

const BASE: [Ports; 1] = [[41001, 41002, 41003]];
const EXTRA: Ports = [41004, 41005, 41006];
const GEN: u64 = 7;
const BIG: u64 = 128 << 20;
const SMALL: u64 = (16 << 20) + 37;

fn publish(dir: &Path, large: bool) {
    let base = format!(
        "{}\n[[41001,41002,41003]]\n",
        if large {
            "forge-large-static-v1"
        } else {
            "forge-static-v1"
        }
    );
    let seal = Sha256::digest(base.as_bytes());
    fs::write(dir.join("placement.v1"), format!("{base}{seal:x}\n")).unwrap();
    Members {
        large,
        generation: GEN,
        ids: (1..=6).map(|tag| [tag; 32]).collect(),
        added: vec![(EXTRA, 2)],
    }
    .publish(dir, &BASE)
    .unwrap();
}

fn report() -> Value {
    json!({
        "version": 1,
        "generation": "7",
        "entries": 2,
        "capacity": 65_536,
        "logical_bytes": BIG + SMALL,
        "groups": [
            { "group": 0, "entries": 1, "logical_bytes": BIG },
            { "group": 1, "entries": 1, "logical_bytes": SMALL }
        ],
    })
}

#[tokio::test]
async fn large_status_checks_live_revision_and_returns_unchanged_public_json() {
    let dir = Dir::new();
    let root = &dir.0;
    publish(root, true);
    let namespace = root.to_str().unwrap();
    assert!(
        read_layout(namespace).is_err(),
        "standard reader accepted a large base"
    );
    let (base, members) = status_membership(namespace).unwrap();
    assert_eq!(base, BASE);
    assert!(members.large);
    assert_eq!(members.ports(&base).unwrap(), [BASE[0], EXTRA]);

    let fingerprint = format!(
        "{:x}",
        Sha256::digest(fs::read(root.join("members.v1")).unwrap())
    );
    let public = report();
    let mut wrong_generation = public.clone();
    wrong_generation["generation"] = json!("07");
    let mut wrong_total = public.clone();
    wrong_total["logical_bytes"] = json!(BIG);
    let replies = [
        json!({ "membership_fingerprint": "f".repeat(64), "report": public }),
        json!({ "membership_fingerprint": fingerprint, "report": wrong_generation }),
        json!({ "membership_fingerprint": fingerprint, "report": wrong_total }),
        json!({ "membership_fingerprint": fingerprint, "report": public }),
    ];
    let (addr, uid) = endpoint(root).unwrap();
    let listener = UnixListener::bind_addr(&addr).unwrap();
    let answering = tokio::spawn(async move {
        for reply in replies {
            let (mut stream, _) = timeout(DEADLINE, listener.accept()).await.unwrap().unwrap();
            assert_eq!(stream.peer_cred().unwrap().uid(), uid);
            timeout(DEADLINE, stream.write_all(reply.to_string().as_bytes()))
                .await
                .unwrap()
                .unwrap();
        }
    });

    for error in [
        REVISION_MISMATCH,
        REVISION_MISMATCH,
        "invalid repair status totals",
    ] {
        assert_eq!(read_status(namespace).await.unwrap_err().to_string(), error);
    }
    assert_eq!(read_status(namespace).await.unwrap(), public);
    timeout(DEADLINE, answering).await.unwrap().unwrap();
}

#[test]
fn profile_substitution_rejects_both_directions_without_changing_the_files() {
    let large = Dir::new();
    let standard = Dir::new();
    publish(&large.0, true);
    publish(&standard.0, false);
    let large_members = fs::read(large.0.join("members.v1")).unwrap();
    let standard_members = fs::read(standard.0.join("members.v1")).unwrap();
    assert_ne!(large_members, standard_members);
    for (dir, foreign) in [(&large.0, &standard_members), (&standard.0, &large_members)] {
        let layout = fs::read(dir.join("placement.v1")).unwrap();
        fs::write(dir.join("members.v1"), foreign).unwrap();
        let result = status_membership(dir.to_str().unwrap());
        assert!(
            result.is_err(),
            "a valid membership from another profile was accepted"
        );
        assert_eq!(fs::read(dir.join("placement.v1")).unwrap(), layout);
        assert_eq!(fs::read(dir.join("members.v1")).unwrap(), *foreign);
    }
}

#[test]
fn report_totals_and_row_sizes_are_bounded_by_the_committed_profile() {
    let valid = report();
    validate_totals(&valid, 2, BIG).unwrap();
    assert!(validate_totals(&valid, 2, 16 << 20).is_err());
    assert!(validate_totals(&valid, 1, BIG).is_err());

    let mut order = valid.clone();
    order["groups"].as_array_mut().unwrap().swap(0, 1);
    assert!(validate_totals(&order, 2, BIG).is_err());

    let mut overflow = valid.clone();
    overflow["groups"][0]["logical_bytes"] = json!(u64::MAX);
    assert!(validate_totals(&overflow, 2, BIG).is_err());

    let mut over_cap = valid.clone();
    over_cap["groups"][0]["entries"] = json!(65_536);
    over_cap["entries"] = json!(65_537);
    assert!(validate_totals(&over_cap, 2, BIG).is_err());

    let mut too_large = valid.clone();
    too_large["groups"][0]["logical_bytes"] = json!(BIG + 1);
    too_large["logical_bytes"] = json!(BIG + SMALL + 1);
    assert!(validate_totals(&too_large, 2, BIG).is_err());
}
