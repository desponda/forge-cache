use super::*;
use std::os::unix::fs::DirBuilderExt;

const LAYOUT: &str = "forge-disposable-layout-v1\ncas ";
const REPLACED: usize = 1;

fn pin(seed: usize) -> String {
    format!("{seed:064x}")
}

fn member(port: usize, identity: usize) -> String {
    format!("{port}={}", pin(identity))
}

#[test]
fn replacement_requires_fresh_port_and_pin_and_keeps_width_at_limit() {
    let old = (1..=MAX_STORES).map(|i| member(i, i)).collect::<Vec<_>>();
    let layout = format!(
        "{LAYOUT}{}\nactions {}\n",
        member(6000, 6000),
        member(6001, 6001)
    );
    let slot = Slot::parse("1", &pin(2)).unwrap();
    let candidate = member(5000, 5000);
    let target = slot.target(&old, &candidate, layout.as_bytes()).unwrap();
    assert_eq!(target.len(), MAX_STORES);
    assert_eq!(target[1], candidate);
    assert_eq!(target[0], old[0]);
    assert_eq!(target[2..], old[2..]);
    for conflict in [
        member(2, 5000),
        member(5000, 2),
        member(1, 5000),
        member(5000, 1),
        member(6000, 5000),
        member(5000, 6001),
    ] {
        assert!(slot.target(&old, &conflict, layout.as_bytes()).is_err());
    }
    assert!(Slot::parse("01", &pin(2)).is_err());
    assert!(
        Slot::parse("1", &pin(3))
            .unwrap()
            .target(&old, &candidate, layout.as_bytes())
            .is_err()
    );
}

struct Temp(PathBuf);

impl Drop for Temp {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn row(info: Value, owners: &[String]) -> Receipt {
    let mut row = Receipt::parse(format!("{info}\n").into_bytes()).unwrap();
    row.roster = owners.to_vec();
    row
}

#[test]
fn replacement_reconciles_lost_replies_from_exact_roots_and_journal() {
    let path = std::env::temp_dir().join(format!("rolling-rotate-test-{}", std::process::id()));
    fs::DirBuilder::new().mode(0o700).create(&path).unwrap();
    let temp = Temp(fs::canonicalize(path).unwrap());
    let map = temp.0.join("layout");
    let old = (1..=9).map(|i| member(19000 + i, i)).collect::<Vec<_>>();
    let layout = format!(
        "{LAYOUT}{}\nactions {}\n",
        old[..2].join(","),
        member(20000, 30)
    );
    fs::write(&map, &layout).unwrap();
    let service = temp.0.join("forge-service");
    fs::write(&service, b"").unwrap();
    let roots = [temp.0.join("a"), temp.0.join("b")].to_vec();
    for root in &roots {
        fs::create_dir(root).unwrap();
    }
    let base = sha(layout.as_bytes());
    let ids = [pin(32), pin(33)];
    let fleet = enrollment(&base, &[&ids[0], &ids[1]]);
    let parent = pin(34);
    let before = ids
        .iter()
        .map(|id| {
            row(
                json!({
                    "base_sha256": base, "fleet_sha256": fleet, "root_id": id,
                    "head_sha256": parent, "parent_sha256": pin(35), "proposal_root": ids[0],
                    "phase": "active", "change": "append", "generation": 3,
                    "replaced_slot": null, "cas_count": old.len()
                }),
                &old,
            )
        })
        .collect::<Vec<_>>();
    let replacement = Slot::parse("1", &pin(2)).unwrap();
    let plan = intent(
        service,
        map,
        roots,
        before,
        &parent,
        replacement,
        member(19150, 36),
    )
    .unwrap();
    let journal = Journal::create(temp.0.join("operation"), &plan.encode()).unwrap();
    let plan = Intent::decode_operation(&journal.intent().unwrap(), true).unwrap();
    assert!(Intent::decode(&journal.intent().unwrap()).is_err());
    let mut unacknowledged: Value = serde_json::from_slice(&plan.encode()).unwrap();
    unacknowledged["replacement"]["old_owner_fenced"] = json!(false);
    assert!(Intent::decode_operation(&serde_json::to_vec(&unacknowledged).unwrap(), true).is_err());

    let next = |i: usize, phase: &str, head: String| {
        let mut info = plan.before[i].info.clone();
        info["parent_sha256"] = json!(parent);
        info["head_sha256"] = json!(head);
        info["change"] = json!("replace");
        info["replaced_slot"] = json!(REPLACED);
        info["generation"] = json!(4);
        info["phase"] = json!(phase);
        row(info, &plan.roster)
    };
    let target = pin(37);
    let prepared = next(0, "prepared", target.clone());
    let active = next(0, "active", target.clone());
    let follower = next(1, "prepared", target.clone());
    assert_eq!(
        classify_reconciliation(&plan, &journal, &[prepared.clone(), plan.before[1].clone()])
            .unwrap(),
        (vec![Phase::Prepared, Phase::Before], Some(target.clone()))
    );
    keep(&journal, "prepared", 0, &prepared).unwrap();
    assert_eq!(
        classify_reconciliation(&plan, &journal, &[active.clone(), follower.clone()]).unwrap(),
        (vec![Phase::Active, Phase::Prepared], Some(target.clone()))
    );
    assert!(
        classify_reconciliation(&plan, &journal, &[active.clone(), plan.before[1].clone()])
            .is_err()
    );
    assert!(
        classify_reconciliation(
            &plan,
            &journal,
            &[active.clone(), next(1, "prepared", pin(38))]
        )
        .is_err()
    );
    let mut wrong_slot = follower.info.clone();
    wrong_slot["replaced_slot"] = json!(0);
    assert!(plan.classify(1, &row(wrong_slot, &plan.roster)).is_err());
    let mut wrong_roster = plan.roster.clone();
    wrong_roster.swap(0, 2);
    assert!(
        plan.classify(1, &row(follower.info, &wrong_roster))
            .is_err()
    );
    assert_eq!(
        classify_reconciliation(
            &plan,
            &journal,
            &[active, next(1, "active", target.clone())]
        )
        .unwrap(),
        (vec![Phase::Active, Phase::Active], Some(target))
    );
}
