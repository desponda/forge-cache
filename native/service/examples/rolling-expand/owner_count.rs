//! A bounded survey of pinned owners through every enrolled control root.
use super::*;

const WIDTH: usize = 8;
const PAGE_LIMIT: usize = MAX_ROOTS * MAX_STORES.div_ceil(WIDTH);
const PAGE_BYTES: usize = 16 * 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Reading {
    Writable,
    Fenced,
    Failed,
}

fn work(count: usize, roots: usize) -> Result<usize> {
    if !(1..=MAX_STORES).contains(&count) || !(2..=MAX_ROOTS).contains(&roots) {
        return Err("invalid capacity survey owner or root count".into());
    }
    let pages = roots * count.div_ceil(WIDTH);
    if pages > PAGE_LIMIT {
        return Err("capacity survey exceeds its page work limit".into());
    }
    Ok(pages)
}

fn decimal(value: &Value) -> Option<u64> {
    let text = value.as_str()?;
    let number: u64 = text.parse().ok()?;
    (number.to_string() == text).then_some(number)
}

fn quota(value: &Value) -> Option<u64> {
    let fields = value.as_object()?;
    let used = decimal(&value["used"])?;
    let limit = decimal(&value["limit"])?;
    let remaining = decimal(&value["remaining"])?;
    (fields.len() == 3 && limit.checked_sub(used) == Some(remaining)).then_some(used)
}

fn writable(capacity: &Value) -> Option<bool> {
    // Match the page's rendered owner_capacity and the service's quota
    // consistency checks. Missing allocation evidence is valid as null.
    let fields = capacity.as_object()?;
    let end = decimal(&capacity["committed_end_bytes"])?;
    let bytes = end
        .checked_add(decimal(&capacity["reserved_tail_bytes"])?)?
        .checked_add(decimal(&capacity["action_result_bytes"])?)?;
    if fields.len() != 14
        || quota(&capacity["bytes"])? != bytes
        || quota(&capacity["objects"])? > quota(&capacity["parts"])?
    {
        return None;
    }
    for name in [
        "indexed_chunk_bytes",
        "payload_file_bytes",
        "payload_allocated_bytes",
        "index_file_bytes",
        "index_allocated_bytes",
        "payload_filesystem_available_bytes",
        "index_filesystem_available_bytes",
    ] {
        let value = fields.get(name)?;
        if !value.is_null()
            && decimal(value).is_none_or(|n| name == "indexed_chunk_bytes" && n > end)
        {
            return None;
        }
    }
    capacity["segment_writable"].as_bool()
}

fn page(raw: &[u8], root: &Receipt, start: usize) -> Result<Vec<Reading>> {
    let value: Value = serde_json::from_slice(raw)?;
    let end = (start + WIDTH).min(root.count);
    let owners = value["owners"]
        .as_array()
        .ok_or("missing capacity page rows")?;
    let expected = json!({
        "schema": "forge-disposable-capacity-page-v1",
        "base_sha256": root.info["base_sha256"],
        "fleet_sha256": root.fleet,
        "root_id": root.root,
        "generation": root.generation,
        "phase": "active",
        "head_sha256": root.head,
        "edge_adoption": "unobserved",
        "owner_count": root.count,
        "start_slot": start,
        "end_slot": end,
        "owners": owners,
    });
    if value != expected || format!("{value}\n").as_bytes() != raw || owners.len() != end - start {
        return Err("unexpected capacity page envelope or coverage".into());
    }
    owners
        .iter()
        .zip(&root.roster[start..end])
        .enumerate()
        .map(|(i, (row, member))| {
            let (port, _) = member
                .split_once('=')
                .ok_or("invalid pinned roster member")?;
            if row.as_object().map(|keys| keys.len()) != Some(4)
                || row["slot"] != json!(start + i)
                || row["port"] != json!(port.parse::<u16>()?)
            {
                return Err("unexpected ordered capacity slot".into());
            }
            match row["status"].as_str() {
                Some("ok") if writable(&row["capacity"]) == Some(true) => Ok(Reading::Writable),
                Some("write_fenced") if writable(&row["capacity"]) == Some(false) => {
                    Ok(Reading::Fenced)
                }
                Some(
                    "identity_mismatch" | "timeout" | "invalid_response" | "busy" | "unsupported"
                    | "transport_error" | "rpc_error",
                ) if row.get("capacity") == Some(&Value::Null) => Ok(Reading::Failed),
                _ => Err("ambiguous capacity row".into()),
            }
        })
        .collect()
}

#[derive(Default)]
struct Slot {
    observed: usize,
    writable: usize,
}

fn summarize(slots: &[Slot], roots: usize) -> Value {
    let count = |predicate: fn(&Slot) -> bool| slots.iter().filter(|slot| predicate(slot)).count();
    let failed_slots: Vec<_> = slots
        .iter()
        .enumerate()
        .filter_map(|(i, slot)| (slot.observed != roots).then_some(i))
        .collect();
    let writable_on_all = slots.iter().filter(|slot| slot.writable == roots).count();
    json!({
        "observed_slots": count(|slot| slot.observed > 0),
        "observed_on_all_roots": slots.len() - failed_slots.len(),
        "writable_on_all_roots": writable_on_all,
        "failed_slots": failed_slots,
        "complete": failed_slots.is_empty(),
        "all_writable": writable_on_all == slots.len(),
    })
}

fn unchanged(before: &[Receipt], after: &[Receipt]) -> Result<()> {
    if before.len() != after.len()
        || before
            .iter()
            .zip(after)
            .any(|(old, new)| old.raw != new.raw || old.roster != new.roster)
    {
        return Err("active root receipts changed during capacity survey".into());
    }
    Ok(())
}

pub(super) fn run(service: &Service, args: &[String]) -> Result<String> {
    let [forge, map, head, roots @ ..] = args else {
        return Err(super::super::USAGE.into());
    };
    if !digest(head) || !forge.starts_with('/') {
        return Err("need an absolute service path and canonical active head".into());
    }
    let forge = canonical(forge, false)?;
    let map = canonical(map, false)?;
    let roots = canonical_roots(roots)?;
    let (roots, before) = ordered_statuses(service, &forge, &map, roots)?;
    check_predecessor(&map, &roots, &before, head)?;
    let count = before[0].count;
    work(count, roots.len())?;
    let mut slots = (0..count).map(|_| Slot::default()).collect::<Vec<_>>();
    for (root_path, receipt) in roots.iter().zip(&before) {
        for start in (0..count).step_by(WIDTH) {
            let mut cmd = Command::new(&forge);
            cmd.env_clear()
                .env("LC_ALL", "C")
                .arg("disposable-live-capacity")
                .arg(&map)
                .arg(root_path)
                .args(["--page", head, &start.to_string()]);
            let raw = service.invoke(cmd, "capacity --page", root_path, PAGE_BYTES)?;
            for (slot, reading) in slots[start..].iter_mut().zip(page(&raw, receipt, start)?) {
                slot.observed += usize::from(reading != Reading::Failed);
                slot.writable += usize::from(reading == Reading::Writable);
            }
        }
    }
    let after = service.statuses(&forge, &map, &roots)?;
    check_predecessor(&map, &roots, &after, head)?;
    unchanged(&before, &after)?;
    let mut report = summarize(&slots, roots.len());
    report["schema"] = json!("forge-rolling-owner-count-v1");
    report["head_sha256"] = json!(head);
    report["generation"] = json!(before[0].generation);
    report["fleet_sha256"] = json!(before[0].fleet);
    report["roots"] = json!(roots.len());
    report["enrolled_slots"] = json!(count);
    report["edge_adoption"] = json!("unobserved");
    let report = report.to_string();
    if Instant::now() >= service.deadline {
        return Err("whole operation deadline expired".into());
    }
    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn receipt() -> Receipt {
        Receipt {
            raw: vec![],
            root: "1".repeat(64),
            head: "2".repeat(64),
            fleet: "3".repeat(64),
            generation: 2,
            roster: (0..19)
                .map(|i| format!("{}={:064x}", 19001 + i, i + 1))
                .collect(),
            count: 19,
            info: json!({"base_sha256": "4".repeat(64)}),
        }
    }

    fn capacity(writable: bool) -> Value {
        let quota = json!({"used":"0", "limit":"1", "remaining":"1"});
        json!({
            "bytes": quota, "objects": quota, "parts": quota,
            "committed_end_bytes":"0", "reserved_tail_bytes":"0", "action_result_bytes":"0",
            "segment_writable":writable, "indexed_chunk_bytes":null, "payload_file_bytes":null,
            "payload_allocated_bytes":null, "index_file_bytes":null, "index_allocated_bytes":null,
            "payload_filesystem_available_bytes":null, "index_filesystem_available_bytes":null
        })
    }

    #[test]
    fn owner_count_work_accepts_authoritative_limits() {
        assert_eq!(work(1024, 8).unwrap(), 1024);
        assert_eq!(work(1024, 2).unwrap(), 256);
        assert_eq!(work(19, 2).unwrap(), 6);
        for (owners, roots) in [(0, 2), (1025, 2), (19, 1), (19, 9)] {
            assert!(work(owners, roots).is_err());
        }
    }

    fn last_page(root: &Receipt) -> Value {
        json!({
            "schema": "forge-disposable-capacity-page-v1", "base_sha256": root.info["base_sha256"],
            "fleet_sha256": root.fleet, "root_id": root.root, "generation": 2, "phase": "active",
            "head_sha256": root.head, "edge_adoption": "unobserved", "owner_count": 19,
            "start_slot": 16, "end_slot": 19, "owners": [
                {"slot":16, "port":19017, "status":"ok", "capacity":capacity(true)},
                {"slot":17, "port":19018, "status":"write_fenced", "capacity":capacity(false)},
                {"slot":18, "port":19019, "status":"identity_mismatch", "capacity":null}
            ]
        })
    }

    #[test]
    fn owner_count_checks_partial_page_and_ambiguity() {
        let root = receipt();
        let valid = last_page(&root);
        let parse = |v: &Value| page(format!("{v}\n").as_bytes(), &root, 16);
        assert_eq!(
            parse(&valid).unwrap(),
            [Reading::Writable, Reading::Fenced, Reading::Failed]
        );
        for invalid in [json!({"segment_writable":true}), json!(null)] {
            let mut bad = valid.clone();
            bad["owners"][0]["capacity"] = invalid;
            assert!(parse(&bad).is_err());
        }
        let mut bad = valid.clone();
        bad["owners"][0]["capacity"]["bytes"]["remaining"] = json!("01");
        assert!(parse(&bad).is_err());
        let mut bad = valid.clone();
        bad["owners"][0]["capacity"]["indexed_chunk_bytes"] = json!("1");
        assert!(parse(&bad).is_err());
        let mut timeout = valid.clone();
        timeout["owners"][2]["status"] = json!("timeout");
        assert_eq!(parse(&timeout).unwrap()[2], Reading::Failed);
        for (field, value) in [
            ("phase", json!("prepared")),
            ("head_sha256", json!("5".repeat(64))),
            ("end_slot", json!(20)),
            ("root_id", json!("5".repeat(64))),
        ] {
            let mut bad = valid.clone();
            bad[field] = value;
            assert!(parse(&bad).is_err());
        }
        let mut bad = valid.clone();
        bad["owners"][1] = bad["owners"][0].clone();
        assert!(parse(&bad).is_err());
        let mut bad = valid.clone();
        bad["owners"].as_array_mut().unwrap().pop();
        assert!(parse(&bad).is_err());
        let raw = format!("{{\"phase\":\"prepared\",{}\n", &valid.to_string()[1..]);
        assert!(page(raw.as_bytes(), &root, 16).is_err());
    }

    #[test]
    fn owner_count_intersects_and_rejects_changed_roots() {
        let rows = [
            Slot {
                observed: 2,
                writable: 2,
            },
            Slot {
                observed: 1,
                writable: 1,
            },
            Slot {
                observed: 2,
                writable: 1,
            },
            Slot {
                observed: 0,
                writable: 0,
            },
        ];
        assert_eq!(
            summarize(&rows, 2),
            json!({
                "observed_slots": 3, "observed_on_all_roots": 2, "writable_on_all_roots": 1,
                "failed_slots": [1, 3], "all_writable": false, "complete": false
            })
        );
        let old = receipt();
        let mut other = old.clone();
        other.roster.swap(0, 1);
        assert!(unchanged(&[old.clone()], &[other]).is_err());
        let mut other = old.clone();
        other.raw.push(b'x');
        assert!(unchanged(&[old], &[other]).is_err());
    }

    #[test]
    fn owner_count_expires_before_subprocess() {
        let service = Service {
            deadline: Instant::now(),
        };
        let error = service
            .invoke(
                Command::new("/unused"),
                "capacity",
                Path::new("/"),
                PAGE_BYTES,
            )
            .unwrap_err();
        assert_eq!(error.to_string(), "whole operation deadline expired");
    }
}
