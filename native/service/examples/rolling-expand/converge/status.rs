//! Observe the existing convergence chain without repairing or persisting it.
use super::*;

const STATUS_SCHEMA: &str = "forge-rolling-converge-status-v1";

fn report(plan: &Plan, progress: &Progress, phase: &str, reason: &str) -> Value {
    json!({"schema":STATUS_SCHEMA, "phase":phase, "reason":reason,
        "head_sha256":progress.head, "generation":progress.generation,
        "desired_count":plan.desired.len(), "enrolled_count":progress.count,
        "remaining":plan.desired.len() - progress.count})
}

fn active(
    plan: &Plan,
    roots: &[PathBuf],
    rows: &[Receipt],
    progress: &Progress,
    fleet: &str,
) -> Result<()> {
    let layout = check_predecessor(&plan.map, roots, rows, &progress.head)?;
    if sha(&layout) != plan.base {
        return Err("convergence layout changed".into());
    }
    plan.check_active(&rows[0], progress, fleet)
}

fn bound_start(plan: &Plan, parent: &Journal, binding: &Value) -> Result<(Progress, String)> {
    let raw = parent.read_intent()?;
    let start: Value = serde_json::from_slice(&raw)?;
    if &start["binding"] != binding {
        return Err("saved convergence intent differs from the request".into());
    }
    let (progress, fleet) = initial_progress(plan, &start, string(&binding["head"])?.into())?;
    let canonical = json!({"binding":binding, "fleet":fleet,
        "count":progress.count, "generation":progress.generation});
    if canonical.to_string().as_bytes() != raw {
        return Err("noncanonical convergence intent".into());
    }
    Ok((progress, fleet.into()))
}

fn inspect_journal(
    plan: &Plan,
    parent: &Journal,
    mut progress: Progress,
    fleet: &str,
    roots: &[PathBuf],
    rows: &[Receipt],
) -> Result<Value> {
    let steps = (plan.desired.len() - progress.count).div_ceil(MAX_ADDITIONS);
    let (existing, stages) = saved_steps(parent, steps)?;
    for step in 0..existing {
        parent.check()?;
        let end = (progress.count + MAX_ADDITIONS).min(plan.desired.len());
        let child = Journal::open(step_path(parent, step))?;
        let (intent, raw) = plan.child_intent(&progress, end, fleet, child.read_intent()?)?;
        if roots != intent.roots.as_slice() {
            return Err("live roots do not match the ordered child intent".into());
        }
        if let Some(saved) = child.saved("checkpoint")? {
            let value: Value = serde_json::from_slice(&saved)?;
            let head = string(&value["head"])?;
            if checkpoint(&child, &intent, &raw, head)?.as_bytes() != saved {
                return Err("noncanonical convergence checkpoint".into());
            }
            progress = Progress {
                head: head.into(),
                count: end,
                generation: progress.generation + 1,
            };
            continue;
        }
        if step + 1 != existing {
            return Err("unexpected follow-on after an incomplete convergence step".into());
        }
        let (phases, target) = classify_reconciliation(&intent, &child, rows)?;
        for (i, before) in intent.before.iter().enumerate() {
            child.matches_saved(&evidence("before", i), &before.raw, RECEIPT_LIMIT)?;
        }
        if phases.iter().all(|phase| *phase == Phase::Active) {
            let mut verified = true;
            for i in 0..roots.len() {
                verified &= child.saved(&evidence("verified", i))?.is_some();
            }
            if verified {
                let head = target.ok_or("missing active successor head")?;
                checkpoint(&child, &intent, &raw, &head)?;
                progress = Progress {
                    head,
                    count: end,
                    generation: progress.generation + 1,
                };
                active(plan, roots, rows, &progress, fleet)?;
                return Ok(report(plan, &progress, "recovery", "checkpoint_missing"));
            }
            return Ok(report(
                plan,
                &progress,
                "recovery",
                "verification_incomplete",
            ));
        }
        return Ok(report(plan, &progress, "recovery", "append_incomplete"));
    }

    active(plan, roots, rows, &progress, fleet)?;
    if progress.count == plan.desired.len() {
        Ok(report(plan, &progress, "active", "verified"))
    } else if stages == MAX_STAGES {
        Ok(report(plan, &progress, "blocked", "staging_limit"))
    } else {
        Ok(report(plan, &progress, "recovery", "next_append_pending"))
    }
}

pub(crate) fn observe(args: &[String]) -> Result<String> {
    observe_with(args, |report, _, _, _| Ok(report.to_string()))
}

pub(in super::super) fn observe_with<T>(
    args: &[String],
    finish: impl FnOnce(Value, &Progress, &str, &[Receipt]) -> Result<T>,
) -> Result<T> {
    let (plan, path, binding) = request(args)?;
    let head = string(&binding["head"])?;
    let parent = if exists(&path)? {
        Some(Journal::open(path.clone())?)
    } else {
        None
    };
    let start = parent
        .as_ref()
        .map(|p| bound_start(&plan, p, &binding))
        .transpose()?;
    // The incumbent status path retains its syncs and phase guards.
    let service = Service {
        deadline: Instant::now() + STEP_LIMIT,
    };
    let (roots, rows) = ordered_statuses(&service, &plan.forge, &plan.map, plan.roots.clone())?;
    let (result, predecessor, fleet) =
        if let Some((parent, (progress, fleet))) = parent.as_ref().zip(start) {
            let result = inspect_journal(&plan, parent, progress.clone(), &fleet, &roots, &rows)?;
            (result, progress, fleet)
        } else {
            let layout = check_predecessor(&plan.map, &roots, &rows, head)?;
            if sha(&layout) != plan.base {
                return Err("convergence layout changed".into());
            }
            let first = &rows[0];
            let tail = desired_tail(&first.roster, &plan.desired)?;
            if !tail.is_empty() {
                check_layout_additions(&layout, tail)?;
            }
            first
                .generation
                .checked_add(tail.len().div_ceil(MAX_ADDITIONS) as u64)
                .ok_or("generation limit reached")?;
            let progress = Progress {
                head: head.into(),
                count: first.count,
                generation: first.generation,
            };
            let (phase, reason) = if tail.is_empty() {
                ("active", "unchanged")
            } else {
                ("pending", "no_journal")
            };
            (
                report(&plan, &progress, phase, reason),
                progress,
                first.fleet.clone(),
            )
        };
    let (confirmed_roots, confirmed) =
        ordered_statuses(&service, &plan.forge, &plan.map, plan.roots.clone())?;
    require_unchanged(&roots, &rows, &confirmed_roots, &confirmed)?;
    if let Some(parent) = parent {
        parent.check()?;
    } else if exists(&path)? {
        return Err("convergence journal appeared during the progress query".into());
    }
    finish(result, &predecessor, &fleet, &confirmed)
}

pub(super) fn require_unchanged(
    roots: &[PathBuf],
    rows: &[Receipt],
    confirmed_roots: &[PathBuf],
    confirmed: &[Receipt],
) -> Result<()> {
    if confirmed_roots != roots
        || confirmed.len() != rows.len()
        || confirmed
            .iter()
            .zip(rows)
            .any(|(a, b)| a.raw != b.raw || a.roster != b.roster)
    {
        return Err("rolling placement changed during the progress query".into());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn repeated_observation_requires_exact_roster_receipts_and_root_paths() {
        let roots = [PathBuf::from("/fixture-a"), PathBuf::from("/fixture-b")];
        let row = Receipt {
            raw: b"compact fixture".to_vec(),
            root: String::new(),
            head: String::new(),
            fleet: String::new(),
            generation: 1,
            roster: vec!["first".into()],
            count: 1,
            info: Value::Null,
        };
        let first = [row.clone(), row];
        let mut second = first.clone();
        require_unchanged(&roots, &first, &roots, &second).unwrap();
        assert!(require_unchanged(&roots, &first, &roots[..1], &second[..1]).is_err());
        second[1].roster[0] = "different".into();
        assert!(require_unchanged(&roots, &first, &roots, &second).is_err());
        second = first.clone();
        second[1].raw.push(b'!');
        assert!(require_unchanged(&roots, &first, &roots, &second).is_err());
    }
}
