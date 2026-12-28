//! Finish the exact bounded append chain without handing receipts to the operator.
use super::*;
use std::ffi::OsString;

#[path = "converge/status.rs"]
mod status;
pub(super) use status::observe;
#[cfg(test)]
pub(super) use status::observe_with;

const PLAN_SCHEMA: &str = "forge-rolling-converge-v1";
const CONVERGE_LIMIT: Duration = Duration::from_secs(240);
const STEP_LIMIT: Duration = Duration::from_secs(120);
const MAX_STEPS: usize = (MAX_STORES - 1).div_ceil(MAX_ADDITIONS);
const MAX_STAGES: usize = MAX_STEPS + 1;

struct Plan {
    forge: PathBuf,
    map: PathBuf,
    roots: Vec<PathBuf>,
    desired: Vec<String>,
    desired_hash: String,
    base: String,
}

#[derive(Clone)]
pub(super) struct Progress {
    pub(super) head: String,
    pub(super) count: usize,
    pub(super) generation: u64,
}

impl Plan {
    fn active(
        &self,
        service: &Service,
        head: &str,
    ) -> Result<(Vec<PathBuf>, Vec<Receipt>, Vec<u8>)> {
        let (roots, rows) = ordered_statuses(service, &self.forge, &self.map, self.roots.clone())?;
        let layout = check_predecessor(&self.map, &roots, &rows, head)?;
        if sha(&layout) != self.base {
            return Err("convergence layout changed".into());
        }
        Ok((roots, rows, layout))
    }

    fn append_tail(&self, active: &Receipt, layout: &[u8]) -> Result<&[String]> {
        let tail = desired_tail(&active.roster, &self.desired)?;
        if !tail.is_empty() {
            check_layout_additions(layout, tail)?;
            active
                .generation
                .checked_add(tail.len().div_ceil(MAX_ADDITIONS) as u64)
                .ok_or("generation limit reached")?;
        }
        Ok(tail)
    }

    fn check_tail(
        &self,
        service: &Service,
        path: &Path,
        head: &str,
        roots: &[PathBuf],
        rows: &[Receipt],
        tail: &[String],
    ) -> Result<()> {
        let root = &roots[0];
        for batch in tail.chunks(MAX_ADDITIONS) {
            let reply = service.invoke(
                self.destination_check(root, head, &batch.join(",")),
                "check-destinations",
                root,
                RECEIPT_LIMIT,
            )?;
            if !reply.is_empty() {
                return Err("unexpected destination preflight output".into());
            }
        }
        let (confirmed_roots, confirmed, _) = self.active(service, head)?;
        status::require_unchanged(roots, rows, &confirmed_roots, &confirmed)?;
        if exists(path)? {
            return Err("convergence journal appeared during the destination preflight".into());
        }
        if Instant::now() >= service.deadline {
            return Err("destination preflight deadline expired".into());
        }
        Ok(())
    }

    fn destination_check(&self, root: &Path, head: &str, additions: &str) -> Command {
        let mut cmd = Command::new(&self.forge);
        cmd.env_clear()
            .env("LC_ALL", "C")
            .arg("disposable-live-check-destinations")
            .arg(&self.map)
            .arg(root)
            .args([head, additions]);
        cmd
    }

    fn child_intent(
        &self,
        before: &Progress,
        end: usize,
        fleet: &str,
        raw: Vec<u8>,
    ) -> Result<(Intent, Vec<u8>)> {
        let intent = Intent::decode(&raw)?;
        let prior = &intent.before[0];
        let mut roots = intent.roots.clone();
        roots.sort();
        if intent.forge != self.forge
            || intent.map != self.map
            || roots != self.roots
            || intent.desired_sha256.as_deref() != Some(self.desired_hash.as_str())
            || prior.info["base_sha256"] != self.base
            || prior.fleet != fleet
            || prior.head != before.head
            || prior.generation != before.generation
            || prior.roster != self.desired[..before.count]
            || intent.roster != self.desired[..end]
        {
            return Err("saved child does not follow the exact convergence plan".into());
        }
        Ok((intent, raw))
    }

    fn check_active(&self, row: &Receipt, progress: &Progress, fleet: &str) -> Result<()> {
        if row.fleet != fleet
            || row.generation != progress.generation
            || row.roster != self.desired[..progress.count]
        {
            return Err("active fleet does not match convergence progress".into());
        }
        Ok(())
    }

    fn report(&self, progress: &Progress, phase: &str) -> String {
        json!({"schema":SCHEMA, "phase":phase, "head_sha256":progress.head,
            "generation":progress.generation, "roots":self.roots.len(), "cas":self.desired,
            "desired_count":self.desired.len(), "remaining":0})
        .to_string()
    }
}

fn exists(path: &Path) -> Result<bool> {
    match fs::symlink_metadata(path) {
        Ok(_) => Ok(true),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error.into()),
    }
}

fn step_path(parent: &Journal, step: usize) -> PathBuf {
    parent.path.join(format!("step-{step:03}"))
}

// Only the sealed intent, deterministic children and any interrupted
// Journal::create staging directories may exist at the operation root.
fn saved_steps(parent: &Journal, steps: usize) -> Result<(usize, usize)> {
    parent.check()?;
    let entries = fs::read_dir(&parent.path)?.map(|entry| {
        let entry = entry?;
        Ok((entry.file_name(), entry.file_type()?.is_dir()))
    });
    scan_journal(entries, steps)
}

fn scan_journal(
    entries: impl IntoIterator<Item = Result<(OsString, bool)>>,
    steps: usize,
) -> Result<(usize, usize)> {
    let mut count = 0;
    let mut end = 0;
    let mut stages = 0;
    for entry in entries {
        let (name, directory) = entry?;
        let name = name.to_str().ok_or("invalid convergence journal entry")?;
        if name == "intent" {
            continue;
        }
        if let Some(nonce) = name.strip_prefix(".rolling-expand-") {
            if nonce.len() != 16
                || !nonce
                    .bytes()
                    .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
                || !directory
            {
                return Err("invalid convergence staging entry".into());
            }
            stages += 1;
            if stages > MAX_STAGES {
                return Err("too many convergence staging entries".into());
            }
            continue;
        }
        let step = name
            .strip_prefix("step-")
            .and_then(|text| text.parse::<usize>().ok())
            .filter(|&step| directory && step < steps && name == format!("step-{step:03}"))
            .ok_or("unexpected follow-on convergence step")?;
        count += 1;
        end = end.max(step + 1);
    }
    if count != end {
        return Err("missing predecessor for a follow-on convergence step".into());
    }
    Ok((end, stages))
}

fn require_stage_room(stages: usize) -> Result<()> {
    if stages == MAX_STAGES {
        return Err("convergence staging limit reached; archive unpublished stages before creating a new step".into());
    }
    Ok(())
}

// The checkpoint binds the verified receipts and immutable child intent.
// Compact service receipts encode a count, so the exact roster was proved
// by apply before this checkpoint was published.
fn checkpoint(child: &Journal, intent: &Intent, raw: &[u8], head: &str) -> Result<String> {
    let mut seal = Sha256::new().chain_update(Sha256::digest(raw));
    for i in 0..intent.roots.len() {
        let raw = child
            .saved(&evidence("verified", i))?
            .ok_or("missing child verification receipt")?;
        seal.update(Sha256::digest(&raw));
        let mut row = Receipt::parse(raw)?;
        if row.count != intent.roster.len() || row.head != head || !digest(head) {
            return Err("invalid child verification head or count".into());
        }
        if row.compact() {
            row.roster.clone_from(&intent.roster);
        }
        if intent.classify(i, &row)? != Phase::Active {
            return Err("child verification is not the active successor".into());
        }
    }
    Ok(json!({"head": head, "seal": format!("{:x}", seal.finalize())}).to_string())
}

fn finish_steps(
    plan: &Plan,
    parent: &Journal,
    mut progress: Progress,
    fleet: &str,
    deadline: Instant,
    after_commit: &mut impl FnMut(&str, usize) -> Result<()>,
) -> Result<String> {
    let steps = (plan.desired.len() - progress.count).div_ceil(MAX_ADDITIONS);
    let (existing_steps, stages) = saved_steps(parent, steps)?;
    for step in 0..steps {
        parent.check()?;
        let end = (progress.count + MAX_ADDITIONS).min(plan.desired.len());
        let path = step_path(parent, step);
        let existing = if step < existing_steps {
            Some(Journal::open(path.clone())?)
        } else {
            None
        };
        let service = Service {
            deadline: deadline.min(Instant::now() + STEP_LIMIT),
        };
        if let Some(child) = &existing
            && let Some(saved) = child.saved("checkpoint")?
        {
            let (intent, raw) = plan.child_intent(&progress, end, fleet, child.intent()?)?;
            let value: Value = serde_json::from_slice(&saved)?;
            let head = string(&value["head"])?;
            let verified = checkpoint(child, &intent, &raw, head)?;
            // A previous process may have stopped between linking the
            // checkpoint and syncing its directory. Sync before advancing.
            child.keep("checkpoint", verified.as_bytes(), RECEIPT_LIMIT)?;
            progress = Progress {
                head: head.into(),
                count: end,
                generation: progress.generation + 1,
            };
            continue;
        }
        if step + 1 < existing_steps {
            return Err("unexpected follow-on after an incomplete convergence step".into());
        }
        let child = if let Some(child) = existing {
            child
        } else {
            // A failed create can leave one stage behind. A successful
            // create renames it, so it does not consume future stage space.
            require_stage_room(stages)?;
            let (roots, before, layout) = plan.active(&service, &progress.head)?;
            plan.check_active(&before[0], &progress, fleet)?;
            let additions = plan.desired[progress.count..end].join(",");
            let mut intent = Intent::append(
                plan.forge.clone(),
                plan.map.clone(),
                additions,
                roots,
                before,
                &layout,
            )?;
            intent.desired_sha256 = Some(plan.desired_hash.clone());
            Journal::create(path, &intent.encode())?
        };
        let (intent, raw) = plan.child_intent(&progress, end, fleet, child.intent()?)?;
        parent.check()?;
        let report = apply(&service, &intent, &child, after_commit)?;
        let head = string(&report["head_sha256"])?;
        let verified = checkpoint(&child, &intent, &raw, head)?;
        after_commit("checkpoint", step)?;
        parent.check()?;
        child.keep("checkpoint", verified.as_bytes(), RECEIPT_LIMIT)?;
        progress = Progress {
            head: head.into(),
            count: end,
            generation: progress.generation + 1,
        };
    }
    parent.check()?;
    let (_, rows, _) = plan.active(&Service { deadline }, &progress.head)?;
    plan.check_active(&rows[0], &progress, fleet)?;
    Ok(plan.report(&progress, "verified"))
}

fn request(args: &[String]) -> Result<(Plan, PathBuf, Value)> {
    let [forge, map, head, requested, op, roots @ ..] = args else {
        return Err(super::super::USAGE.into());
    };
    if !digest(head) || !forge.starts_with('/') || !(2..=MAX_ROOTS).contains(&roots.len()) {
        return Err(
            "need an absolute service path, a canonical active head and two to eight roots".into(),
        );
    }
    let path = destination(op)?;
    // Bound child paths before any parent or child intent becomes durable.
    path_text(&path.join(format!("step-{MAX_STEPS:03}")))?;
    let mut roots = canonical_roots(roots)?;
    roots.sort();
    check_destination(&roots, &path)?;
    if roots.iter().any(|root| root.starts_with(&path)) {
        return Err("operation directory must be disjoint from the control roots".into());
    }
    let map = canonical(map, false)?;
    let layout = durable::read(&map, RECEIPT_LIMIT)?.ok_or("missing layout file")?;
    let plan = Plan {
        forge: canonical(forge, false)?,
        map,
        roots,
        desired: desired(requested)?,
        desired_hash: sha(requested.as_bytes()),
        base: sha(&layout),
    };
    let binding = json!({"schema": PLAN_SCHEMA, "forge":plan.forge, "map":plan.map,
        "base":plan.base, "roots":plan.roots, "desired_sha256":plan.desired_hash, "head":head});
    Ok((plan, path, binding))
}

#[cfg(test)]
pub(super) fn check_fresh_tail<T>(
    args: &[String],
    check_base: impl FnOnce(&[Receipt]) -> Result<T>,
) -> Result<T> {
    let service = Service {
        deadline: Instant::now() + STEP_LIMIT,
    };
    let (plan, path, binding) = request(args)?;
    if exists(&path)? {
        return Err("fresh enrollment already has a convergence journal".into());
    }
    let head = string(&binding["head"])?;
    let (roots, rows, layout) = plan.active(&service, head)?;
    let verified = check_base(&rows)?;
    let tail = plan.append_tail(&rows[0], &layout)?;
    if tail.is_empty() {
        return Err("fresh enrollment has no destinations to check".into());
    }
    plan.check_tail(&service, &path, head, &roots, &rows, tail)?;
    Ok(verified)
}

pub(super) fn run(
    args: &[String],
    after_commit: &mut impl FnMut(&str, usize) -> Result<()>,
) -> Result<String> {
    let deadline = Instant::now() + CONVERGE_LIMIT;
    let (check_tail, args) = match args {
        [flag, args @ ..] if flag == "--check-tail" => (true, args),
        _ => (false, args),
    };
    let (plan, path, binding) = request(args)?;
    let head = string(&binding["head"])?.to_owned();
    let (parent, start) = if exists(&path)? {
        let parent = Journal::open(path)?;
        let saved: Value = serde_json::from_slice(&parent.intent()?)?;
        if saved["binding"] != binding {
            return Err("saved convergence intent differs from the request".into());
        }
        (parent, saved)
    } else {
        let service = Service {
            deadline: deadline.min(Instant::now() + STEP_LIMIT),
        };
        let (roots, rows, layout) = plan.active(&service, &head)?;
        let active = &rows[0];
        let tail = plan.append_tail(active, &layout)?;
        if tail.is_empty() {
            let current = Progress {
                head: head.clone(),
                count: active.count,
                generation: active.generation,
            };
            return Ok(plan.report(&current, "unchanged"));
        }
        if check_tail {
            plan.check_tail(&service, &path, &head, &roots, &rows, tail)?;
        }
        let start = json!({"binding": binding, "fleet": active.fleet,
            "count":active.count, "generation": active.generation});
        let parent = Journal::create(path, &serde_json::to_vec(&start)?)?;
        (parent, start)
    };
    let (progress, fleet) = initial_progress(&plan, &start, head)?;
    finish_steps(&plan, &parent, progress, fleet, deadline, after_commit).map_err(|error| {
        format!("{error}; preserve the convergence journal and repeat the exact converge command")
            .into()
    })
}

fn initial_progress<'a>(
    plan: &Plan,
    start: &'a Value,
    head: String,
) -> Result<(Progress, &'a str)> {
    let fleet = string(&start["fleet"])?;
    let count = start["count"]
        .as_u64()
        .filter(|&n| n > 0 && n < plan.desired.len() as u64)
        .ok_or("invalid convergence predecessor count")? as usize;
    let generation = start["generation"]
        .as_u64()
        .ok_or("invalid convergence generation")?;
    generation
        .checked_add((plan.desired.len() - count).div_ceil(MAX_ADDITIONS) as u64)
        .ok_or("generation limit reached")?;
    if !digest(fleet) {
        return Err("invalid convergence fleet identity".into());
    }
    let progress = Progress {
        head: head.clone(),
        count,
        generation,
    };
    Ok((progress, fleet))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn convergence_journal_keeps_completed_chain_replayable_at_stage_cap() {
        let scan = |children: usize, stages: usize| {
            let entries = std::iter::once(Ok(("intent".into(), false)))
                .chain((0..children).map(|i| Ok((format!("step-{i:03}").into(), true))))
                .chain((0..stages).map(|i| Ok((format!(".rolling-expand-{i:016x}").into(), true))));
            scan_journal(entries, MAX_STEPS)
        };
        // Creating a child below the cap does not consume an abandoned stage.
        let pending = scan(MAX_STEPS - 1, MAX_STAGES - 1).unwrap();
        require_stage_room(pending.1).unwrap();
        assert_eq!(
            scan(MAX_STEPS, MAX_STAGES - 1).unwrap(),
            (MAX_STEPS, MAX_STAGES - 1)
        );
        // A failed creation can leave the last abandoned stage. It must
        // not prevent opening published children or replaying a full chain.
        let capped = scan(MAX_STEPS - 1, MAX_STAGES).unwrap();
        assert!(
            require_stage_room(capped.1)
                .unwrap_err()
                .to_string()
                .contains("staging limit reached")
        );
        assert_eq!(
            scan(MAX_STEPS, MAX_STAGES).unwrap(),
            (MAX_STEPS, MAX_STAGES)
        );
        assert!(scan(MAX_STEPS, MAX_STAGES + 1).is_err());
        assert!(scan(MAX_STEPS + 1, MAX_STAGES).is_err());
        assert!(scan_journal([Ok(("step-001".into(), true))], 2).is_err());
        assert!(scan_journal([Ok(("step-000".into(), false))], 2).is_err());
        assert!(scan_journal([Ok((".rolling-expand-000000000000000X".into(), true))], 2).is_err());
        assert!(scan_journal([Ok((".rolling-expand-0000000000000000".into(), false))], 2).is_err());
    }
}
