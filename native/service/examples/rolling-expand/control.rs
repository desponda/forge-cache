#[path = "converge.rs"]
mod converge;
#[path = "durable.rs"]
mod durable;
#[cfg(test)]
#[path = "enrollment.rs"]
pub(crate) mod enrollment;
#[path = "owner_count.rs"]
mod owner_count;
#[allow(dead_code)]
#[path = "../forge-verify/process.rs"]
mod process;
#[path = "receipt.rs"]
mod receipt;
#[path = "rotate.rs"]
mod rotate;

use durable::{Journal, RECEIPT_LIMIT};
use receipt::{
    MAX_ADDITIONS, MAX_STORES, ROSTER_LIMIT, Receipt, additions, desired, digest, members, roster,
    string,
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    fs,
    path::{Path, PathBuf},
    process::Command,
    time::{Duration, Instant},
};

pub(crate) type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
const SCHEMA: &str = "forge-rolling-expand-v1";
const MAX_ROOTS: usize = 8;
const COMMAND_LIMIT: usize = 16 * 1024;
const MAX_PATH: usize = 1024;

fn sha(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn path_text(path: &Path) -> Result<&str> {
    let text = path.to_str().ok_or("expected a UTF-8 path")?;
    if text.len() > MAX_PATH || text.chars().any(char::is_control) {
        return Err("unsupported operator path".into());
    }
    Ok(text)
}

fn canonical(input: &str, dir: bool) -> Result<PathBuf> {
    path_text(Path::new(input))?;
    let path = fs::canonicalize(input)?;
    let metadata = path.metadata()?;
    if (dir && !metadata.is_dir()) || (!dir && !metadata.is_file()) {
        return Err(format!("unexpected file type at {input}").into());
    }
    path_text(&path)?;
    Ok(path)
}

fn destination(input: &str) -> Result<PathBuf> {
    let path = Path::new(input);
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let name = path
        .file_name()
        .ok_or("expected a new named operation directory")?;
    let path = canonical(path_text(parent)?, true)?.join(name);
    path_text(&path)?;
    Ok(path)
}

fn layout_rosters(layout: &[u8]) -> Result<(&str, &str)> {
    let mut rows = std::str::from_utf8(layout)?.lines();
    if !matches!(
        rows.next(),
        Some(
            "forge-disposable-layout-v1"
                | "forge-disposable-large-layout-v1"
                | "forge-disposable-turnover-layout-v1"
                | "forge-disposable-cycle-layout-v1"
        )
    ) {
        return Err("expected a standard, large, turnover or cycle disposable layout".into());
    }
    let original = rows
        .next()
        .and_then(|row| row.strip_prefix("cas "))
        .ok_or("missing original CAS roster")?;
    let actions = rows
        .next()
        .and_then(|row| row.strip_prefix("actions "))
        .ok_or("missing action roster")?;

    Ok((original, actions))
}

fn check_layout_additions(layout: &[u8], added: &[String]) -> Result<()> {
    let (original, actions) = layout_rosters(layout)?;
    // The service validated the complete layout and the active receipts
    // bind its bytes. Only check the additions against its reserved slots.
    const MAX_LAYOUT_MEMBERS: usize = 16;
    members(
        original
            .split(',')
            .chain(actions.split(','))
            .chain(added.iter().map(String::as_str)),
        MAX_LAYOUT_MEMBERS + added.len(),
    )
    .map_err(
        |_| "CAS additions must use ports and pins distinct from original CAS and action owners",
    )?;
    Ok(())
}

struct Intent {
    forge: PathBuf,
    map: PathBuf,
    additions: String,
    roots: Vec<PathBuf>,
    before: Vec<Receipt>,
    roster: Vec<String>,
    desired_sha256: Option<String>,
    replacement: Option<rotate::Slot>,
}

impl Intent {
    fn checked(
        forge: PathBuf,
        map: PathBuf,
        additions: String,
        roots: Vec<PathBuf>,
        before: Vec<Receipt>,
        head: &str,
    ) -> Result<Self> {
        let layout = check_predecessor(&map, &roots, &before, head)?;
        Self::append(forge, map, additions, roots, before, &layout)
    }

    fn append(
        forge: PathBuf,
        map: PathBuf,
        additions: String,
        roots: Vec<PathBuf>,
        before: Vec<Receipt>,
        layout: &[u8],
    ) -> Result<Self> {
        let first = &before[0];
        first
            .generation
            .checked_add(1)
            .ok_or("generation limit reached")?;
        let added = self::additions(&additions)?;
        check_layout_additions(layout, &added)?;
        let roster = members(
            first.roster.iter().chain(&added).map(String::as_str),
            MAX_STORES,
        )?;
        Ok(Self {
            forge,
            map,
            additions,
            roots,
            before,
            roster,
            desired_sha256: None,
            replacement: None,
        })
    }

    fn encode(&self) -> Vec<u8> {
        let mut value = json!({
            "schema": SCHEMA, "forge": self.forge, "map": self.map,
            "additions": self.additions, "head": self.before[0].head, "roots": self.roots,
            "before": self.before.iter().map(|r| &r.info).collect::<Vec<_>>(),
        });
        if let Some(slot) = &self.replacement {
            value["schema"] = json!(rotate::SCHEMA);
            value["replacement"] = json!({
                "slot": slot.index, "old_pin": slot.old_pin,
                "candidate": self.additions, "old_owner_fenced": true,
            });
            value.as_object_mut().unwrap().remove("additions");
        }
        if self.before[0].compact() {
            // One complete list, separate from the exact status receipts.
            value["before_roster"] = json!(self.before[0].roster);
        }
        if let Some(desired) = &self.desired_sha256 {
            value["desired_sha256"] = json!(desired);
        }
        serde_json::to_vec(&value).expect("validated UTF-8 paths and JSON receipts")
    }

    fn decode(raw: &[u8]) -> Result<Self> {
        Self::decode_operation(raw, false)
    }

    fn decode_operation(raw: &[u8], replacement: bool) -> Result<Self> {
        let value: Value = serde_json::from_slice(raw)?;
        if value["schema"] != if replacement { rotate::SCHEMA } else { SCHEMA } {
            return Err("unexpected operation journal schema".into());
        }
        let roots = value["roots"]
            .as_array()
            .filter(|roots| (2..=MAX_ROOTS).contains(&roots.len()))
            .ok_or("invalid saved root count")?
            .iter()
            .map(|p| canonical(string(p)?, true))
            .collect::<Result<_>>()?;
        let mut before: Vec<Receipt> = value["before"]
            .as_array()
            .filter(|rows| (2..=MAX_ROOTS).contains(&rows.len()))
            .ok_or("invalid predecessor receipt count")?
            .iter()
            .map(|r| Receipt::parse(format!("{r}\n").into_bytes()))
            .collect::<Result<_>>()?;
        if let Some(list) = value.get("before_roster") {
            let members = roster(list, MAX_STORES)?;
            for row in &mut before {
                if !row.compact() || row.count != members.len() {
                    return Err("saved predecessor roster disagrees with its receipt".into());
                }
                row.roster.clone_from(&members);
            }
        }
        let forge = canonical(string(&value["forge"])?, false)?;
        let map = canonical(string(&value["map"])?, false)?;
        let head = string(&value["head"])?;
        let mut intent = if replacement {
            let spec = &value["replacement"];
            if spec["old_owner_fenced"] != true {
                return Err("missing old-owner fence assertion".into());
            }
            let slot = spec["slot"]
                .as_u64()
                .ok_or("invalid saved replacement slot")?;
            rotate::intent(
                forge,
                map,
                roots,
                before,
                head,
                rotate::Slot::parse(&slot.to_string(), string(&spec["old_pin"])?)?,
                string(&spec["candidate"])?.into(),
            )?
        } else {
            Self::checked(
                forge,
                map,
                string(&value["additions"])?.into(),
                roots,
                before,
                head,
            )?
        };
        if let Some(field) = value.get("desired_sha256") {
            let hash = string(field)?;
            if replacement || !digest(hash) {
                return Err("invalid desired roster digest".into());
            }
            intent.desired_sha256 = Some(hash.into());
        }
        if intent.encode() != raw {
            return Err("invalid published intent".into());
        }
        Ok(intent)
    }

    fn classify(&self, i: usize, row: &Receipt) -> Result<Phase> {
        let old = &self.before[i];
        if row.raw == old.raw && row.roster == old.roster {
            return Ok(Phase::Before);
        }
        let correct_change = match &self.replacement {
            Some(slot) => {
                row.info["change"] == "replace"
                    && row.info["replaced_slot"].as_u64() == Some(slot.index as u64)
            }
            None => row.info["change"] == "append",
        };
        if correct_change
            && row.root == old.root
            && row.fleet == old.fleet
            && row.info["base_sha256"] == old.info["base_sha256"]
            && row.info["proposal_root"] == old.info["proposal_root"]
            && row.generation == old.generation + 1
            && row.info["parent_sha256"] == old.head
            && row.roster == self.roster
        {
            return Ok(if row.active() {
                Phase::Active
            } else {
                Phase::Prepared
            });
        }
        Err(format!("root {i} has a different head or operation; preserve the directory and inspect live status").into())
    }
}

fn check_destination(roots: &[PathBuf], op: &Path) -> Result<()> {
    if roots.iter().any(|root| op.starts_with(root)) {
        return Err("use an operation directory outside every control root".into());
    }
    Ok(())
}

fn check_predecessor(
    map: &Path,
    roots: &[PathBuf],
    before: &[Receipt],
    head: &str,
) -> Result<Vec<u8>> {
    let layout = durable::read(map, RECEIPT_LIMIT)?.ok_or("missing layout file")?;
    let base = sha(&layout);
    let first = before.first().ok_or("missing predecessor")?;
    let ids = before
        .iter()
        .map(|row| row.root.as_str())
        .collect::<Vec<_>>();
    if !valid_roots(roots)
        || roots.len() != ids.len()
        || ids.windows(2).any(|pair| pair[0] >= pair[1])
        || first.fleet != enrollment(&base, &ids)
    {
        return Err("supply exactly one local root per enrolled member".into());
    }
    for row in before {
        let mut expected = first.info.clone();
        expected["root_id"] = json!(row.root);
        if row.info != expected
            || row.roster.len() != row.count
            || row.roster != first.roster
            || !row.active()
            || row.head != head
            || row.info["base_sha256"] != base
            || row.info["proposal_root"] != first.root
        {
            return Err("expected the exact active predecessor on every root".into());
        }
    }
    Ok(layout)
}

fn desired_tail<'a>(current: &[String], desired: &'a [String]) -> Result<&'a [String]> {
    desired
        .strip_prefix(current)
        .ok_or_else(|| "desired roster must have the exact active CAS roster as its prefix".into())
}

fn step_additions(tail: &[String]) -> String {
    tail[..tail.len().min(MAX_ADDITIONS)].join(",")
}

fn enrollment(base: &str, ids: &[&str]) -> String {
    // The rolling domain consumes decoded layout digest bytes.
    let mut digest = [0; 32];
    for (i, byte) in digest.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&base[2 * i..2 * i + 2], 16).expect("layout hash");
    }
    let domain = Sha256::new()
        .chain_update(b"forge-disposable-rolling-root-v1\n")
        .chain_update(digest)
        .finalize();
    let body = format!(
        "forge-disposable-live-fleet-v1\nbase {domain:x}\nroots {}\n",
        ids.join(",")
    );
    sha(format!("{body}sha256 {}\n", sha(body.as_bytes())).as_bytes())
}

fn valid_roots(roots: &[PathBuf]) -> bool {
    (2..=MAX_ROOTS).contains(&roots.len())
        && roots.iter().enumerate().all(|(i, root)| {
            roots[..i]
                .iter()
                .all(|prior| !prior.starts_with(root) && !root.starts_with(prior))
        })
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Phase {
    Before,
    Prepared,
    Active,
}

struct Service {
    deadline: Instant,
}

impl Service {
    fn invoke(
        &self,
        mut cmd: Command,
        verb: &str,
        root: &Path,
        response_limit: usize,
    ) -> Result<Vec<u8>> {
        let total = std::iter::once(cmd.get_program())
            .chain(cmd.get_args())
            .map(|arg| arg.as_encoded_bytes().len().saturating_add(1))
            .sum::<usize>();
        if total > COMMAND_LIMIT {
            return Err("rolling service command exceeds its byte limit".into());
        }
        let remaining = self.deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err("whole operation deadline expired".into());
        }
        let output = process::output(
            &mut cmd,
            remaining.min(Duration::from_secs(12)),
            response_limit,
        )?;
        if !output.status.success() || !output.stderr.is_empty() {
            return Err(format!(
                "{verb} at {} failed ({}): {}",
                root.display(),
                output.status,
                String::from_utf8_lossy(&output.stderr[..output.stderr.len().min(RECEIPT_LIMIT)])
                    .trim_end()
            )
            .into());
        }
        Ok(output.stdout)
    }

    fn call(
        &self,
        forge: &Path,
        map: &Path,
        root: &Path,
        verb: &str,
        args: &[&str],
        reports: &[PathBuf],
    ) -> Result<Receipt> {
        let command = |verb| {
            let mut cmd = Command::new(forge);
            cmd.env_clear()
                .env("LC_ALL", "C")
                .arg(format!("disposable-live-{verb}"))
                .arg(map)
                .arg(root);
            cmd
        };
        let mut cmd = command(verb);
        cmd.args(args).args(reports);
        let mut receipt = Receipt::parse(self.invoke(cmd, verb, root, RECEIPT_LIMIT)?)?;
        if receipt.compact() {
            let mut diagnostic = command("status");
            diagnostic.arg("--roster");
            receipt.attach(&self.invoke(diagnostic, "status --roster", root, ROSTER_LIMIT)?)?;
        }
        Ok(receipt)
    }

    fn statuses(&self, forge: &Path, map: &Path, roots: &[PathBuf]) -> Result<Vec<Receipt>> {
        roots
            .iter()
            .map(|root| self.call(forge, map, root, "status", &[], &[]))
            .collect()
    }
}

fn canonical_roots(roots: &[String]) -> Result<Vec<PathBuf>> {
    let roots = roots
        .iter()
        .map(|root| canonical(root, true))
        .collect::<Result<Vec<_>>>()?;
    if !valid_roots(&roots) {
        return Err("control root directories must be distinct and disjoint".into());
    }
    Ok(roots)
}

fn ordered_statuses(
    service: &Service,
    forge: &Path,
    map: &Path,
    roots: Vec<PathBuf>,
) -> Result<(Vec<PathBuf>, Vec<Receipt>)> {
    let before = service.statuses(forge, map, &roots)?;
    let mut paired: Vec<_> = roots.into_iter().zip(before).collect();
    paired.sort_unstable_by(|a, b| a.1.root.cmp(&b.1.root));
    Ok(paired.into_iter().unzip())
}

fn evidence(phase: &str, i: usize) -> String {
    format!("{phase}-{i}.json")
}

fn keep(journal: &Journal, phase: &str, i: usize, receipt: &Receipt) -> Result<PathBuf> {
    journal.keep(&evidence(phase, i), &receipt.raw, RECEIPT_LIMIT)
}

fn classify_reconciliation(
    intent: &Intent,
    journal: &Journal,
    rows: &[Receipt],
) -> Result<(Vec<Phase>, Option<String>)> {
    let phases = rows
        .iter()
        .enumerate()
        .map(|(i, row)| intent.classify(i, row))
        .collect::<Result<Vec<_>>>()?;
    let mut target = None;
    for (i, (row, phase)) in rows.iter().zip(&phases).enumerate() {
        if *phase != Phase::Before {
            if target.get_or_insert_with(|| row.head.clone()) != &row.head
                || phases[0] == Phase::Before
            {
                return Err("roots disagree on the selected transition".into());
            }
        }
        for (label, expected_phase) in [
            ("prepared", Phase::Prepared),
            ("active", Phase::Active),
            ("verified", Phase::Active),
        ] {
            if let Some(raw) = journal.saved(&evidence(label, i))? {
                let saved = Receipt::parse(raw)?;
                let mut expected = row.info.clone();
                expected["phase"] = json!(if expected_phase == Phase::Active {
                    "active"
                } else {
                    "prepared"
                });
                if *phase == Phase::Before
                    || (*phase == Phase::Prepared && expected_phase == Phase::Active)
                    || saved.info != expected
                {
                    return Err(format!("saved {label} evidence disagrees with root {i}").into());
                }
            }
        }
    }
    if phases.contains(&Phase::Before) && phases.contains(&Phase::Active) {
        return Err("an active successor coexists with an unprepared predecessor".into());
    }
    Ok((phases, target))
}

fn reconcile(
    intent: &Intent,
    journal: &Journal,
    rows: &[Receipt],
) -> Result<(Vec<Phase>, Vec<PathBuf>, Option<String>)> {
    let (phases, target) = classify_reconciliation(intent, journal, rows)?;
    let before = intent
        .before
        .iter()
        .enumerate()
        .map(|(i, row)| keep(journal, "before", i, row))
        .collect::<Result<Vec<_>>>()?;
    Ok((phases, before, target))
}

fn apply(
    service: &Service,
    intent: &Intent,
    journal: &Journal,
    after_commit: &mut impl FnMut(&str, usize) -> Result<()>,
) -> Result<Value> {
    check_destination(&intent.roots, &journal.path)?;
    let mut rows = service.statuses(&intent.forge, &intent.map, &intent.roots)?;
    let (mut phases, before, mut target) = reconcile(intent, journal, &rows)?;
    let mut reports: Vec<PathBuf> = Vec::with_capacity(rows.len());
    for i in 0..rows.len() {
        if phases[i] == Phase::Before {
            let mut arguments = before.clone();
            if i != 0 {
                arguments.push(reports[0].clone());
            }
            journal.check()?;
            let root = &intent.roots[i];
            let head = &intent.before[0].head;
            let new = if let Some(slot) = &intent.replacement {
                service.call(
                    &intent.forge,
                    &intent.map,
                    root,
                    "replace",
                    &[
                        head,
                        &slot.index.to_string(),
                        &slot.old_pin,
                        &intent.additions,
                    ],
                    &arguments,
                )?
            } else {
                service.call(
                    &intent.forge,
                    &intent.map,
                    root,
                    "prepare",
                    &[head, &intent.additions],
                    &arguments,
                )?
            };
            after_commit("prepare", i)?;
            if intent.classify(i, &new)? != Phase::Prepared
                || &new.head != target.get_or_insert_with(|| new.head.clone())
            {
                return Err("prepare reported an unexpected transition".into());
            }
            rows[i] = new;
            phases[i] = Phase::Prepared;
        }
        let label = if phases[i] == Phase::Active {
            "active"
        } else {
            "prepared"
        };
        reports.push(keep(journal, label, i, &rows[i])?);
    }
    let target = target.ok_or("missing prepared head")?;
    for i in 0..rows.len() {
        if phases[i] == Phase::Prepared {
            journal.check()?;
            let row = service.call(
                &intent.forge,
                &intent.map,
                &intent.roots[i],
                "activate",
                &[&target],
                &reports,
            )?;
            after_commit("activate", i)?;
            if intent.classify(i, &row)? != Phase::Active || row.head != target {
                return Err("activate reported an unexpected transition".into());
            }
            reports[i] = keep(journal, "active", i, &row)?;
            rows[i] = row;
        }
    }
    for (i, root) in intent.roots.iter().enumerate() {
        journal.check()?;
        let row = service.call(
            &intent.forge,
            &intent.map,
            root,
            "verify",
            &[&target],
            &reports,
        )?;
        if row.raw != rows[i].raw || row.roster != rows[i].roster {
            return Err("root changed during fleet verification".into());
        }
        keep(journal, "verified", i, &row)?;
    }
    let mut report = json!({"schema":SCHEMA, "phase":"verified", "head_sha256":target,
        "generation":rows[0].generation, "roots":rows.len(), "cas":intent.roster});
    if let Some(slot) = &intent.replacement {
        report["schema"] = json!(rotate::SCHEMA);
        report["parent_sha256"] = json!(intent.before[0].head);
        report["replaced_slot"] = json!(slot.index);
    }
    Ok(report)
}

fn apply_with_resume(
    service: &Service,
    intent: &Intent,
    journal: &Journal,
    after_commit: &mut impl FnMut(&str, usize) -> Result<()>,
) -> Result<Value> {
    apply(service, intent, journal, after_commit).map_err(|error| {
        format!("{error}; preserve evidence, correct the reported issue and run rolling-expand resume {}", journal.path.display()).into()
    })
}

fn reconcile_step(
    service: &Service,
    args: &[String],
    after_commit: &mut impl FnMut(&str, usize) -> Result<()>,
) -> Result<String> {
    let [forge, map, head, requested, op, roots @ ..] = args else {
        return Err(super::USAGE.into());
    };
    if !digest(head) || !forge.starts_with('/') || !(2..=MAX_ROOTS).contains(&roots.len()) {
        return Err(
            "need an absolute service path, a canonical active head and two to eight roots".into(),
        );
    }
    let desired = desired(requested)?;
    let expected = sha(requested.as_bytes());
    let forge = canonical(forge, false)?;
    let map = canonical(map, false)?;
    let path = destination(op)?;
    let roots = canonical_roots(roots)?;
    check_destination(&roots, &path)?;

    let (journal, intent) = match fs::symlink_metadata(&path) {
        Ok(_) => {
            let journal = Journal::open(path)?;
            let intent = Intent::decode(&journal.intent()?)?;
            if intent.desired_sha256.as_deref() != Some(expected.as_str())
                || intent.forge != forge
                || intent.map != map
                || intent.before[0].head != *head
                || intent.roots.len() != roots.len()
                || roots.iter().any(|root| !intent.roots.contains(root))
                || !desired.starts_with(&intent.roster)
            {
                return Err("saved reconciliation intent differs from the request; preserve the operation directory".into());
            }
            (journal, intent)
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            let (roots, before) = ordered_statuses(service, &forge, &map, roots)?;
            let layout = check_predecessor(&map, &roots, &before, head)?;
            let active = &before[0];
            let tail = desired_tail(&active.roster, &desired)?;
            if tail.is_empty() {
                return Ok(
                    json!({"schema":SCHEMA, "phase":"unchanged", "head_sha256":head,
                    "generation":active.generation, "roots":roots.len(), "cas":active.roster,
                    "desired_count":desired.len(), "remaining":0})
                    .to_string(),
                );
            }
            // Refuse conflicts even if the affected owner is beyond this step.
            check_layout_additions(&layout, tail)?;
            active
                .generation
                .checked_add(tail.len().div_ceil(MAX_ADDITIONS) as u64)
                .ok_or("generation limit reached")?;
            let additions = step_additions(tail);
            let mut intent = Intent::append(forge, map, additions, roots, before, &layout)?;
            intent.desired_sha256 = Some(expected);
            let journal = Journal::create(path, &intent.encode())?;
            (journal, intent)
        }
        Err(error) => return Err(error.into()),
    };

    let mut report = apply_with_resume(service, &intent, &journal, after_commit)?;
    report["desired_count"] = json!(desired.len());
    report["remaining"] = json!(desired.len() - intent.roster.len());
    Ok(report.to_string())
}

pub(super) fn run(
    args: &[String],
    mut after_commit: impl FnMut(&str, usize) -> Result<()>,
) -> Result<String> {
    if let [mode, args @ ..] = args
        && mode == "converge"
    {
        return converge::run(args, &mut after_commit);
    }
    if let [mode, args @ ..] = args
        && mode == "converge-status"
    {
        return converge::observe(args);
    }
    let service = Service {
        deadline: Instant::now() + Duration::from_secs(120),
    };
    let (journal, intent) = match args {
        [mode, rest @ ..] if matches!(mode.as_str(), "rotate" | "rotate-resume") => {
            return rotate::run(&service, mode, rest, &mut after_commit);
        }
        [mode, rest @ ..] if mode == "owner-count" => return owner_count::run(&service, rest),
        [mode, rest @ ..] if mode == "reconcile" => {
            return reconcile_step(&service, rest, &mut after_commit);
        }
        [mode, forge, map, head, additions, op, roots @ ..]
            if matches!(mode.as_str(), "preview" | "apply") =>
        {
            if !digest(head) || !forge.starts_with('/') || !(2..=MAX_ROOTS).contains(&roots.len()) {
                return Err(
                    "need an absolute service path, a canonical active head and two to eight roots"
                        .into(),
                );
            }
            self::additions(additions)?;
            let forge = canonical(forge, false)?;
            let map = canonical(map, false)?;
            let path = destination(op)?;
            durable::require_absent(&path)?;
            let roots = canonical_roots(roots)?;
            let (roots, before) = ordered_statuses(&service, &forge, &map, roots)?;
            let intent = Intent::checked(forge, map, additions.clone(), roots, before, head)?;
            check_destination(&intent.roots, &path)?;
            if mode == "preview" {
                return Ok(
                    json!({"schema": SCHEMA, "phase":"preview", "parent_sha256": head,
                    "generation":intent.before[0].generation + 1, "roots":intent.roots.len(),
                    "cas":intent.roster, "operation":path})
                    .to_string(),
                );
            }
            let journal = Journal::create(path, &intent.encode())?;
            (journal, intent)
        }
        [mode, op] if mode == "resume" => {
            let journal = Journal::open(destination(op)?)?;
            let intent = Intent::decode(&journal.intent()?)?;
            (journal, intent)
        }
        _ => return Err(super::USAGE.into()),
    };
    Ok(apply_with_resume(&service, &intent, &journal, &mut after_commit)?.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn desired_roster_plans_direct_and_incremental_growth() {
        let entries = (1..=19)
            .map(|i| format!("{i}={i:064x}"))
            .collect::<Vec<_>>();
        let targets = desired(&entries.join(",")).unwrap();
        for (active, wanted, resulting) in [
            (8, 9, 9),
            (9, 17, 17),
            (17, 19, 19),
            (8, 19, 16),
            (16, 19, 19),
        ] {
            let tail = desired_tail(&targets[..active], &targets[..wanted]).unwrap();
            assert_eq!(step_additions(tail), targets[active..resulting].join(","));
        }
        assert!(desired_tail(&targets, &targets).unwrap().is_empty());
        assert!(desired_tail(&targets, &targets[..18]).is_err());
        let mut changed = targets.clone();
        changed.swap(0, 1);
        assert!(desired_tail(&targets[..8], &changed).is_err());
        assert!(desired(&format!("{},{}", entries.join(","), entries[0])).is_err());
        let oversized = (1..=MAX_STORES + 1)
            .map(|i| format!("{i}={i:064x}"))
            .collect::<Vec<_>>()
            .join(",");
        assert!(desired(&oversized).is_err());
    }

    #[test]
    fn rolling_expand_cli_reserves_original_cas_and_action_ports_and_pins() {
        let original = "1".repeat(64);
        let action = "2".repeat(64);
        let other_action = "3".repeat(64);
        let fresh = "4".repeat(64);
        for header in [
            "forge-disposable-layout-v1",
            "forge-disposable-large-layout-v1",
            "forge-disposable-turnover-layout-v1",
            "forge-disposable-cycle-layout-v1",
        ] {
            let body = format!(
                "{header}\ncas 19101={original}\nactions 19102={action},19103={other_action}\n"
            );
            let layout = format!("{body}sha256 {}\n", sha(body.as_bytes()));
            // The original member stays reserved even if it has left the current roster.
            for conflict in [
                format!("19101={original}"),
                format!("19101={fresh}"),
                format!("19102={fresh}"),
                format!("19104={original}"),
                format!("19104={action}"),
            ] {
                assert!(check_layout_additions(layout.as_bytes(), &[conflict]).is_err());
            }
            check_layout_additions(layout.as_bytes(), &[format!("19104={fresh}")]).unwrap();
        }
        let unknown = format!(
            "forge-disposable-cycle-layout-v2\ncas 19101={original}\nactions 19102={action},19103={other_action}\n"
        );
        assert!(check_layout_additions(unknown.as_bytes(), &[format!("19104={fresh}")]).is_err());
    }
}
