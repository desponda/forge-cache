use super::*;

pub(super) const SCHEMA: &str = "forge-rolling-rotate-v1";

pub(super) struct Slot {
    pub(super) index: usize,
    pub(super) old_pin: String,
}

impl Slot {
    pub(super) fn parse(index: &str, old_pin: &str) -> Result<Self> {
        let slot: usize = index.parse()?;
        if slot >= MAX_STORES || slot.to_string() != index || !digest(old_pin) {
            return Err("expected a canonical CAS slot and its exact old pin".into());
        }
        Ok(Self {
            index: slot,
            old_pin: old_pin.into(),
        })
    }

    fn target(&self, before: &[String], candidate: &str, layout: &[u8]) -> Result<Vec<String>> {
        let pin = before
            .get(self.index)
            .and_then(|member| member.split_once('='))
            .map(|(_, pin)| pin);
        if pin != Some(self.old_pin.as_str()) {
            return Err("the original CAS slot does not have the expected pin".into());
        }
        // Check against every current owner, including the member being removed.
        // The temporary 1025th entry serves only to detect duplicate ports and pins.
        members(
            before.iter().map(String::as_str).chain([candidate]),
            MAX_STORES + 1,
        )?;
        check_layout_additions(layout, &[candidate.into()])?;
        let mut roster = before.to_vec();
        roster[self.index] = candidate.into();
        Ok(roster)
    }
}

pub(super) fn intent(
    forge: PathBuf,
    map: PathBuf,
    roots: Vec<PathBuf>,
    before: Vec<Receipt>,
    head: &str,
    slot: Slot,
    candidate: String,
) -> Result<Intent> {
    let layout = check_predecessor(&map, &roots, &before, head)?;
    let first = &before[0];
    first
        .generation
        .checked_add(1)
        .ok_or("generation limit reached")?;
    let roster = slot.target(&first.roster, &candidate, &layout)?;
    Ok(Intent {
        forge,
        map,
        additions: candidate,
        roots,
        before,
        roster,
        desired_sha256: None,
        replacement: Some(slot),
    })
}

pub(super) fn run(
    service: &Service,
    mode: &str,
    args: &[String],
    after_commit: &mut impl FnMut(&str, usize) -> Result<()>,
) -> Result<String> {
    let (journal, intent) = match (mode, args) {
        (
            "rotate",
            [
                forge,
                map,
                head,
                slot,
                old,
                candidate,
                fence,
                op,
                roots @ ..,
            ],
        ) if fence == "--old-owner-fenced" && (2..=MAX_ROOTS).contains(&roots.len()) => {
            if !digest(head) || !forge.starts_with('/') {
                return Err("need an absolute service path and a canonical active head".into());
            }
            let slot = Slot::parse(slot, old)?;
            members([candidate.as_str()], 1)?;
            let forge = canonical(forge, false)?;
            let map = canonical(map, false)?;
            let path = destination(op)?;
            durable::require_absent(&path)?;
            let roots = canonical_roots(roots)?;
            let (roots, before) = ordered_statuses(service, &forge, &map, roots)?;
            check_destination(&roots, &path)?;
            let intent = intent(forge, map, roots, before, head, slot, candidate.clone())?;
            (Journal::create(path, &intent.encode())?, intent)
        }
        ("rotate-resume", [op]) => {
            let journal = Journal::open(destination(op)?)?;
            let intent = Intent::decode_operation(&journal.intent()?, true)?;
            (journal, intent)
        }
        _ => return Err(super::super::USAGE.into()),
    };
    apply(service, &intent, &journal, after_commit)
        .map(|report| report.to_string())
        .map_err(|error| {
            format!(
                "{error}; keep the old owner fenced, preserve evidence and resume with rolling-expand rotate-resume {}",
                journal.path.display()
            ).into()
        })
}

#[cfg(test)]
#[path = "rotate/tests.rs"]
mod tests;
