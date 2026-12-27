//! Offline replacement of exactly one lost sole copy. The generation and
//! roster fingerprint fence stale operators. As with membership growth, a
//! prepared action-store receipt names the only admissible successor.
use super::{Authority, Result, Roster, replacement_probe, roster::Pin};
use crate::parse_hash;

pub(super) struct Intent {
    generation: u64,
    fingerprint: Pin,
    slot: usize,
    old: Pin,
    new: Pin,
}

impl Intent {
    pub(super) fn parse(
        generation: &str,
        fingerprint: &str,
        slot: &str,
        old: &str,
        new: &str,
    ) -> Result<Self> {
        let intent = Self {
            generation: generation.parse()?,
            fingerprint: parse_hash(fingerprint)?,
            slot: slot.parse()?,
            old: parse_hash(old)?,
            new: parse_hash(new)?,
        };
        if !(1..=super::roster::MAX_REPLACEMENTS as u64).contains(&intent.generation)
            || intent.generation.to_string() != generation
            || intent.slot.to_string() != slot
            || intent.slot >= super::super::placement::MAX_GROUPS
            || intent.old == intent.new
            || [intent.fingerprint, intent.old, intent.new].contains(&[0; 32])
        {
            return Err("invalid disposable replacement intent".into());
        }
        Ok(intent)
    }

    fn successor(&self, current: &Roster) -> Result<Roster> {
        if current.generation() != self.generation || current.fingerprint()? != self.fingerprint {
            return Err("stale disposable placement generation or fingerprint".into());
        }
        current.next(self.slot, self.old, self.new)
    }

    pub(super) async fn apply(&self, dir: &str) -> Result<()> {
        let (current, mut store, authority) = Authority::open(dir)?;
        if self.generation.checked_add(1) == Some(current.generation()) {
            // Accept only the exact last intent. After a restart the new
            // owner may already hold data. Never clear or re-enroll it.
            let prior = current.predecessor()?.ok_or("missing predecessor")?;
            if self.successor(&prior)? != current {
                return Err("conflicting disposable replacement retry".into());
            }
            return receipt(&current);
        }
        let next = self.successor(&current)?;
        let peers = next.connect()?;
        replacement_probe::preflight(&peers, self.slot).await?;
        authority.check_authority()?;
        let prepared = (next.generation(), next.fingerprint()?);
        store.prepare_placement((self.generation, self.fingerprint), prepared)?;
        super::super::members::publish_disposable(authority.root(), next.encode()?.as_bytes())?;
        store.resume_placement(prepared.0, prepared.1)?;
        authority.check_authority()?;
        receipt(&next)
    }
}

fn receipt(roster: &Roster) -> Result<()> {
    let fingerprint = crate::incoming::member_header(&roster.fingerprint()?);
    println!(
        "generation={} roster_sha256={}",
        roster.generation(),
        fingerprint.to_str()?
    );
    Ok(())
}
