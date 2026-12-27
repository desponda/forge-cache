//! One audited, aligned interior span, used only when an item cannot append.
use super::*;

const BLOCK: u64 = 4096;
const MAX_CHUNKS: usize = 64;
pub(super) const MAX_BYTES: u64 = 4 << 20;

impl Store {
    /// Audit the existing dedicated standard owner under its exclusive lock.
    /// The serving role must already enforce strict reopen and a pinned owner.
    /// No owner data is removed or changed by enabling reuse.
    pub fn enable_gap_reuse(&mut self) -> io::Result<()> {
        if self.format != StoreFormat::Standard
            || self.repair_policy != debt::Policy::Standard
            || self.owners.is_some()
            || self.gap_reuse
        {
            return Err(Error::new(
                ErrorKind::InvalidInput,
                "gap reuse requires an untracked standard CAS owner",
            ));
        }
        let summary = self.inventory_summary()?;
        if self.member_id()?.is_none()
            || self.placement_receipt()?.is_some()
            || summary.actions != 0
            || summary.action_bytes != 0
            || summary.tail_bytes != 0
        {
            return Err(Error::new(
                ErrorKind::InvalidInput,
                "gap reuse needs an enrolled CAS owner with a clean segment",
            ));
        }
        self.enable_ownership_with_actions(|_| Err(corrupt()))?;
        self.gap_reuse = true;
        Ok(())
    }

    pub(super) fn admission_gap(&self) -> Option<(u64, u64)> {
        if self.gap_reuse {
            self.owners.as_ref().and_then(|owners| owners.gap)
        } else {
            self.large_gap
                .as_ref()
                .filter(|span| !span.is_empty())
                .map(|span| (span.start, span.end))
        }
    }
}

type Chunk<'a> = (Key, &'a [u8]);

/// Split a bounded disposable refill at a chunk boundary. A prefix uses
/// one completely free, block-aligned gap. The suffix must fit at EOF.
/// Both candidate selection and actual admission use the same rule.
pub(super) fn split_refill(
    gap: Option<(u64, u64)>,
    append: u64,
    total: u64,
    lengths: impl Iterator<Item = u64>,
) -> Option<(usize, u64)> {
    let (lo, hi) = gap?;
    let available = hi.checked_sub(lo)?;
    if !lo.is_multiple_of(BLOCK)
        || !hi.is_multiple_of(BLOCK)
        || total <= append
        || total > MAX_BYTES
        || total.saturating_sub(append) > available
    {
        return None;
    }
    let mut bytes = 0;
    let mut prefix = (0, 0);
    for (index, n) in lengths.enumerate() {
        if index >= MAX_CHUNKS || n == 0 {
            return None;
        }
        bytes = u64::checked_add(bytes, n)?;
        if bytes <= available {
            prefix = (index + 1, bytes);
        }
    }
    (bytes == total && total.checked_sub(prefix.1)? <= append).then_some(prefix)
}

/// Several items may contribute chunks to one write. A rejected item's
/// staged chunks never enter the group or the transaction's shared proofs.
#[derive(Default)]
pub(super) struct GapWrite<'a> {
    chunks: Vec<Chunk<'a>>,
    bytes: u64,
    sparse: bool,
}

impl<'a> GapWrite<'a> {
    pub(super) fn for_store(store: &Store) -> Self {
        Self {
            sparse: store.large_gap.is_some(),
            ..Self::default()
        }
    }

    pub(super) fn fits(&self, gap: Option<(u64, u64)>, count: usize, bytes: u64) -> bool {
        gap.is_some_and(|(lo, hi)| {
            let total = self.bytes + bytes;
            let count = self.chunks.len() + count;
            let fits = if self.sparse {
                // One legal buffered request (a batch is smaller). The
                // admission loop independently charges every manifest part.
                total <= OBJECT_LIMIT as u64 && count as u64 <= large_retire::MAX_PARTS
            } else {
                total <= MAX_BYTES && count <= MAX_CHUNKS
            };
            fits && total.next_multiple_of(BLOCK) <= hi.saturating_sub(lo)
        })
    }

    pub(super) fn stage(
        &mut self,
        gap: Option<(u64, u64)>,
        pending: &mut Vec<Chunk<'a>>,
        start: usize,
        bytes: u64,
    ) -> bool {
        if !self.fits(gap, pending.len() - start, bytes) {
            return false;
        }
        self.chunks.extend(pending.drain(start..));
        self.bytes += bytes;
        true
    }

    /// The caller only uses this for one admitted object. Keep exactly
    /// the suffix in pending so the usual append and accounting apply.
    pub(super) fn stage_split(
        &mut self,
        gap: Option<(u64, u64)>,
        append: u64,
        pending: &mut Vec<Chunk<'a>>,
        total: u64,
    ) -> Option<u64> {
        if !self.is_empty() {
            return None;
        }
        let (count, bytes) = split_refill(
            gap,
            append,
            total,
            pending.iter().map(|(_, part)| part.len() as u64),
        )?;
        self.chunks.extend(pending.drain(..count));
        self.bytes = bytes;
        Some(total - bytes)
    }

    pub(super) fn is_empty(&self) -> bool {
        self.chunks.is_empty()
    }

    pub(super) fn chunks(&self) -> &[Chunk<'a>] {
        &self.chunks
    }

    pub(super) fn bytes(&self) -> u64 {
        self.bytes
    }

    pub(super) fn target(&self, gap: Option<(u64, u64)>) -> io::Result<u64> {
        let (lo, hi) = gap.ok_or_else(corrupt)?;
        let bytes: u64 = self.chunks.iter().map(|(_, part)| part.len() as u64).sum();
        if bytes != self.bytes
            || !lo.is_multiple_of(BLOCK)
            || !hi.is_multiple_of(BLOCK)
            || !self.fits(gap, 0, 0)
        {
            return Err(corrupt());
        }
        Ok(lo)
    }

    pub(super) fn remaining(&self, gap: Option<(u64, u64)>) -> Option<(u64, u64)> {
        gap.and_then(|(lo, hi)| {
            // Reserve the whole final block against the next turn.
            let next = lo + self.bytes.next_multiple_of(BLOCK);
            (next < hi).then_some((next, hi))
        })
    }
}

/// A chunk is at most 256 KiB. Each group must fit both segment limits
/// even when a buffered object needs more than one group.
pub(super) fn write_groups(
    window: &mut forge_storage::segment::AppendWindow<'_>,
    chunks: &[Chunk<'_>],
    bytes: u64,
) -> io::Result<()> {
    let group_size = if bytes > MAX_BYTES { 16 } else { MAX_CHUNKS };
    let mut slices = Vec::with_capacity(group_size.min(chunks.len()));
    for group in chunks.chunks(group_size) {
        slices.clear();
        slices.extend(group.iter().map(|&(_, part)| part));
        window.write_group(&slices)?;
    }
    Ok(())
}

pub(super) fn insert_locations(
    chunks: &mut redb::Table<'_, &'static Key, (u64, u32)>,
    mut offset: u64,
    input: &[Chunk<'_>],
) -> io::Result<()> {
    for &(hash, part) in input {
        chunks
            .insert(&hash, (offset, part.len() as u32))
            .map_err(Error::other)?;
        offset += part.len() as u64;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn group_packs_across_items_and_rounds_only_at_turn_boundary() {
        let span = Some((BLOCK, 3 * BLOCK));
        let mut group = GapWrite::default();
        let mut pending = vec![([0; 32], b"append".as_slice()), ([1; 32], &[1; 2047])];
        assert!(group.stage(span, &mut pending, 1, 2047));
        pending.push(([2; 32], &[2; 2048]));
        assert!(group.stage(span, &mut pending, 1, 2048));
        assert_eq!(pending, [([0; 32], b"append".as_slice())]);
        assert_eq!(group.chunks().len(), 2);
        assert_eq!(group.bytes(), BLOCK - 1);
        assert_eq!(group.remaining(span), Some((2 * BLOCK, 3 * BLOCK)));

        pending.push(([3; 32], &[3; 4098]));
        assert!(!group.stage(span, &mut pending, 1, 4098));
        assert_eq!(pending.len(), 2);
        assert_eq!(group.bytes(), BLOCK - 1);
    }

    #[test]
    fn charge_limits_apply_to_the_entire_group() {
        const SPAN: Option<(u64, u64)> = Some((BLOCK, BLOCK + 2 * MAX_BYTES));
        let mut pending = vec![([1; 32], &[1; 1][..]); MAX_CHUNKS];
        let mut group = GapWrite::default();
        assert!(group.stage(SPAN, &mut pending, 0, MAX_CHUNKS as u64));
        assert!(!group.fits(SPAN, 1, 1));

        let mut group = GapWrite::default();
        let data = vec![2; (MAX_BYTES / 16) as usize];
        pending.extend((0..16u8).map(|id| ([id; 32], data.as_slice())));
        assert!(group.stage(SPAN, &mut pending, 0, MAX_BYTES));
        assert!(!group.fits(SPAN, 1, 1));
    }
}
