//! Width-only diagnostic. No owner RPCs and no authority to prepare or activate.
use super::{
    super::{APPEND_LIMIT, Placement, ROLLING_LIMIT, paths::Paths},
    *,
};
use std::{path::PathBuf, sync::Arc};

const BUCKETS: usize = 65_536;

struct Observation {
    state: State,
    fleet: Fleet,
    epoch: Epoch,
}

impl Observation {
    fn read(map: &Layout, root: &Path) -> Result<Self> {
        let state = State::open(map, root)?;
        let fleet = state
            .fleet()
            .ok_or("expected a bound rolling fleet")?
            .clone();
        let (epoch, _) = state.current(map)?;
        Ok(Self {
            state,
            fleet,
            epoch,
        })
    }
}

fn common<'a>(map: &Layout, expected: Id, roots: &'a [Observation]) -> Result<&'a Epoch> {
    let first = roots.first().ok_or("missing rolling roots")?;
    if first.epoch.prepared
        || first.epoch.id(map, &first.fleet) != expected
        || !roots.iter().zip(&first.fleet.roots).all(|(row, id)| {
            row.fleet.local == *id
                && row.fleet.digest == first.fleet.digest
                && row.fleet.roots == first.fleet.roots
                && row.epoch == first.epoch
        })
        || roots.len() != first.fleet.roots.len()
    {
        return Err("forecast requires the exact active head on every enrolled root".into());
    }
    Ok(&first.epoch)
}

fn requested(input: &str, mut previous: usize) -> Result<Vec<usize>> {
    if input.len() > 9 {
        return Err("forecast accepts one or two comma-separated widths".into());
    }
    let mut result = Vec::new();
    for field in input.split(',') {
        let width: usize = field.parse()?;
        if result.len() == 2
            || field != width.to_string()
            || width > ROLLING_LIMIT
            || width
                .checked_sub(previous)
                .is_none_or(|delta| !(1..=APPEND_LIMIT).contains(&delta))
        {
            return Err(
                "forecast widths must append one to eight slots per step, up to 1024 slots".into(),
            );
        }
        result.push(width);
        previous = width;
    }
    Ok(result)
}

#[derive(Debug, Eq, PartialEq)]
struct Counts {
    writer_changed: usize,
    prior_home_removed: usize,
    initial_home_unreachable: usize,
}

fn measure(base: &Paths, current: &Paths, next: &Paths) -> Counts {
    let mut counts = Counts {
        writer_changed: 0,
        prior_home_removed: 0,
        initial_home_unreachable: 0,
    };
    for bucket in 0..=u16::MAX {
        let mut key = [0; 32];
        key[..2].copy_from_slice(&bucket.to_le_bytes());
        let writer = next.index(&key);
        let eligible = |home| writer == home || next.alternatives(&key).any(|slot| slot == home);
        counts.writer_changed += usize::from(writer != current.index(&key));
        counts.prior_home_removed += usize::from(
            !eligible(current.index(&key))
                || current.alternatives(&key).any(|home| !eligible(home)),
        );
        counts.initial_home_unreachable += usize::from(!eligible(base.index(&key)));
    }
    counts
}

impl Counts {
    fn report(&self) -> Value {
        json!({"writer_changed_buckets": self.writer_changed,
               "prior_home_removed_buckets": self.prior_home_removed,
               "initial_home_unreachable_buckets": self.initial_home_unreachable})
    }
}

fn project(
    initial: Arc<Placement>,
    widths: &[usize],
    added: &[usize],
) -> Result<(usize, Vec<Value>)> {
    let base = Paths::initial(initial.clone());
    let mut history = widths.to_vec();
    let mut current = Paths::replay(initial.clone(), &history, false)?;
    let initial_unreachable = measure(&base, &current, &current).initial_home_unreachable;
    let mut steps = Vec::with_capacity(added.len());
    for &width in added {
        history.push(width);
        let prepared = Paths::replay(initial.clone(), &history, true)?;
        let active = match prepared.activate_wide_append(history[history.len() - 2]) {
            Some(paths) => paths,
            None => Paths::replay(initial.clone(), &history, false)?,
        };
        steps.push(
            json!({"width": width, "prepared": measure(&base, &current, &prepared).report(),
                         "active": measure(&base, &current, &active).report()}),
        );
        current = active;
    }
    Ok((initial_unreachable, steps))
}

pub(in super::super) fn run(args: &[String]) -> Result<()> {
    let [file, head, widths, roots @ ..] = args else {
        return Err("expected FILE HEAD WIDTHS and every enrolled rolling root".into());
    };
    if !(2..=8).contains(&roots.len()) || roots.iter().any(|root| root.len() > 1024) {
        return Err("forecast requires two to eight bounded root paths".into());
    }
    let expected = crate::parse_hash(head)?;
    if expected == [0; 32] || hex(expected) != *head {
        return Err("expected a canonical nonzero active head".into());
    }
    let path = Path::new(file);
    let map = Layout::load(path)?;
    let mut paths = Vec::<PathBuf>::new();
    for root in roots {
        let root = std::fs::canonicalize(root)?;
        if paths
            .iter()
            .any(|other| other.starts_with(&root) || root.starts_with(other))
        {
            return Err("forecast roots must be distinct and disjoint".into());
        }
        paths.push(root);
    }
    let mut rows = roots
        .iter()
        .map(|root| Observation::read(&map, Path::new(root)))
        .collect::<Result<Vec<_>>>()?;
    rows.sort_unstable_by_key(|row| row.fleet.local);
    let epoch = common(&map, expected, &rows)?;
    let width = epoch.owners.len();
    let targets = requested(widths, width)?;
    epoch
        .generation
        .checked_add(targets.len() as u64)
        .ok_or("CAS generation limit reached")?;
    let (baseline, steps) = project(
        Arc::new(Placement::initial(map.blobs.len())?),
        &epoch.widths,
        &targets,
    )?;
    unchanged(path, &map)?;
    for row in &rows {
        if row.state.current(&map)?.0 != row.epoch {
            return Err("rolling head changed during forecast".into());
        }
    }
    println!(
        "{}",
        json!({"schema": "forge-disposable-route-forecast-v1",
        "head_sha256": head, "generation": epoch.generation, "current_width": width,
        "buckets": BUCKETS, "current_initial_home_unreachable_buckets": baseline,
        "steps": steps})
    );
    Ok(())
}

#[cfg(test)]
#[path = "forecast/tests.rs"]
mod tests;
