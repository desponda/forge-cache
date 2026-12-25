//! Filesystem footprint at quiet boundaries of the fixed recovery trial.
use crate::evidence::Result;
use rustix::fs::{AtFlags, FileType, Mode, OFlags, Stat, fstat, open, openat, statat};
use rustix::io::Errno;
use serde_json::{Value, json};
use std::{collections::HashSet, os::fd::AsFd, path::Path};

const DIR: OFlags = OFlags::PATH
    .union(OFlags::DIRECTORY)
    .union(OFlags::NOFOLLOW)
    .union(OFlags::CLOEXEC);
const VOLUMES: usize = 11;
const SEGMENT: &str = "payload.v1.seg";
const INDEX: &str = "index.v1.redb";
type Identity = (u64, u64);

#[derive(Clone, Copy, Debug, Default)]
struct Footprint {
    volumes: u64,
    segment_apparent_bytes: u64,
    segment_allocated_bytes: u64,
    index_allocated_bytes: u64,
}

fn checked_sum(a: u64, b: u64) -> Result<u64> {
    a.checked_add(b)
        .ok_or_else(|| "cache footprint exceeds u64".into())
}

impl Footprint {
    fn add(&mut self, sample: Self) -> Result<()> {
        self.volumes = checked_sum(self.volumes, sample.volumes)?;
        self.segment_apparent_bytes =
            checked_sum(self.segment_apparent_bytes, sample.segment_apparent_bytes)?;
        self.segment_allocated_bytes =
            checked_sum(self.segment_allocated_bytes, sample.segment_allocated_bytes)?;
        self.index_allocated_bytes =
            checked_sum(self.index_allocated_bytes, sample.index_allocated_bytes)?;
        Ok(())
    }

    fn allocated(self) -> Result<u64> {
        checked_sum(self.segment_allocated_bytes, self.index_allocated_bytes)
    }

    fn json(self) -> Result<Value> {
        Ok(json!({
            "volumes": self.volumes,
            "segment_apparent_bytes": self.segment_apparent_bytes,
            "segment_allocated_bytes": self.segment_allocated_bytes,
            "index_allocated_bytes": self.index_allocated_bytes,
            "total_allocated_bytes": self.allocated()?,
        }))
    }

    fn delta(self, before: Self) -> Result<Value> {
        let change = |after: u64, prior: u64| {
            i64::try_from(i128::from(after) - i128::from(prior))
                .map_err(|_| "cache footprint delta exceeds i64".to_owned())
        };
        Ok(json!({
            "volumes": change(self.volumes, before.volumes)?,
            "segment_apparent_bytes": change(self.segment_apparent_bytes, before.segment_apparent_bytes)?,
            "segment_allocated_bytes": change(self.segment_allocated_bytes, before.segment_allocated_bytes)?,
            "index_allocated_bytes": change(self.index_allocated_bytes, before.index_allocated_bytes)?,
            "total_allocated_bytes": change(self.allocated()?, before.allocated()?)?,
        }))
    }
}

fn identity(stat: &Stat) -> Identity {
    (stat.st_dev, stat.st_ino)
}

fn allocation(stat: &Stat) -> Result<u64> {
    u64::try_from(i128::from(stat.st_blocks) * 512).map_err(|_| "invalid block allocation".into())
}

fn file(dir: impl AsFd, name: &str, device: u64) -> Result<Stat> {
    let stat = statat(dir, name, AtFlags::SYMLINK_NOFOLLOW).map_err(|e| format!("{name}: {e}"))?;
    if !FileType::from_raw_mode(stat.st_mode).is_file()
        || stat.st_nlink != 1
        || stat.st_dev != device
    {
        return Err(format!(
            "{name}: expected a private regular file on its volume"
        ));
    }
    Ok(stat)
}

#[derive(Debug)]
pub(super) struct StorageCost {
    root: Identity,
    owned: [Option<Identity>; VOLUMES],
    total: Footprint,
    retired: Footprint,
}

impl StorageCost {
    /// The caller owns the private trial root and keeps the fleet quiescent.
    /// Only directory descriptors are opened. The two named files per volume
    /// are sampled without opening a store or retaining path or data pins.
    pub(super) fn sample(root: &Path) -> Result<Self> {
        let root_path: std::path::PathBuf = root.components().collect();
        let root = open(&root_path, DIR, Mode::empty())
            .map_err(|e| format!("open recovery root {}: {e}", root_path.display()))?;
        let root_stat = fstat(&root).map_err(|e| format!("stat recovery root: {e}"))?;
        let mut sample = Self {
            root: identity(&root_stat),
            owned: [None; VOLUMES],
            total: Footprint::default(),
            retired: Footprint::default(),
        };
        let [replacement, b, c, d, e, f, g, h, i] = super::OWNERS;
        // Fleet creation order. A missing earlier slot must never be treated
        // as an empty volume if an already initialized later slot exists.
        let names = [
            super::OLD,
            b,
            c,
            d,
            e,
            f,
            super::ACTIONS,
            replacement,
            g,
            h,
            i,
        ];
        let mut seen = HashSet::from([sample.root]);
        for (slot, name) in names.into_iter().enumerate() {
            let dir = match openat(&root, name, DIR, Mode::empty()) {
                Ok(dir) => dir,
                Err(Errno::NOENT) => continue,
                Err(e) => return Err(format!("open cache volume {name}: {e}")),
            };
            if slot as u64 != sample.total.volumes {
                return Err(format!("missing cache volume before {name}"));
            }
            let stat = fstat(&dir).map_err(|e| format!("stat cache volume {name}: {e}"))?;
            let id = identity(&stat);
            sample.owned[slot] = Some(id);
            let segment =
                file(&dir, SEGMENT, stat.st_dev).map_err(|error| format!("{name}: {error}"))?;
            let index =
                file(&dir, INDEX, stat.st_dev).map_err(|error| format!("{name}: {error}"))?;
            for id in [id, identity(&segment), identity(&index)] {
                if !seen.insert(id) {
                    return Err(format!("duplicate cache volume or file identity in {name}"));
                }
            }
            match statat(&dir, "index.large.v1.redb", AtFlags::SYMLINK_NOFOLLOW) {
                Err(Errno::NOENT) => (),
                Err(e) => return Err(format!("check alternate index in {name}: {e}")),
                Ok(_) => return Err(format!("unexpected large index in standard volume {name}")),
            }
            let footprint = Footprint {
                volumes: 1,
                segment_apparent_bytes: u64::try_from(segment.st_size)
                    .map_err(|_| format!("{name}: invalid segment length"))?,
                segment_allocated_bytes: allocation(&segment)?,
                index_allocated_bytes: allocation(&index)?,
            };
            sample.total.add(footprint)?;
            if name == super::OLD {
                sample.retired = footprint;
            }
        }
        Ok(sample)
    }

    pub(super) fn summary(&self, before: &Self) -> Result<String> {
        let report = self.report(before)?;
        let kib = |v: &Value| {
            v.as_u64()
                .map(|n| n.div_ceil(1024))
                .ok_or("missing allocation")
        };
        Ok(format!(
            "Space allocated to cache files  {} KiB across 11 stores ({} KiB of indexes, {} KiB on the retired volume). At startup  {} KiB.",
            kib(&report["after"]["total_allocated_bytes"])?,
            kib(&report["after"]["index_allocated_bytes"])?,
            kib(&report["retired_volume"]["total_allocated_bytes"])?,
            kib(&report["before"]["total_allocated_bytes"])?
        ))
    }

    /// Report the final footprint against an earlier sample of this trial.
    /// The final roster must include the retired owner and the new triple.
    fn report(&self, before: &Self) -> Result<Value> {
        if self.total.volumes != VOLUMES as u64 {
            return Err("expected all 11 cache volumes at the end of the recovery trial".into());
        }
        if self.root != before.root
            || self
                .owned
                .iter()
                .zip(before.owned)
                .any(|(after, prior)| prior.is_some() && *after != prior)
        {
            return Err("cache root or previously sampled volume identity changed".into());
        }
        Ok(json!({
            "schema": "forge-bazel-recovery-footprint-v1",
            "allocation_basis": "filesystem st_blocks times 512 for two named files per volume",
            "device_write_bytes": Value::Null,
            "before": before.total.json()?,
            "after": self.total.json()?,
            "delta": self.total.delta(before.total)?,
            "retired_volume": self.retired.json()?,
        }))
    }
}

#[cfg(test)]
#[path = "cost/tests.rs"]
mod tests;
