//! Fixed routes derived independently from the fixture and the partition
//! ranking in decision 0008. Do not use the server's placement function.
use crate::{
    direct::{self, Owner},
    evidence::{Artifact, Report, Result},
};

#[derive(Clone, Copy)]
struct Expected {
    name: &'static str,
    bucket: u16,
    bytes: usize,
}

const fn file(name: &'static str, bucket: u16, bytes: usize) -> Expected {
    Expected {
        name,
        bucket,
        bytes,
    }
}

const STATIONARY: [Expected; 3] = [
    file("admin.sources", 21774, 3),
    file("shop.sources", 19464, 3),
    file("isolated.sources", 51816, 3),
];
const OTHER: Expected = file("shop.bundle", 6131, 42);
// The first pair is cold. The second pair is first uploaded during the
// outage. All four buckets are in group zero and move to group two.
const MOVING: [Expected; 4] = [
    file("admin.bundle", 27382, 43),
    file("isolated.bundle", 63844, 24),
    file("admin.bundle", 5542, 59),
    file("admin.sources", 19390, 3),
];

const fn logical_bytes(files: &[Expected]) -> u64 {
    let mut total = 0;
    let mut i = 0;
    while i < files.len() {
        total += files[i].bytes as u64;
        i += 1;
    }
    total
}

#[derive(Clone, Copy)]
pub(super) struct CopyFloor {
    pub(super) objects: u64,
    pub(super) bytes: u64,
}

pub(super) const GROWTH: CopyFloor = CopyFloor {
    objects: MOVING.len() as u64,
    bytes: logical_bytes(&MOVING),
};
pub(super) const REPLACEMENT: CopyFloor = CopyFloor {
    objects: GROWTH.objects + STATIONARY.len() as u64,
    bytes: GROWTH.bytes + logical_bytes(&STATIONARY),
};
pub(super) const STATIONARY_OBJECTS: u64 = STATIONARY.len() as u64 + 1;

pub(super) struct Outputs<'a> {
    pub(super) original: [&'a Artifact; 5],
    pub(super) stationary: [&'a Artifact; 3],
    pub(super) other: [&'a Artifact; 1],
    pub(super) moving: [&'a Artifact; 4],
}

fn at(report: &Report, expected: Expected) -> Result<&Artifact> {
    let Expected {
        name,
        bucket,
        bytes,
    } = expected;
    let file = report
        .artifacts
        .get(name)
        .ok_or_else(|| format!("missing {name}"))?;
    if !file
        .sha256
        .starts_with(&format!("{:04x}", bucket.swap_bytes()))
    {
        return Err(format!("{name} no longer exercises partition {bucket}"));
    }
    if file.bytes != bytes {
        return Err(format!("{name} has {} bytes, expected {bytes}", file.bytes));
    }
    Ok(file)
}

impl<'a> Outputs<'a> {
    pub(super) fn observe(cold: &'a Report, edited: &'a Report) -> Result<Self> {
        let [admin, isolated, edited_bundle, edited_sources] = MOVING;
        let stationary = [
            at(cold, STATIONARY[0])?,
            at(cold, STATIONARY[1])?,
            at(cold, STATIONARY[2])?,
        ];
        let other = [at(cold, OTHER)?];
        let moving = [
            at(cold, admin)?,
            at(cold, isolated)?,
            at(edited, edited_bundle)?,
            at(edited, edited_sources)?,
        ];
        Ok(Self {
            original: [
                moving[0],
                moving[1],
                stationary[0],
                stationary[1],
                stationary[2],
            ],
            stationary,
            other,
            moving,
        })
    }

    pub(super) fn replaced(&self, original: &[Owner; 3], other: &[Owner; 3]) -> Result<()> {
        let mut affected = self.original.to_vec();
        affected.extend_from_slice(&self.moving[2..]);
        direct::verify_group(original, &affected)?;
        direct::verify_group(other, &self.other)
    }

    pub(super) fn expanded(
        &self,
        original: &[Owner; 3],
        other: &[Owner; 3],
        added: &[Owner; 3],
    ) -> Result<()> {
        direct::verify_group(original, &self.stationary)?;
        direct::verify_group(other, &self.other)?;
        direct::verify_group(added, &self.moving)
    }
}
