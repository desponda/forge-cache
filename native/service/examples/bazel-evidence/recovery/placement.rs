//! Fixed routes derived independently from the fixture and the partition
//! ranking in decision 0008. Do not use the server's placement function.
use crate::{
    direct::{self, Owner},
    evidence::{Artifact, Report, Result},
};

pub(super) struct Outputs<'a> {
    pub(super) original: [&'a Artifact; 5],
    pub(super) stationary: [&'a Artifact; 3],
    pub(super) other: [&'a Artifact; 1],
    pub(super) moving: [&'a Artifact; 4],
}

fn at<'a>(report: &'a Report, name: &str, bucket: u16) -> Result<&'a Artifact> {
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
    Ok(file)
}

impl<'a> Outputs<'a> {
    pub(super) fn observe(cold: &'a Report, edited: &'a Report) -> Result<Self> {
        let admin = at(cold, "admin.bundle", 27382)?;
        let isolated = at(cold, "isolated.bundle", 63844)?;
        let stationary = [
            at(cold, "admin.sources", 21774)?,
            at(cold, "shop.sources", 19464)?,
            at(cold, "isolated.sources", 51816)?,
        ];
        let other = [at(cold, "shop.bundle", 6131)?];
        // All four moving objects have even buckets and a rank in the upper
        // half of group zero. Two were first uploaded while a disk was gone.
        let moving = [
            admin,
            isolated,
            at(edited, "admin.bundle", 5542)?,
            at(edited, "admin.sources", 19390)?,
        ];
        Ok(Self {
            original: [admin, isolated, stationary[0], stationary[1], stationary[2]],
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
