//! Canonical status receipts for the operator-controlled fleet barrier.
use super::{Fleet, Layout, Phase, Result, Stage};
use rustix::fs::{Mode, OFlags, open};
use serde_json::Value;
use sha2::{Sha256, digest::Output};
use std::{
    fs::{File, symlink_metadata},
    io::Read,
};

const MAX_RECEIPT: usize = 2048;

fn identify(row: &mut Value, root: [u8; 32], fleet: [u8; 32]) {
    row["root_id"] = Value::String(format!("{:x}", Output::<Sha256>::from(root)));
    row["fleet_sha256"] = Value::String(format!("{:x}", Output::<Sha256>::from(fleet)));
}

pub(super) fn report(map: &Layout, phase: &Phase, fleet: Option<&Fleet>) -> Result<Value> {
    let mut row = phase.report(map)?;
    if let Some(fleet) = fleet {
        identify(&mut row, fleet.local, fleet.digest);
    }
    Ok(row)
}

pub(super) fn require(
    map: &Layout,
    stage: &Stage,
    fleet: &Fleet,
    paths: &[String],
    active_only: bool,
) -> Result<()> {
    if !(2..=8).contains(&fleet.roots.len()) || paths.len() != fleet.roots.len() {
        return Err("expected one receipt per enrolled disposable growth root".into());
    }

    // Compute placement counts once per phase, then compare exact producer bytes.
    let mut active = Phase::Active(stage.clone()).report(map)?;
    let mut prepared = if active_only {
        None
    } else {
        Some(Phase::Prepared(stage.clone()).report(map)?)
    };
    let mut expected = Vec::with_capacity(fleet.roots.len());
    for &root in &fleet.roots {
        identify(&mut active, root, fleet.digest);
        let prepared_line = prepared.as_mut().map(|row| {
            identify(row, root, fleet.digest);
            format!("{row}\n")
        });
        expected.push((format!("{active}\n"), prepared_line));
    }

    compare(expected, paths)
}

pub(super) fn compare(mut expected: Vec<(String, Option<String>)>, paths: &[String]) -> Result<()> {
    if expected.len() != paths.len() {
        return Err("expected one receipt per enrolled root".into());
    }
    for path in paths {
        let bytes = read(path)?;
        let Some(index) = expected.iter().position(|(active, prepared)| {
            bytes == active.as_bytes()
                || prepared.as_ref().is_some_and(|row| bytes == row.as_bytes())
        }) else {
            return Err("invalid or repeated disposable growth receipt".into());
        };
        expected.swap_remove(index);
    }
    Ok(())
}

fn read(path: &str) -> Result<Vec<u8>> {
    if !symlink_metadata(path)?.is_file() {
        return Err("expected a regular disposable growth receipt file".into());
    }
    let file = File::from(open(
        path,
        OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NOFOLLOW | OFlags::NONBLOCK,
        Mode::empty(),
    )?);
    let metadata = file.metadata()?;
    if !metadata.is_file() {
        return Err("expected a regular disposable growth receipt file".into());
    }
    if !(1..=MAX_RECEIPT as u64).contains(&metadata.len()) {
        return Err("invalid disposable growth receipt length".into());
    }
    let mut bytes = Vec::new();
    file.take(MAX_RECEIPT as u64 + 1).read_to_end(&mut bytes)?;
    if bytes.len() as u64 != metadata.len() {
        return Err("disposable growth receipt length changed during read".into());
    }
    Ok(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cas_dir::Dir;
    use rustix::fs::{CWD, mkfifoat};
    use std::{fs, os::unix::fs::symlink};

    fn setup() -> (Layout, Stage, Fleet) {
        let map = Layout {
            profile: crate::frontend::cluster::disposable::layout::Profile::Standard,
            digest: [1; 32],
            blobs: vec![(19101, [2; 32])],
            actions: vec![(19201, [3; 32])],
        };
        let stage = Stage {
            profile: map.profile,
            id: [4; 32],
            added: vec![(19102, [5; 32])],
        };
        let fleet = Fleet {
            local: [6; 32],
            digest: [8; 32],
            roots: vec![[6; 32], [7; 32]],
        };
        (map, stage, fleet)
    }

    // Independent golden receipt for an even split of the original 65,536 buckets.
    fn line(phase: &str, root: &str) -> String {
        format!(
            concat!(
                "{{\"base_sha256\":\"{}\",\"fleet_sha256\":\"{}\",",
                "\"moved_buckets\":32768,\"original_owners\":1,\"phase\":\"{}\",",
                "\"root_id\":\"{}\",\"stage_sha256\":\"{}\",",
                "\"target_owners\":2,\"total_buckets\":65536}}\n"
            ),
            "01".repeat(32),
            "08".repeat(32),
            phase,
            root.repeat(32),
            "04".repeat(32)
        )
    }

    fn path(dir: &Dir, name: &str) -> String {
        dir.0.join(name).into_os_string().into_string().unwrap()
    }

    #[test]
    fn receipts_match_status_bytes_and_allow_active_predecessors_in_any_order() {
        let (map, stage, fleet) = setup();
        let phase = Phase::Prepared(stage.clone());
        assert_eq!(
            report(&map, &phase, None).unwrap(),
            phase.report(&map).unwrap()
        );
        assert_eq!(
            format!("{}\n", report(&map, &phase, Some(&fleet)).unwrap()),
            line("prepared", "06")
        );

        let dir = Dir::new();
        let a = path(&dir, "a");
        let b = path(&dir, "b");
        fs::write(&a, line("prepared", "06")).unwrap();
        fs::write(&b, line("active", "07")).unwrap();
        let paths = [b, a];
        require(&map, &stage, &fleet, &paths, false).unwrap();
        assert!(require(&map, &stage, &fleet, &paths, true).is_err());
        fs::write(&paths[1], line("active", "06")).unwrap();
        require(&map, &stage, &fleet, &paths, true).unwrap();
    }

    #[test]
    fn receipts_reject_wrong_coverage_identity_plan_or_framing() {
        let (map, stage, fleet) = setup();
        let dir = Dir::new();
        let paths = [path(&dir, "a"), path(&dir, "b")];
        fs::write(&paths[0], line("active", "06")).unwrap();
        assert!(require(&map, &stage, &fleet, &paths[..1], false).is_err());
        let extra = [paths[0].clone(), paths[1].clone(), paths[1].clone()];
        assert!(require(&map, &stage, &fleet, &extra, false).is_err());

        let correct = line("active", "07");
        for wrong in [
            line("prepared", "06"),
            line("active", "09"),
            line("base", "07"),
            correct.replace(&"01".repeat(32), &"09".repeat(32)),
            correct.replace(&"08".repeat(32), &"09".repeat(32)),
            correct.replace(&"04".repeat(32), &"09".repeat(32)),
            correct.replace("32768", "\"32768\""),
            correct.replace("\"target_owners\":2", "\"target_owners\":2,\"extra\":0"),
            correct.replace('{', "{ "),
            correct.trim_end().to_owned(),
            format!("{correct}\n"),
            correct.repeat(2),
            "x".repeat(MAX_RECEIPT + 1),
        ] {
            fs::write(&paths[1], &wrong).unwrap();
            assert!(
                require(&map, &stage, &fleet, &paths, false).is_err(),
                "accepted invalid receipt {wrong:?}"
            );
        }
    }

    #[test]
    fn receipts_reject_symlinks_directories_and_fifos() {
        let dir = Dir::new();
        let regular = path(&dir, "regular");
        fs::write(&regular, line("active", "06")).unwrap();
        let link = path(&dir, "link");
        symlink(&regular, &link).unwrap();
        assert!(read(&link).is_err());
        let directory = path(&dir, "directory");
        fs::create_dir(&directory).unwrap();
        assert!(read(&directory).is_err());
        let fifo = path(&dir, "fifo");
        mkfifoat(CWD, fifo.as_str(), Mode::RUSR | Mode::WUSR).unwrap();
        assert!(read(&fifo).is_err());
    }
}
