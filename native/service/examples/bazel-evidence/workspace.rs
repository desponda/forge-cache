//! Build the repository's Rust tools through a degraded three-owner cache.
//! Verify the rebuilt owner directly, even for outputs with a shared digest.
use crate::{
    direct,
    evidence::{Artifact, Result},
    fleet::{Fleet, with_cleanup},
    process::Process,
    recovery,
    runner::{self, Scratch},
};
use sha2::{Digest, Sha256};
use std::{
    fs::{self, File},
    io::{self, Read},
    path::{Path, PathBuf},
    time::Duration,
};

const OUTPUTS: [&str; 13] = [
    "capacity.bin",
    "capacity.tests.bin",
    "cutover.bin",
    "cutover.tests.bin",
    "disk.bin",
    "disk.tests.bin",
    "capacity.tests.ok",
    "cutover.tests.ok",
    "disk.tests.ok",
    "capacity.report",
    "cutover.report",
    "disk.report",
    "release.report",
];

pub(super) fn run(service: &Path, bazel: &Path, rustc: &Path, script: &Path) -> Result<()> {
    let service = runner::executable(service)?;
    let bazel = runner::standalone_bazel(bazel)?;
    let rustc = runner::executable(rustc)?;
    let script = runner::executable(script)?;
    let scratch = Scratch::new(&std::env::temp_dir())?;
    let mut fleet = Fleet::new(scratch.path(), &service);
    let result = trial(
        scratch.path(),
        &mut fleet,
        &service,
        &bazel,
        &rustc,
        &script,
    );
    let result = with_cleanup(result, fleet.stop_all());
    drop(fleet);
    with_cleanup(result, scratch.remove())?;
    println!("Verified 13 output paths on each of three distinct owners on one Linux host.");
    Ok(())
}

fn trial(
    root: &Path,
    fleet: &mut Fleet<'_>,
    service: &Path,
    bazel: &Path,
    rustc: &Path,
    script: &Path,
) -> Result<()> {
    for dir in ["home", "tmp", "trial"] {
        fs::create_dir(root.join(dir)).map_err(|e| format!("create {dir}: {e}"))?;
    }
    let (ports, owners) = recovery::group(fleet, ["a", "b", "c"])?;
    let address = fleet.start("actions", 0, None, &[recovery::triple(ports)], true)?;
    fleet.stop("a")?;
    println!(
        "One of three storage processes is offline. Building and testing three Rust utilities with Bazel."
    );
    let base = root.join("trial");
    let mut command = runner::command(script, root);
    command.env("FORGE_WORKSPACE_MANAGED", "1");
    command
        .arg("--disposable-cache")
        .arg(format!("grpc://{address}"))
        .arg(bazel)
        .arg(rustc)
        .arg(service)
        .arg(&base);
    let log = root.join("build.log");
    let mut child = Process::start(command, "workspace trial", &log, None)?;
    // Four bounded batch builds plus toolchain and explanation checks.
    child.finish(Duration::from_secs(420), || fleet.snapshot().map(|_| ()))?;
    let artifacts = outputs(&single_run(&base)?)?;
    for line in bounded_text(&log, 4096)?
        .lines()
        .filter(|line| line.ends_with("local executions"))
    {
        println!("  {line}");
    }

    let pending = recovery::repair_count(fleet, 1, 1)?;
    if pending == 0 {
        return Err("expected repair work with one owner absent for all builds".into());
    }
    println!("Reopening the original owner with {pending} pending repairs.");
    fleet.restart_existing("a", ports[0], None, &[], false)?;
    recovery::wait_for_repairs(fleet, 1, 1)?;
    direct::verify_group(&owners, &artifacts.iter().collect::<Vec<_>>())?;
    fleet.snapshot()?;
    println!("No repairs pending. All 39 direct reads matched the edited build.");
    Ok(())
}

fn single_run(base: &Path) -> Result<PathBuf> {
    let mut entries = fs::read_dir(base).map_err(|e| e.to_string())?;
    let run = entries
        .next()
        .ok_or("missing workspace")?
        .map_err(|e| e.to_string())?;
    if entries.next().is_some() || !run.file_type().map_err(|e| e.to_string())?.is_dir() {
        return Err("expected one workspace directory".into());
    }
    Ok(run.path())
}

fn bounded_text(path: &Path, limit: u64) -> Result<String> {
    let mut text = String::new();
    File::open(path)
        .and_then(|f| f.take(limit + 1).read_to_string(&mut text))
        .map_err(|e| format!("{}: {e}", path.display()))?;
    if text.len() as u64 > limit {
        return Err(format!("{} exceeds {limit} bytes", path.display()));
    }
    Ok(text)
}

fn outputs(run: &Path) -> Result<Vec<Artifact>> {
    let hashes = bounded_text(&run.join("evidence/repeat.hashes"), 4096)?;
    let mut lines = hashes.lines();
    let mut files = Vec::with_capacity(OUTPUTS.len());
    for name in OUTPUTS {
        // Recompute the digest from the final output bytes, independently of
        // both the shell verifier and the cache. Never trust paths in a log.
        let path = run.join("workspace/bazel-bin").join(name);
        let meta = path
            .symlink_metadata()
            .map_err(|e| format!("{name}: {e}"))?;
        if !meta.is_file() || meta.len() == 0 || meta.len() > direct::LIMIT as u64 {
            return Err(format!("invalid workspace output {name}"));
        }
        let mut digest = Sha256::new();
        let bytes = File::open(&path)
            .and_then(|f| io::copy(&mut f.take(direct::LIMIT as u64 + 1), &mut digest))
            .map_err(|e| format!("hash {name}: {e}"))?;
        let sha256 = format!("{:x}", digest.finalize());
        if bytes != meta.len() || lines.next() != Some(format!("{sha256}  ./{name}").as_str()) {
            return Err(format!("workspace digest or size mismatch for {name}"));
        }
        files.push(Artifact {
            sha256,
            bytes: bytes as usize,
        });
    }
    if lines.next().is_some() {
        return Err("extra hash in workspace receipt".into());
    }
    Ok(files)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exact_repeat_receipt_survives_only_with_the_same_complete_output_set() {
        let scratch = Scratch::new(&std::env::temp_dir()).unwrap();
        let run = scratch.path();
        let receipt = run.join("evidence/repeat.hashes");
        let out = run.join("workspace/bazel-bin");
        fs::create_dir_all(&out).unwrap();
        fs::create_dir(run.join("evidence")).unwrap();
        let mut lines = String::new();
        for name in OUTPUTS {
            let bytes = name.repeat(8192);
            fs::write(out.join(name), &bytes).unwrap();
            lines.push_str(&format!(
                "{:x}  ./{name}\n",
                Sha256::digest(bytes.as_bytes())
            ));
        }
        fs::write(&receipt, &lines).unwrap();
        let artifacts = outputs(run).unwrap();
        assert_eq!(artifacts.len(), 13);
        assert!(artifacts[0].bytes > 65536);
        fs::write(&receipt, format!("{lines}extra\n")).unwrap();
        assert!(outputs(run).is_err());
        fs::write(&receipt, lines).unwrap();
        let first = out.join(OUTPUTS[0]);
        fs::write(&first, "changed").unwrap();
        assert!(outputs(run).is_err());
        File::create(first)
            .unwrap()
            .set_len(direct::LIMIT as u64 + 1)
            .unwrap();
        assert!(outputs(run).is_err());
    }
}
