//! Inject Linux segment errors in a disposable process without production hooks.
#[path = "../../../tests/support/cas_dir.rs"]
mod cas_dir;
mod workload;

use std::{env, fs, io, path::Path, process::Command};

fn main() -> io::Result<()> {
    let args: Vec<_> = env::args_os().skip(1).collect();
    if let [mode, case] = args.as_slice() {
        assert_eq!(mode, "--child");
        let case = case.to_str().unwrap();
        assert!(matches!(
            case,
            "ftruncate"
                | "fsync"
                | "fdatasync"
                | "gap-pwrite64"
                | "gap-second-pwrite64"
                | "gap-fsync"
        ));
        let dir = Path::new(".");
        assert_eq!(fs::read_to_string(dir.join("fault-case"))?, case);
        workload::exercise(dir, case);
        return Ok(());
    }
    assert!(args.is_empty());
    // Segment::open already synchronizes the file once. The directory and
    // redb syncs must be excluded from both tracing and injection.
    for (case, nth) in [
        ("fdatasync", 1),
        ("ftruncate", 1),
        ("fsync", 2),
        ("gap-pwrite64", 1),
        ("gap-second-pwrite64", 2),
        ("gap-fsync", 2),
    ] {
        let syscall = case.rsplit('-').next().unwrap();
        let tmp = cas_dir::Dir::new();
        let dir = tmp.0.canonicalize()?;
        workload::seed(&dir, case);
        fs::write(dir.join("fault-case"), case)?;
        let trace = dir.join("trace");
        let status = Command::new("strace")
            .current_dir(&dir)
            .args(["-qq", "-o"])
            .arg(&trace)
            .arg("-P")
            .arg(dir.join("payload.v1.seg"))
            .arg("-e")
            .arg(format!("trace={syscall}"))
            .arg("-e")
            .arg(format!("inject={syscall}:error=EIO:when={nth}"))
            .arg(env::current_exe()?)
            .args(["--child", case])
            .status()?;
        let log = fs::read_to_string(trace)?;
        assert!(status.success(), "{case} child failed: {log}");
        let mut lines = log.lines().filter(|line| line.starts_with(syscall));
        assert!(
            lines
                .nth(nth - 1)
                .is_some_and(|line| line.contains("EIO") && line.contains("INJECTED")),
            "{log}"
        );
        assert_eq!(log.matches("INJECTED").count(), 1);
        workload::verify(&dir, case);
        println!("{case} EIO recovery passed");
    }
    Ok(())
}
