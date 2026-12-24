//! Inject Linux segment errors in a disposable process without production hooks.
#[path = "../../../tests/support/cas_dir.rs"]
mod cas_dir;
mod workload;

use std::{env, fs, io, path::Path, process::Command};

fn main() -> io::Result<()> {
    let args: Vec<_> = env::args_os().skip(1).collect();
    if let [mode, syscall] = args.as_slice() {
        assert_eq!(mode, "--child");
        let syscall = syscall.to_str().unwrap();
        assert!(matches!(syscall, "ftruncate" | "fsync" | "fdatasync"));
        let dir = Path::new(".");
        assert_eq!(fs::read_to_string(dir.join("fault-case"))?, syscall);
        workload::exercise(dir, syscall);
        return Ok(());
    }
    assert!(args.is_empty());
    // Segment::open already synchronizes the file once. The directory and
    // redb syncs must be excluded from both tracing and injection.
    for (syscall, nth) in [("fdatasync", 1), ("ftruncate", 1), ("fsync", 2)] {
        let tmp = cas_dir::Dir::new();
        let dir = tmp.0.canonicalize()?;
        workload::seed(&dir);
        fs::write(dir.join("fault-case"), syscall)?;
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
            .args(["--child", syscall])
            .status()?;
        let log = fs::read_to_string(trace)?;
        assert!(status.success(), "{syscall} child failed: {log}");
        let mut lines = log.lines().filter(|line| line.starts_with(syscall));
        assert!(
            lines
                .nth(nth - 1)
                .is_some_and(|line| line.contains("EIO") && line.contains("INJECTED")),
            "{log}"
        );
        assert_eq!(log.matches("INJECTED").count(), 1);
        workload::verify(&dir, syscall);
        println!("{syscall} EIO recovery passed");
    }
    Ok(())
}
