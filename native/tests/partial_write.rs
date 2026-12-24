#![cfg(target_os = "linux")]

// A child inherits other threads' descriptors until exec. Keep this test in
// its own executable so it cannot retain locks belonging to reopen tests.
mod support;
use forge_storage::segment::Segment;
use std::fs;
use support::Fixture;

#[test]
fn partial_write_requires_recovery() {
    // Set a 1 KiB file limit in a child only. Ignore SIGXFSZ so pwrite returns EFBIG.
    if std::env::var_os("FORGE_LIMIT_CHILD").is_none() {
        for mode in ["single", "batch"] {
            let output = std::process::Command::new("bash")
            .args([
                "-c",
                r#"trap '' XFSZ; ulimit -f 1 && exec "$1" --exact partial_write_requires_recovery"#,
                "test",
            ])
            .arg(std::env::current_exe().unwrap())
            .env("FORGE_LIMIT_CHILD", mode)
            .output()
            .unwrap();
            assert!(output.status.success(), "{output:?}");
        }
        return;
    }
    let file = Fixture::new();
    let mut segment = Segment::create(&file.0, 4096).unwrap();
    let first = segment.append(b"good").unwrap();
    let snapshot = segment.reader().unwrap();
    if std::env::var("FORGE_LIMIT_CHILD").unwrap() == "single" {
        assert!(segment.append(&[7; 2048]).is_err());
    } else {
        assert!(segment.append_batch(&[&[6; 512], &[7; 2048]]).is_err());
    }
    assert!(segment.reader().is_err());
    assert_eq!(snapshot.read(&first).unwrap(), b"good");
    drop(snapshot);
    assert_eq!(fs::metadata(&file.0).unwrap().len(), 1024);
    assert_eq!(
        segment.append(b"x").unwrap_err().kind(),
        std::io::ErrorKind::Other
    );
    assert_eq!(segment.read(&first).unwrap(), b"good");
    drop(segment);
    let recovered = Segment::open(&file.0, 4096).unwrap();
    assert_eq!(recovered.len(), 1024);
    assert_eq!(recovered.read(&first).unwrap(), b"good");
}
