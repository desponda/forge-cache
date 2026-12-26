//! Both fault limits apply to disposable child processes only.
use super::*;
use std::io;

fn absent(path: &Path) {
    assert_eq!(
        fs::symlink_metadata(path).unwrap_err().kind(),
        io::ErrorKind::NotFound,
        "{path:?}"
    );
}

#[test]
fn destination_never_doubles_as_its_own_private_stage() {
    let scratch = private_scratch();
    let source = scratch.0.join("source");
    fixture(&source, 3);
    // exec preserves the child PID. Choose a legitimate destination
    // whose name matches the copier's first staging candidate.
    let output = invoke(
        Command::new("/bin/sh")
            .env_clear()
            .args([
                "-c",
                r#"exec "$1" team-copy capture "$2" "$3/.forge-team-copy-$$-0""#,
                "copy-stage-name",
                SERVICE,
            ])
            .arg(&source)
            .arg(&scratch.0),
    );
    assert!(output.status.success(), "{output:?}");
    let mut entries = names(&scratch.0);
    assert!(entries.remove(&std::ffi::OsString::from("source")));
    assert_eq!(entries.len(), 1);
    let destination = scratch.0.join(entries.first().unwrap());
    assert_eq!(tree(&source), tree(&destination));
}

#[test]
fn interrupted_restore_keeps_the_verified_cut_and_permits_exact_retry() {
    let scratch = private_scratch();
    let source = scratch.0.join("original");
    let cut = scratch.0.join("cut");
    let restored = scratch.0.join("restored");
    fixture(&source, 3);
    fs::write(source.join(PAYLOAD), vec![0xa7; 512 << 10]).unwrap();
    let expected = tree(&source);
    let id = receipt(
        command("capture", &source).arg(&cut),
        "capture",
        3,
        &expected,
    );
    assert_eq!(tree(&cut), expected);

    // 128 shell blocks are at most 128 KiB. Only the cloned payload exceeds
    // that bound. The first restore is terminated by SIGXFSZ. In the second,
    // the kernel returns EFBIG so the process takes its normal error path.
    for (setup, expect_signal) in [("trap - XFSZ", true), ("trap '' XFSZ", false)] {
        let script = format!("set -e; ulimit -c 0; ulimit -f 128; {setup}; exec \"$@\"");
        let output = process::output(
            Command::new("/bin/sh")
                .env_clear()
                .env("LC_ALL", "C")
                .args([
                    "-c",
                    &script,
                    "team-copy-pressure",
                    SERVICE,
                    "team-copy",
                    "restore",
                ])
                .arg(&cut)
                .arg(&id)
                .arg(&restored),
            WAIT,
            LIMIT,
        )
        .unwrap();
        if expect_signal {
            assert_eq!(
                output.status.signal(),
                Some(Signal::XFSZ.as_raw_nonzero().get()),
                "{output:?}"
            );
        } else {
            assert!(
                output.status.code().is_some_and(|code| code != 0),
                "{output:?}"
            );
            assert!(
                String::from_utf8_lossy(&output.stderr).contains("File too large"),
                "{output:?}"
            );
        }
        assert!(output.stdout.is_empty(), "{output:?}");
        absent(&restored);
        assert_eq!(tree(&source), expected);
        assert_eq!(tree(&cut), expected);
    }

    assert_eq!(
        receipt(
            command("restore", &cut).arg(&id).arg(&restored),
            "restore",
            3,
            &expected
        ),
        id
    );
    assert_eq!(tree(&restored), expected);
    assert_eq!(tree(&cut), expected);
    assert_eq!(tree(&source), expected);
}

#[test]
fn aggregate_logical_limit_refuses_sparse_tree_before_copying() {
    let scratch = private_scratch();
    let source = scratch.0.join("original");
    let target = scratch.0.join("target");
    fixture(&source, 3);
    // Each file meets the single-file limit. Together with the required
    // nonempty marker, config, and indexes they exceed the aggregate limit.
    for slot in [1, 2] {
        let payload = source.join(format!("owner-{slot}/payload.v1.seg"));
        File::options()
            .write(true)
            .open(&payload)
            .unwrap()
            .set_len(32u64 << 30)
            .unwrap();
        assert_eq!(fs::metadata(payload).unwrap().blocks(), 0);
    }
    let output = process::output(
        Command::new("/bin/sh")
            .env_clear()
            .args([
                "-c",
                "set -e; ulimit -c 0; ulimit -t 1; exec \"$@\"",
                "team-copy-pressure",
                SERVICE,
                "team-copy",
                "capture",
            ])
            .arg(&source)
            .arg(&target),
        Duration::from_secs(2),
        LIMIT,
    )
    .unwrap();
    assert!(
        output.status.code().is_some_and(|code| code != 0),
        "{output:?}"
    );
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("tree exceeds 64 GiB logical"),
        "{output:?}"
    );
    assert!(output.stdout.is_empty(), "{output:?}");
    absent(&target);
    assert_eq!(fs::read_dir(&scratch.0).unwrap().count(), 1);
}
