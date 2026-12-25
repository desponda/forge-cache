use super::*;
use std::{fs, future::pending, os::unix::fs::PermissionsExt};

#[tokio::test(flavor = "current_thread")]
async fn expired_workload_reaps_every_child_and_removes_scratch() -> Result<()> {
    let mock_root = TestRoot::new()?;
    let mock = mock_root.path().join("mock-forge");
    // Each invocation records its own PID then execs a held direct child.
    // No network listeners, subprocess trees, or real storage are needed.
    fs::write(
        &mock,
        r#"#!/bin/sh
set -eu
case "$1" in
    scrub) name=scrub; port=0 ;;
    cluster) name=router; port=12348 ;;
    */owner-0) name=owner-0; port=12345 ;;
    */owner-1) name=owner-1; port=12346 ;;
    */owner-2) name=owner-2; port=12347 ;;
    *) exit 1 ;;
esac
printf '%s\n' "$$" > "$name.pid"
if [ "$port" != 0 ]; then
    printf '127.0.0.1:%s\n' "$port"
fi
exec /bin/sleep 60
"#,
    )?;
    fs::set_permissions(&mock, fs::Permissions::from_mode(0o700))?;

    let mut lab = Lab::new(mock, Instant::now() + Duration::from_secs(2))?;
    let root = lab.root.path().to_owned();
    let ports = [
        lab.start_owner(0, 0)?,
        lab.start_owner(1, 0)?,
        lab.start_owner(2, 0)?,
    ];
    lab.start_router(ports)?;
    let elapsed = timeout_at(lab.deadline.into(), async {
        let _ = lab.scrub(Mode::Serial, PAGE_ROWS, "start").await;
        pending::<()>().await;
    })
    .await;
    assert!(elapsed.is_err());

    let pids = ["owner-0", "owner-1", "owner-2", "router", "scrub"]
        .map(|name| fs::read_to_string(root.join(format!("{name}.pid"))));
    // The live owners and router have not been signalled yet. This probe
    // fails deterministically with start_until: even a zero-time poll
    // reports an expired workload deadline, instead of a running child.
    let probes = lab
        .nodes
        .each_mut()
        .map(|node| node.as_mut().expect("running service").wait(Duration::ZERO));
    let failure = finish::<()>(lab, Err("scrub workload deadline".into())).await;
    assert_eq!(failure.unwrap_err().to_string(), "scrub workload deadline");
    for probe in probes {
        assert_eq!(probe.unwrap_err().to_string(), "exit timed out");
    }
    assert!(!root.try_exists()?, "scratch survived cleanup");
    for pid in pids {
        let pid = pid?.trim().parse::<u32>()?;
        assert!(
            !Path::new("/proc").join(pid.to_string()).try_exists()?,
            "fixture child {pid} survived cleanup"
        );
    }
    Ok(())
}
