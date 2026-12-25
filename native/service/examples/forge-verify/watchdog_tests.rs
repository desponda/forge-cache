use super::*;
use rustix::process::kill_process;
use std::{fs::File, path::Path, thread, time::Instant};

const ROLE: &str = "FORGE_WATCHDOG_TEST_ROLE";
const CASE: &str = "FORGE_WATCHDOG_TEST_CASE";
const ROOT: &str = "FORGE_WATCHDOG_TEST_ROOT";
const WAIT: Duration = Duration::from_secs(10);

fn helper(role: &str, case: &str, root: &Path) -> Command {
    let mut command = Command::new(env::current_exe().unwrap());
    command
        .args(["--exact", "watchdog::tests::subprocess", "--nocapture"])
        .env(ROLE, role)
        .env(CASE, case)
        .env(ROOT, root)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    command
}

#[track_caller]
fn until(mut predicate: impl FnMut() -> bool) {
    let start = Instant::now();
    while !predicate() {
        assert!(start.elapsed() < WAIT, "fixture synchronization timed out");
        thread::sleep(POLL);
    }
}

#[test]
fn subprocess() {
    let Ok(role) = env::var(ROLE) else { return };
    let case = env::var(CASE).unwrap();
    let root = PathBuf::from(env::var_os(ROOT).unwrap());
    match role.as_str() {
        "supervisor" => {
            let limit = if case == "deadline" {
                Duration::from_secs(3)
            } else {
                WAIT
            };
            let result = supervise(&mut helper("worker", &case, &root), limit);
            match case.as_str() {
                "success" => assert!(result.unwrap().success()),
                "nonzero" => assert_eq!(result.unwrap().code(), Some(23)),
                "deadline" => assert_eq!(result.unwrap_err().kind(), io::ErrorKind::TimedOut),
                signal => {
                    let error = result.unwrap_err();
                    assert_eq!(error.kind(), io::ErrorKind::Interrupted);
                    let signal = signal.strip_prefix("capture-").unwrap_or(signal);
                    assert!(error.to_string().ends_with(signal), "{error}");
                }
            }
        }
        "worker" if case == "capture-SIGTERM" => {
            let command = helper("descendant", &case, &root);
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(operator::capture_maintenance_contender(
                    command,
                    Instant::now() + WAIT,
                ))
                .unwrap();
        }
        "worker" => {
            let mut descendant = helper("descendant", &case, &root).spawn().unwrap();
            until(|| root.join("ready").exists());
            match case.as_str() {
                // Deliberately leave a child with no verifier output handles.
                "success" => std::process::exit(0),
                "nonzero" => std::process::exit(23),
                _ => {
                    assert!(descendant.wait().unwrap().success());
                }
            }
        }
        "descendant" => {
            let active = File::open(root.join("active")).unwrap();
            let release = File::open(root.join("release")).unwrap();
            active.lock().unwrap();
            fs::write(root.join("ready"), []).unwrap();
            // The test owns this lock until it has checked cleanup. Releasing
            // it on failure lets the descendant leave without an external kill.
            release.lock().unwrap();
        }
        _ => panic!("unexpected fixture child role"),
    }
}

fn check(case: &str, signal: Option<Signal>) {
    let root = TestRoot::new().unwrap();
    let active = File::create(root.path().join("active")).unwrap();
    let release = File::create(root.path().join("release")).unwrap();
    release.lock().unwrap();
    let mut supervisor = helper("supervisor", case, root.path()).spawn().unwrap();
    until(|| root.path().join("ready").exists());
    if let Some(signal) = signal {
        assert!(
            active.try_lock().is_err(),
            "descendant exited before cancellation"
        );
        kill_process(Pid::from_child(&supervisor), signal).unwrap();
    }
    until(|| supervisor.try_wait().unwrap().is_some());
    assert!(
        supervisor.wait().unwrap().success(),
        "{case}: supervisor fixture failed"
    );
    until(|| active.try_lock().is_ok());
}

#[test]
fn interruption_cleans_up_the_worker_group() {
    check("SIGINT", Some(Signal::INT));
    check("SIGTERM", Some(Signal::TERM));
}

#[test]
fn interruption_cleans_up_a_captured_maintenance_contender() {
    check("capture-SIGTERM", Some(Signal::TERM));
}

#[test]
fn observed_worker_exits_still_clean_up_descendants() {
    check("nonzero", None);
    check("success", None);
}

#[test]
fn timeout_cleans_up_the_worker_group() {
    check("deadline", None);
}
