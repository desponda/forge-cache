use super::*;
use std::os::unix::fs::symlink;

fn script(root: &Path, name: &str, body: &str) -> PathBuf {
    let _guard = process::FIXTURE_EXEC.lock().unwrap();
    let path = root.join(name);
    fs::write(&path, format!("#!/bin/sh\nset -eu\n{body}\n")).unwrap();
    fs::set_permissions(&path, fs::Permissions::from_mode(0o700)).unwrap();
    path
}

// This simulator evaluates the fixture using the system tools from bundle.bzl.
// It independently selects the misses and records the arguments from each phase.
const BAZEL: &str = r#"
if [ "${1-}" = --version ]; then
    test -d "$HOME" && test -d "$TMPDIR"
    test -z "${FORGE_INVENTORY_PORT-}"
    printf 'bazel 7.6.1\n'
    exit 0
fi
index=0
serial=0
for arg; do
    case "$arg" in
        --output_base=*) base=${arg#*=};;
        --execution_log_json_file=*) json=${arg#*=};;
        --output_user_root=*) user=${arg#*=};;
        --output_groups=+source_index) index=1;;
        --remote_max_connections=1) serial=1;;
        --remote_cache=*) test "$arg" = --remote_cache=grpc://127.0.0.1:18181;;
        --jobs=*) jobs=${arg#*=};;
        --ignore_all_rc_files) ignore_rc=1;;
        --batch) batch=1;;
        --repository_disable_download) offline=1;;
        --noexperimental_remote_cache_async) sync=1;;
        --remote_download_outputs=all) output_all=1;;
    esac
done
test "$ignore_rc$batch$offline$sync$output_all" = 11111
test "$user" = "$(dirname "$base")/user"
case "$jobs" in
    1) test "$serial" = 1;;
    3) test "$serial" = 0;;
    *) exit 10;;
esac
test ! -e "$base"
test ! -e "$json"
phase=${base##*/}
printf '%s\n' "$phase" >> ../phases
case "$phase" in
    cold|warm) test "$index" = 0;;
    *) test "$index" = 1;;
esac
dir=bazel-out/test-fastbuild/bin
out="$base/execroot/bundle_fixture/$dir"
mkdir -p "$out"
ln -sfn "$out" bazel-bin
emit() {
    action=$1
    name=$2
    case "$phase/$name" in
        cold/*|extended/*.sources|leaf/admin.*|shared/admin.*|shared/shop.*|admin-edit/admin.*|fallback/admin.bundle)
            runner=linux-sandbox; hit=false;;
        *) runner='remote cache hit'; hit=true;;
    esac
    printf '{"mnemonic":"%s","listedOutputs":["%s/%s"],"runner":"%s","cacheHit":%s}\n' \
        "$action" "$dir" "$name" "$runner" "$hit" >> "$json"
}
for app in admin shop isolated; do
    if [ "$app" = isolated ]; then
        /bin/cat "$app.js" > "$out/$app.bundle"
    else
        /bin/cat shared.js "$app.js" > "$out/$app.bundle"
    fi
    emit BundleJS "$app.bundle"
    if [ "$index" = 1 ]; then
        printf '%s\n' "$(/usr/bin/wc -c < "$out/$app.bundle" | tr -d ' ')" > "$out/$app.sources"
        emit SourceIndex "$app.sources"
    fi
done
"#;

#[cfg(target_os = "linux")]
const RECOVERY_BAZEL: &str = r#"
upload_on=0
upload_off=0
compression_off=0
remote=0
for arg; do
    case "$arg" in
        --remote_upload_local_results) upload_on=$((upload_on + 1));;
        --noremote_upload_local_results) upload_off=$((upload_off + 1));;
        --noremote_cache_compression) compression_off=$((compression_off + 1));;
        --remote_cache=grpc://127.0.0.1:18181) remote=$((remote + 1));;
    esac
done
test "$compression_off$remote" = 11
case "$phase" in
    admin-edit) test "$upload_off" = 0 && test "$upload_on" -le 1 || exit 11;;
    *) test "$upload_off$upload_on" = 10 || exit 12;;
esac
case "$phase" in
    warned) printf 'WARNING: Remote Cache: upload failed after RPC deadline\n' >&2;;
esac
"#;

const OWNER: &str = r#"
test "$#" -eq 2
test -d "$1"
test "$2" = 0
test -z "${FORGE_INVENTORY_PORT-}"
printf '127.0.0.1:18181\n'
exec sleep 60
"#;

fn options(flags: &[&str]) -> Result<(u8, Mode)> {
    crate::parse_run_options(&flags.iter().copied().map(str::to_owned).collect::<Vec<_>>())
}

#[test]
fn run_options_accept_each_mode_and_either_flag_order() {
    assert_eq!(options(&[]), Ok((3, Mode::Standalone)));
    assert_eq!(options(&["--jobs=1"]), Ok((1, Mode::Standalone)));
    assert_eq!(options(&["--jobs=3"]), Ok((3, Mode::Standalone)));
    assert_eq!(options(&["--tree-outputs"]), Ok((1, Mode::TreeOutputs)));
    assert_eq!(options(&["--tree-shards"]), Ok((1, Mode::TreeShards)));
    assert_eq!(
        options(&["--tree-shards", "--jobs=3"]),
        Ok((3, Mode::TreeShards))
    );
    for (flag, mode) in [
        ("--cluster", Mode::Cluster),
        ("--rolling-restart", Mode::RollingRestart),
        ("--weighted-growth", Mode::WeightedGrowth),
        ("--live-growth", Mode::LiveGrowth),
        ("--live-recovery", Mode::LiveRecovery),
        ("--rebuild", Mode::Rebuild),
    ] {
        assert_eq!(options(&[flag]), Ok((3, mode)));
        for (jobs_flag, jobs) in [("--jobs=1", 1), ("--jobs=3", 3)] {
            assert_eq!(options(&[jobs_flag, flag]), Ok((jobs, mode)));
            assert_eq!(options(&[flag, jobs_flag]), Ok((jobs, mode)));
        }
    }
    for (flag, jobs) in [("--jobs=1", 1), ("--jobs=3", 3)] {
        assert_eq!(
            options(&[flag, "--tree-outputs"]),
            Ok((jobs, Mode::TreeOutputs))
        );
        assert_eq!(
            options(&["--tree-outputs", flag]),
            Ok((jobs, Mode::TreeOutputs))
        );
    }
}

#[test]
fn run_options_reject_duplicate_conflicting_and_unsupported_flags() {
    for flags in [
        &["--jobs=1", "--jobs=1"][..],
        &["--jobs=3", "--jobs=1"],
        &["--rebuild", "--rebuild"],
        &["--cluster", "--rolling-restart"],
        &["--weighted-growth", "--jobs=1", "--rebuild"],
        &["--tree-outputs", "--tree-outputs"],
        &["--tree-outputs", "--cluster"],
        &["--tree-outputs", "--tree-shards"],
        &["--tree-shards", "--tree-shards"],
        &["--jobs=2"],
        &["--jobs", "1"],
        &["--cluster=1"],
        &["--live-growth=1"],
        &["--unknown"],
        &["extra-path"],
    ] {
        assert!(options(flags).is_err(), "{flags:?}");
    }
}

#[test]
fn live_growth_is_exclusive_with_every_other_scenario() {
    for other in [
        "--cluster",
        "--rolling-restart",
        "--weighted-growth",
        "--live-growth",
        "--rebuild",
        "--tree-outputs",
        "--tree-shards",
    ] {
        for flags in [
            [other, "--jobs=3", "--live-growth"],
            ["--live-growth", "--jobs=1", other],
        ] {
            assert_eq!(
                options(&flags).unwrap_err(),
                "specify at most one replay mode"
            );
        }
    }
}

#[cfg(not(target_os = "linux"))]
#[test]
fn live_growth_requires_linux_before_resolving_binaries() {
    let absent = Path::new("missing-bazel-evidence-executable");
    let error = run(absent, absent, 3, Mode::LiveGrowth).unwrap_err();
    assert!(error.contains("require Linux"), "{error}");
}

#[test]
fn tree_commands_isolate_control_and_disable_writes_on_hit_phases() {
    let root = Scratch::new(&env::temp_dir()).unwrap();
    let bazel = script(
        root.path(),
        "bazel",
        "echo simulated tree build failure; exit 19",
    );
    crate::tree_fixture::fixture(root.path()).unwrap();
    let control = Replay::local(root.path(), &bazel, 1);
    let remote = Replay::new(root.path(), &bazel, "127.0.0.1:18181".parse().unwrap(), 1);
    for phase in ["control", "cold", "warm", "edit", "reopen"] {
        let replay = if phase == "control" {
            &control
        } else {
            &remote
        };
        let command = replay
            .build_command(phase, replay.tree_flags(phase))
            .unwrap();
        let args: Vec<_> = command
            .get_args()
            .map(|arg| arg.to_str().unwrap())
            .collect();
        assert!(args.contains(&"--remote_download_outputs=all"));
        assert!(args.contains(&"--noexperimental_remote_cache_async"));
        assert_eq!(args.last(), Some(&"//:all"));
        for flag in [
            "--remote_cache=grpc://127.0.0.1:18181",
            "--remote_max_connections=1",
            "--noremote_cache_compression",
        ] {
            assert_eq!(args.contains(&flag), phase != "control", "{phase}: {flag}");
        }
        assert_eq!(
            args.contains(&"--noremote_upload_local_results"),
            matches!(phase, "warm" | "reopen")
        );
        assert!(
            args.contains(&format!("--output_base={}/{phase}", root.path().display()).as_str())
        );
        assert!(
            args.contains(
                &format!(
                    "--execution_log_json_file={}/{phase}.json",
                    root.path().display()
                )
                .as_str()
            )
        );
    }
    let error = control
        .build_tree("control", || Ok(()))
        .err()
        .expect("tree build failure");
    assert!(
        error.contains("19") && error.contains("simulated tree build failure"),
        "{error}"
    );
    assert!(!root.path().join("cold.log").exists());
}

#[cfg(target_os = "linux")]
#[test]
fn recovery_build_allows_the_edit_to_upload_and_keeps_hit_phases_read_only() {
    let root = Scratch::new(&env::temp_dir()).unwrap();
    let bazel = script(root.path(), "bazel", &format!("{BAZEL}\n{RECOVERY_BAZEL}"));
    evidence::create_fixture(root.path()).unwrap();
    let replay = Replay::new(root.path(), &bazel, "127.0.0.1:18181".parse().unwrap(), 1);

    let baseline = replay.recovery_build("owner-down", &[], || Ok(())).unwrap();
    assert_eq!((baseline.hits, baseline.misses), (6, 0));
    replay
        .edit("admin", "// edited admin source is longer\n")
        .unwrap();
    let edited = replay
        .recovery_build("admin-edit", &["admin.bundle", "admin.sources"], || Ok(()))
        .unwrap();
    assert_eq!((edited.hits, edited.misses), (4, 2));
    for (name, artifact) in &baseline.artifacts {
        let changed = matches!(name.as_str(), "admin.bundle" | "admin.sources");
        assert_eq!(
            artifact.sha256 != edited.artifacts[name].sha256,
            changed,
            "{name}"
        );
    }

    for phase in ["edited-warm", "expanded", "reopened"] {
        let warm = replay.recovery_build(phase, &[], || Ok(())).unwrap();
        assert_eq!((warm.hits, warm.misses), (6, 0), "{phase}");
        for (name, artifact) in &edited.artifacts {
            assert_eq!(
                warm.artifacts[name].sha256, artifact.sha256,
                "{phase}: {name}"
            );
        }
    }
}

#[cfg(target_os = "linux")]
#[test]
fn recovery_build_rejects_remote_warnings_and_local_fallback_after_bazel_success() {
    let root = Scratch::new(&env::temp_dir()).unwrap();
    let bazel = script(root.path(), "bazel", &format!("{BAZEL}\n{RECOVERY_BAZEL}"));
    evidence::create_fixture(root.path()).unwrap();
    let replay = Replay::new(root.path(), &bazel, "127.0.0.1:18181".parse().unwrap(), 1);

    let warning = replay
        .recovery_build("warned", &[], || Ok(()))
        .err()
        .unwrap();
    assert!(
        warning.contains("warned")
            && warning.contains("Bazel reported a remote cache problem")
            && warning.contains("upload failed after RPC deadline"),
        "{warning}"
    );
    assert_eq!(
        evidence::verify(root.path(), "warned", true, &[])
            .unwrap()
            .hits,
        6
    );

    let fallback = replay
        .recovery_build("fallback", &[], || Ok(()))
        .err()
        .unwrap();
    assert!(
        fallback.contains("fallback")
            && fallback.contains("admin.bundle")
            && fallback.contains("remote cache hit"),
        "{fallback}"
    );
    let witnessed =
        evidence::verify(root.path(), "fallback", true, &["admin.bundle".into()]).unwrap();
    assert_eq!((witnessed.hits, witnessed.misses), (5, 1));
}

#[test]
fn replays_all_phases_and_both_job_settings() {
    let temp = Scratch::new(&env::temp_dir()).unwrap();
    let owner = script(temp.path(), "owner", OWNER);
    let bazel = script(temp.path(), "bazel", BAZEL);
    for jobs in [1, 3] {
        let root = Scratch::new(temp.path()).unwrap();
        run_scenario(root.path(), &owner, &bazel, jobs, Mode::Standalone).unwrap();
        assert_eq!(
            fs::read_to_string(root.path().join("phases")).unwrap(),
            "cold\nwarm\nextended\nextended-warm\nleaf\nshared\nwarm-latest\n"
        );
        let root_path = root.path().to_owned();
        root.remove().unwrap();
        assert!(!root_path.exists());
    }
}

#[test]
fn failure_reports_phase_and_diagnostic_and_skips_later_builds() {
    let temp = Scratch::new(&env::temp_dir()).unwrap();
    let owner = script(temp.path(), "owner", OWNER);
    let bazel = script(
        temp.path(),
        "bazel",
        r#"
if [ "$1" != --version ]; then
    printf 'simulated Bazel failure\n' >&2
    exit 19
fi
printf 'bazel 7.6.1\n'
"#,
    );
    let root = Scratch::new(temp.path()).unwrap();
    let result = run_scenario(root.path(), &owner, &bazel, 3, Mode::Standalone).unwrap_err();
    assert!(result.contains("cold Bazel build"), "{result}");
    assert!(result.contains("19"), "{result}");
    assert!(result.contains("simulated Bazel failure"), "{result}");
    assert!(!root.path().join("warm.log").exists());
}

#[test]
fn wrong_version_stops_before_owner_and_mode_requires_executable() {
    let temp = Scratch::new(&env::temp_dir()).unwrap();
    let owner = script(temp.path(), "owner", OWNER);
    let bazel = script(temp.path(), "bazel", "printf 'bazel 7.5.0\\n'");
    for mode in [
        Mode::Standalone,
        Mode::Cluster,
        Mode::RollingRestart,
        Mode::WeightedGrowth,
        Mode::LiveGrowth,
        Mode::LiveRecovery,
        Mode::Rebuild,
        Mode::TreeOutputs,
        Mode::TreeShards,
    ] {
        let root = Scratch::new(temp.path()).unwrap();
        let error = run_scenario(root.path(), &owner, &bazel, 3, mode).unwrap_err();
        assert!(error.contains("expected Bazel 7.6.1"), "{mode:?}: {error}");
        for path in ["store", "owner-address.log", "owner-0", "actions"] {
            assert!(!root.path().join(path).exists(), "{mode:?}: {path}");
        }
        let error = executable(&root.path().join("bazel-version.log")).unwrap_err();
        assert!(error.contains("is not an executable file"), "{error}");
    }
}

#[test]
fn invalid_addresses_and_reused_paths_are_refused() {
    assert_eq!(parse_address(b"127.0.0.1:65535\n").unwrap().port(), 65535);
    for raw in [
        &b"0.0.0.0:1\n"[..],
        b"127.0.0.2:1\n",
        b"127.0.0.1:0\n",
        b"127.0.0.1:8080",
        b"127.0.0.1:8080\nsecond line\n",
    ] {
        assert!(parse_address(raw).is_err(), "{raw:?}");
    }

    let temp = Scratch::new(&env::temp_dir()).unwrap();
    let path = temp.path().join("phase");
    symlink(temp.path().join("absent"), &path).unwrap();
    assert!(require_absent(&path).is_err());
}

#[test]
fn partial_startup_and_build_timeout_are_bounded() {
    let temp = Scratch::new(&env::temp_dir()).unwrap();
    let owner = script(temp.path(), "owner", "printf '127.0.0.1:'; exec sleep 60");
    let stdout = temp.path().join("address");
    let stderr = temp.path().join("errors");
    let mut child = Process::start(Command::new(owner), "owner", &stdout, Some(&stderr)).unwrap();
    let timeout = Duration::from_millis(150);
    let error = wait_for_address(&mut child, &stdout, timeout).unwrap_err();
    assert!(error.contains("startup timed out"), "{error}");
    child.stop().unwrap();
    assert!(child.poll().unwrap().is_some());

    let slow = script(
        temp.path(),
        "slow-bazel",
        "printf 'slow build\\n'; (: > started; sleep 1; : > survived) & wait",
    );
    let log = temp.path().join("build.log");
    let mut command = Command::new(slow);
    command.current_dir(temp.path());
    let mut build = Process::start(command, "slow build", &log, None).unwrap();
    let error = build
        .finish(Duration::from_millis(500), || Ok(()))
        .unwrap_err();
    assert!(error.contains("timed out"), "{error}");
    assert!(error.contains("slow build"), "{error}");
    assert!(build.poll().unwrap().is_some());
    assert!(temp.path().join("started").exists());
    std::thread::sleep(Duration::from_millis(1050));
    assert!(!temp.path().join("survived").exists());
}

#[test]
fn stale_latest_bytes_fail_and_the_run_removes_its_scratch() {
    let temp = Scratch::new(&env::temp_dir()).unwrap();
    let owner = script(temp.path(), "owner", OWNER);
    let corrupt = r#"
if [ "$phase" = warm-latest ]; then
    printf 'stale bundle\n' > "$out/admin.bundle"
fi
"#;
    let bazel = script(temp.path(), "bazel", &format!("{BAZEL}\n{corrupt}"));
    let error = run_in(temp.path(), &owner, &bazel, 3, Mode::Standalone).unwrap_err();
    assert!(
        error.contains("warm-latest") && error.contains("output bytes differ"),
        "{error}"
    );
    assert_eq!(fs::read_dir(temp.path()).unwrap().count(), 2);
}

#[test]
fn recovery_success_line_requires_both_the_scenario_and_cleanup() {
    let mut output = Vec::new();
    for (scenario, cleanup, expected) in [
        (
            Ok(()),
            Err("scratch cleanup failed".into()),
            "scratch cleanup failed",
        ),
        (Err("scenario failed".into()), Ok(()), "scenario failed"),
        (
            Err("scenario failed".into()),
            Err("scratch cleanup failed".into()),
            "scenario failed; scratch cleanup failed",
        ),
    ] {
        assert_eq!(
            finish_run(Mode::LiveRecovery, scenario, cleanup, &mut output).unwrap_err(),
            expected
        );
        assert!(output.is_empty());
    }
    finish_run(Mode::Standalone, Ok(()), Ok(()), &mut output).unwrap();
    assert!(output.is_empty());
    finish_run(Mode::LiveRecovery, Ok(()), Ok(()), &mut output).unwrap();
    assert_eq!(
        output,
        b"Verified the build and all 24 assigned copies on one Linux host.\n"
    );
}

#[test]
fn cleanup_recovers_read_only_directories_without_following_symlinks() {
    let outside = Scratch::new(&env::temp_dir()).unwrap();
    let sentinel = outside.path().join("sentinel");
    fs::write(&sentinel, "untouched").unwrap();

    let scratch = Scratch::new(&env::temp_dir()).unwrap();
    let path = scratch.path().to_owned();
    let locked = path.join("locked");
    fs::create_dir(&locked).unwrap();
    fs::write(locked.join("read-only"), "sandbox file").unwrap();
    symlink(outside.path(), locked.join("outside")).unwrap();
    fs::set_permissions(&locked, fs::Permissions::from_mode(0o500)).unwrap();

    scratch.remove().unwrap();
    assert!(!path.exists());
    assert_eq!(fs::read_to_string(sentinel).unwrap(), "untouched");
}

#[test]
fn version_stdout_is_independent_of_stderr() {
    let temp = Scratch::new(&env::temp_dir()).unwrap();
    let owner = script(temp.path(), "owner", OWNER);
    let bazel = script(
        temp.path(),
        "bazel with spaces",
        &BAZEL.replace(
            "printf 'bazel 7.6.1",
            "printf 'startup diagnostic\\n' >&2\n    printf 'bazel 7.6.1",
        ),
    );
    let parent = temp.path().join("scratch parent with spaces");
    fs::create_dir(&parent).unwrap();
    let root = Scratch::new(&parent).unwrap();
    run_scenario(root.path(), &owner, &bazel, 1, Mode::Standalone).unwrap();
}

#[test]
fn cleanup_refuses_a_replaced_scratch_root() {
    let parent = Scratch::new(&env::temp_dir()).unwrap();
    let scratch = Scratch::new(parent.path()).unwrap();
    let path = scratch.path().to_owned();
    fs::rename(&path, parent.path().join("original")).unwrap();
    fs::create_dir(&path).unwrap();
    fs::write(path.join("sentinel"), "untouched").unwrap();

    let error = scratch.remove().unwrap_err();
    assert!(error.contains("scratch directory was replaced"), "{error}");
    assert_eq!(
        fs::read_to_string(path.join("sentinel")).unwrap(),
        "untouched"
    );
}

#[test]
fn launchers_are_refused_and_cached_standalone_paths_can_contain_spaces() {
    let root = Scratch::new(&env::temp_dir()).unwrap();
    let launcher = script(root.path(), "launcher", "exit 99");
    assert!(
        standalone_bazel(&launcher)
            .unwrap_err()
            .contains("standalone")
    );

    let bazelisk = root.path().join("bazelisk-linux-arm64");
    fs::copy("/bin/sh", &bazelisk).unwrap();
    let alias = root.path().join("bazel");
    symlink(&bazelisk, &alias).unwrap();
    assert!(standalone_bazel(&alias).unwrap_err().contains("standalone"));

    let cache = root.path().join("bazelisk/downloads/with spaces");
    fs::create_dir_all(&cache).unwrap();
    let standalone = cache.join("bazel-7.6.1");
    fs::copy("/bin/sh", &standalone).unwrap();
    fs::remove_file(&alias).unwrap();
    symlink(&standalone, &alias).unwrap();
    assert_eq!(standalone_bazel(&alias).unwrap(), standalone);
}

#[test]
fn stdout_and_stderr_have_independent_hard_capture_limits() {
    let root = Scratch::new(&env::temp_dir()).unwrap();
    let program = script(
        root.path(),
        "noisy",
        r#"
printf 'bounded stdout\n'
exec dd if=/dev/zero bs=1024 count=2048 >&2
"#,
    );
    let stdout = root.path().join("stdout");
    let stderr = root.path().join("stderr");
    let mut process =
        Process::start(Command::new(program), "noisy", &stdout, Some(&stderr)).unwrap();
    let error = process
        .finish(Duration::from_secs(5), || Ok(()))
        .unwrap_err();
    assert!(
        error.contains("capture exceeded 1048576 bytes"),
        "{error:.200}"
    );
    assert_eq!(fs::metadata(&stderr).unwrap().len(), 1024 * 1024);
    assert_eq!(fs::read_to_string(&stdout).unwrap(), "bounded stdout\n");
    assert!(process.poll().unwrap().is_some());
}

#[test]
fn deadline_kills_a_descendant_after_its_leader_exits() {
    let root = Scratch::new(&env::temp_dir()).unwrap();
    let program = script(
        root.path(),
        "orphan",
        "(printf 'descendant online\\n'; sleep 1; : > survivor) & exit 0",
    );
    let mut command = Command::new(program);
    command.current_dir(root.path());
    let log = root.path().join("log");
    let mut process = Process::start(command, "orphan", &log, None).unwrap();
    let error = process
        .finish(Duration::from_millis(500), || Ok(()))
        .unwrap_err();
    assert!(error.contains("timed out"), "{error}");
    assert!(error.contains("descendant online"), "{error}");
    assert!(process.poll().unwrap().unwrap().success());
    std::thread::sleep(Duration::from_millis(1050));
    assert!(!root.path().join("survivor").exists());
}
