use super::*;
use std::os::unix::fs::symlink;

fn script(root: &Path, name: &str, body: &str) -> PathBuf {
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
        cold/*|extended/*.sources|leaf/admin.*|shared/admin.*|shared/shop.*)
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

const OWNER: &str = r#"
test "$#" -eq 2
test -d "$1"
test "$2" = 0
test -z "${FORGE_INVENTORY_PORT-}"
printf '127.0.0.1:18181\n'
exec sleep 60
"#;

#[test]
fn replays_all_phases_and_both_job_settings() {
    let temp = Scratch::new(&env::temp_dir()).unwrap();
    let owner = script(temp.path(), "owner", OWNER);
    let bazel = script(temp.path(), "bazel", BAZEL);
    for jobs in [1, 3] {
        let root = Scratch::new(temp.path()).unwrap();
        run_scenario(root.path(), &owner, &bazel, jobs).unwrap();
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
    let result = run_scenario(root.path(), &owner, &bazel, 3).unwrap_err();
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
    let root = Scratch::new(temp.path()).unwrap();
    let error = run_scenario(root.path(), &owner, &bazel, 3).unwrap_err();
    assert!(error.contains("expected Bazel 7.6.1"), "{error}");
    assert!(!root.path().join("owner-address.log").exists());
    let error = executable(&root.path().join("bazel-version.log")).unwrap_err();
    assert!(error.contains("is not an executable file"), "{error}");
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
    let error = wait_for_address(&mut child, &stdout, &stderr, timeout).unwrap_err();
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
        .finish(Duration::from_millis(500), &log, || Ok(()))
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
    let error = run_in(temp.path(), &owner, &bazel, 3).unwrap_err();
    assert!(
        error.contains("warm-latest") && error.contains("output bytes differ"),
        "{error}"
    );
    assert_eq!(fs::read_dir(temp.path()).unwrap().count(), 2);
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
