use super::*;

const DOCKER: &str = "FROM rust:local AS build\n\
    WORKDIR /build\n\
    COPY native/ native/\n\
    COPY proto/ proto/\n\
    RUN cargo build\n\
    FROM debian:local\n\
    COPY --from=build /forge-service /usr/local/bin/forge-service\n";
const IGNORE: &str = "**\n\
    !native/Cargo.toml\n\
    !native/src/lib.rs\n\
    !native/src/segment.rs\n\
    !native/src/segment/*.rs\n\
    !native/service/Cargo.toml\n\
    !native/service/Cargo.lock\n\
    !native/service/build.rs\n\
    !native/service/src/*.rs\n\
    !native/service/src/**/*.rs\n\
    !native/service/src/economics/report.css\n\
    !native/service/src/frontend/cluster/dashboard/dashboard.css\n\
    !native/service/protocol/*.proto\n\
    !native/service/ui/index.html\n\
    !native/service/ui/app.js\n\
    !native/service/ui/app.css\n\
    !proto/**\n";

fn fixture() -> (Scratch, BTreeSet<&'static str>, BTreeSet<&'static str>) {
    let expected = BTreeSet::from([
        "native/Cargo.toml",
        "native/src/lib.rs",
        "native/src/segment.rs",
        "native/src/segment/stream.rs",
        "native/service/Cargo.toml",
        "native/service/Cargo.lock",
        "native/service/build.rs",
        "native/service/src/lib.rs",
        "native/service/src/main.rs",
        "native/service/src/nested/file with spaces.rs",
        "native/service/protocol/action_records.proto",
        "native/service/protocol/migration.proto",
        "native/service/ui/index.html",
        "native/service/ui/app.js",
        "native/service/ui/app.css",
        "native/service/src/economics/report.css",
        "native/service/src/frontend/cluster/dashboard/dashboard.css",
        "proto/build/bazel/remote/execution/v2/remote_execution.proto",
        "proto/google/bytestream/bytestream.proto",
        "proto/google/rpc/status.proto",
    ]);
    let mut tracked = expected.clone();
    tracked.insert("native/service/ignored.tmp");
    let directory = Scratch::new().unwrap();
    for path in tracked.iter().copied().chain([
        "proto/untracked.proto",
        "native/service/src/economics/neighbor.css",
    ]) {
        let destination = directory.0.join(path);
        fs::create_dir_all(destination.parent().unwrap()).unwrap();
        fs::write(destination, format!("{path}\n")).unwrap();
    }
    (directory, tracked, expected)
}

#[test]
fn copies_only_tracked_allowlisted_inputs_with_exact_contents() {
    let (checkout, tracked, expected) = fixture();
    let destination = Scratch::new().unwrap();
    let timestamp = std::time::UNIX_EPOCH + Duration::from_secs(1_000_000);
    let input = "native/service/ui/app.js";
    File::options()
        .write(true)
        .open(checkout.0.join(input))
        .unwrap()
        .set_times(FileTimes::new().set_modified(timestamp))
        .unwrap();
    let rules = parse_rules(IGNORE).unwrap();
    check_required(&tracked, &rules).unwrap();
    check_copy_layout(DOCKER).unwrap();
    let neighbor = "native/service/src/economics/neighbor.css";
    assert!(!included(neighbor, &rules));
    let count = reconstruct(&checkout.0, &destination.0, &tracked, &rules).unwrap();
    assert_eq!(count, expected.len());
    for path in expected {
        assert_eq!(
            fs::read_to_string(destination.0.join(path)).unwrap(),
            format!("{path}\n")
        );
    }
    assert!(!destination.0.join("proto/untracked.proto").exists());
    assert!(!destination.0.join(neighbor).exists());
    assert!(!destination.0.join("native/service/ignored.tmp").exists());
    assert_eq!(
        fs::metadata(destination.0.join(input))
            .unwrap()
            .modified()
            .unwrap(),
        timestamp,
    );
}

#[test]
fn missing_paths_fail_even_when_present_in_checkout() {
    let (_checkout, tracked, _) = fixture();
    let rules = parse_rules(IGNORE).unwrap();
    for missing in [
        "native/service/Cargo.toml",
        "native/service/src/main.rs",
        "native/service/ui/app.js",
        "native/service/src/economics/report.css",
        "native/service/src/frontend/cluster/dashboard/dashboard.css",
        "native/service/protocol/action_records.proto",
        "native/service/protocol/migration.proto",
        "proto/google/bytestream/bytestream.proto",
    ] {
        let mut tracked = tracked.clone();
        tracked.remove(missing);
        assert_eq!(
            check_required(&tracked, &rules).unwrap_err(),
            format!("missing required tracked build inputs:\n  {missing}")
        );
    }
}

#[test]
fn excluded_required_inputs_are_reported() {
    let (_checkout, tracked, _) = fixture();
    let rules = parse_rules(&format!(
        "{IGNORE}\nnative/service/src/economics/report.css\nnative/service/src/nested/\nnative/src/segment/\nproto/google/rpc/"
    ))
    .unwrap();
    let error = check_required(&tracked, &rules).unwrap_err();
    assert_eq!(
        error,
        "excluded required Docker build inputs:\n  native/service/src/economics/report.css\n  native/service/src/nested/file with spaces.rs\n  native/src/segment/stream.rs\n  proto/google/rpc/status.proto"
    );
}

#[test]
fn matching_is_anchored_and_the_last_path_or_ancestor_rule_wins() {
    let rules = parse_rules("**\r\n!proto/\r\nproto/x?\r\n!proto/x1/reinclude\r\n").unwrap();
    for (path, expected) in [
        ("proto/simple.proto", true),
        ("proto/x1/a.proto", false),
        ("proto/x1/reinclude/a.proto", true),
        ("proto/xé/a.proto", false),
        ("native/a.proto", false),
    ] {
        assert_eq!(included(path, &rules), expected, "{path}");
    }

    let rules = parse_rules("**\n!native/**/*.rs").unwrap();
    assert!(included("native/a/b/entry.rs", &rules));
    assert!(included("native/entry.rs", &rules));
    assert!(!included("native/dir/entry.rs.tmp", &rules));

    for invalid in ["proto/[a-z]", "proto/{x,y}", "proto/\\x", "!/"] {
        assert!(parse_rules(invalid).is_err(), "{invalid}");
    }
}

#[test]
fn directory_globstar_excludes_top_level_and_nested_inputs() {
    let rules = parse_rules(&format!("{IGNORE}\nnative/service/src/**/main.rs\n")).unwrap();
    let mut tracked = BTreeSet::from(REQUIRED_FILES);
    tracked.insert("native/service/src/nested/deep/main.rs");
    tracked.insert("native/service/src/not-main.rs");
    tracked.insert("native/service/src/nested/main.rs.keep.rs");
    assert_eq!(
        check_required(&tracked, &rules).unwrap_err(),
        "excluded required Docker build inputs:\n  native/service/src/main.rs\n  native/service/src/nested/deep/main.rs"
    );
}

#[test]
fn accepts_reviewed_copy_layout_with_quoting_and_continuation() {
    check_copy_layout(&DOCKER.replace(
        "COPY proto/ proto/",
        "copy 'proto/' \\\n# comment\nproto/ # comment",
    ))
    .unwrap();
}

#[test]
fn accepts_carriage_return_control_files() {
    let ignore = format!("{IGNORE}\nproto/google/bytestream/\n").replace('\n', "\r");
    let rules = parse_rules(&ignore).unwrap();
    assert!(!included(
        "proto/google/bytestream/bytestream.proto",
        &rules
    ));
    assert!(included("proto/google/rpc/status.proto", &rules));
    check_copy_layout(&DOCKER.replace('\n', "\r")).unwrap();
}

#[test]
fn rejects_copy_layout_changes_and_malformed_instructions() {
    for (file, expected) in [
        (
            DOCKER.replace("COPY proto/ proto/", "COPY proto/*.proto proto/"),
            "context COPY layout changed",
        ),
        (
            DOCKER.replace("COPY proto/ proto/", "ADD proto/ proto/"),
            "ADD is unsupported",
        ),
        (
            DOCKER.replace("COPY proto/ proto/", "COPY --chown=0 proto/ proto/"),
            "unsupported COPY syntax",
        ),
        (
            DOCKER.replace(
                "COPY --from=build /forge-service /usr/local/bin/forge-service",
                "",
            ),
            "stage COPY layout changed",
        ),
        (
            format!("{DOCKER}RUN echo 'unterminated"),
            "invalid Dockerfile instruction",
        ),
        (format!("{DOCKER}RUN echo \\"), "incomplete continuation"),
    ] {
        assert!(
            check_copy_layout(&file).unwrap_err().contains(expected),
            "{file}"
        );
    }
}

#[test]
fn rejects_copies_outside_their_reviewed_stages_or_after_the_build() {
    let reversed = DOCKER.replace(
        "COPY proto/ proto/\nRUN cargo build",
        "RUN cargo build\nCOPY proto/ proto/",
    );
    let runtime_proto = DOCKER.replace(
        "COPY proto/ proto/\nRUN cargo build\nFROM debian:local",
        "RUN cargo build\nFROM debian:local\nCOPY proto/ proto/",
    );
    let early_stage_copy = DOCKER.replace(
        "FROM debian:local\nCOPY --from=build /forge-service /usr/local/bin/forge-service",
        "COPY --from=build /forge-service /usr/local/bin/forge-service\nFROM debian:local",
    );
    let extra_stage = format!("{DOCKER}FROM debian:another\n");
    let different_build_stage = DOCKER.replace("AS build", "AS different");
    for file in [
        reversed,
        runtime_proto,
        early_stage_copy,
        extra_stage,
        different_build_stage,
    ] {
        assert!(check_copy_layout(&file).is_err(), "{file}");
    }
}

#[test]
fn rejects_unsafe_non_regular_and_oversized_inputs() {
    let (checkout, _, _) = fixture();
    let destination = Scratch::new().unwrap();
    let copy = |path, remaining| {
        copy_input(
            &checkout.0,
            &destination.0,
            path,
            "proto/",
            "proto/",
            remaining,
        )
    };
    assert!(
        copy("proto/../leak", COPY_LIMIT)
            .unwrap_err()
            .to_string()
            .contains("unsafe tracked path")
    );
    assert!(
        copy("proto/google/rpc", COPY_LIMIT)
            .unwrap_err()
            .to_string()
            .contains("not a regular file")
    );
    assert!(
        copy("proto/google/rpc/status.proto", 1)
            .unwrap_err()
            .to_string()
            .contains("copy limit")
    );
    assert!(!destination.0.join("proto").exists());
}

#[cfg(unix)]
#[test]
fn rejects_symlinked_files_and_ancestors() {
    let (checkout, tracked, _) = fixture();
    let rules = parse_rules(IGNORE).unwrap();
    let destination = Scratch::new().unwrap();
    let file = checkout.0.join("proto/google/rpc/status.proto");
    let real_file = checkout.0.join("proto/google/bytestream/bytestream.proto");
    fs::remove_file(&file).unwrap();
    std::os::unix::fs::symlink(&real_file, &file).unwrap();
    assert!(
        reconstruct(&checkout.0, &destination.0, &tracked, &rules)
            .unwrap_err()
            .contains("symlink")
    );
    let ancestor = file.parent().unwrap();
    fs::remove_dir_all(ancestor).unwrap();
    std::os::unix::fs::symlink(real_file.parent().unwrap(), ancestor).unwrap();
    let fresh_destination = Scratch::new().unwrap();
    assert!(
        reconstruct(&checkout.0, &fresh_destination.0, &tracked, &rules)
            .unwrap_err()
            .contains("symlink")
    );
}

#[test]
fn linux_host_needs_no_target_lookup_and_cross_targets_must_be_installed() {
    let linux = "aarch64-unknown-linux-gnu";
    let mac = "aarch64-apple-darwin";
    let resolve = |requested, host: &str, installed: &str| {
        select_target(requested, |program, args| match (program, args) {
            ("rustc", ["-vV"]) => Ok(format!("rustc 1.99.0\nhost: {host}\n")),
            ("rustup", ["target", "list", "--installed"]) => Ok(installed.into()),
            _ => panic!("unexpected command {program} {args:?}"),
        })
    };
    assert_eq!(
        select_target(None, |program, _| {
            assert_eq!(program, "rustc");
            Ok(format!("host: {linux}\n"))
        })
        .unwrap(),
        (linux.into(), false)
    );
    assert_eq!(
        resolve(None, mac, &format!("{mac}\r\n{linux}\r\n")).unwrap(),
        (linux.into(), true)
    );
    assert_eq!(
        resolve(Some(linux), mac, linux).unwrap(),
        (linux.into(), true)
    );
    assert!(
        resolve(Some(linux), mac, mac)
            .unwrap_err()
            .contains("not installed locally")
    );
    assert!(resolve(None, mac, mac).unwrap_err().contains("host target"));
    assert!(
        resolve(None, "", mac)
            .unwrap_err()
            .contains("did not report the host target")
    );
}

#[test]
fn scratch_cleanup_preserves_original_failures() {
    let scratch = Scratch::new().unwrap();
    let directory = scratch.0.clone();
    fs::write(directory.join("partial"), b"bytes").unwrap();
    assert_eq!(
        scratch.finish::<()>(Err("interrupted".into())).unwrap_err(),
        "interrupted"
    );
    assert!(!directory.exists());
}

#[cfg(unix)]
#[test]
fn child_commands_enforce_timeout_and_capture_limit() {
    let timeout = run(
        Command::new("sh").args(["-c", "sleep 30 & wait"]),
        Duration::from_millis(100),
    );
    assert!(timeout.unwrap_err().contains("command exceeded 100ms"));
    let too_much = run(
        Command::new("head").args(["-c", "17825792", "/dev/zero"]),
        Duration::from_secs(5),
    );
    assert!(too_much.unwrap_err().contains("16 MiB output limit"));
}
