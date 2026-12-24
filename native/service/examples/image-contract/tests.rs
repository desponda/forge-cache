use std::{
    ffi::OsString,
    sync::{
        Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use super::{DEFAULT_STOP_TIMEOUT, Timeouts, check_runtime, inspect_local_image};
use crate::docker::{Docker, DockerCli, Output};

const IMAGE_ID: &str = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const CONTAINER_ID: &str = "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc";

struct FakeDocker {
    calls: Mutex<Vec<(Vec<String>, Duration)>>,
    owner: Mutex<String>,
    volume_inspects: AtomicUsize,
    relabel: bool,
    readonly: bool,
    context: &'static str,
    network: &'static str,
    image: String,
    probe_error: &'static str,
    corrupt_marker: bool,
    fail_create: bool,
    create_output: &'static str,
    pending_owned: bool,
    fail_container_remove: bool,
    fail_volume_remove: bool,
    timeout_ready: bool,
    marker: Mutex<String>,
    stopped: Mutex<bool>,
}

impl FakeDocker {
    fn good() -> Self {
        Self {
            calls: Mutex::new(Vec::new()),
            owner: Mutex::new(String::new()),
            volume_inspects: AtomicUsize::new(0),
            relabel: false,
            readonly: true,
            context: "unix:///tmp/docker.sock",
            network: "none",
            image: format!(
                r#"[{{"Id":"{IMAGE_ID}","Config":{{"Cmd":["forge-service","/data","9092"],"User":"1000:1000"}}}}]"#
            ),
            probe_error: "touch: Read-only file system",
            corrupt_marker: false,
            fail_create: false,
            create_output: CONTAINER_ID,
            pending_owned: true,
            fail_container_remove: false,
            fail_volume_remove: false,
            timeout_ready: false,
            marker: Mutex::new(String::new()),
            stopped: Mutex::new(false),
        }
    }

    fn events(&self) -> Vec<Vec<String>> {
        self.calls
            .lock()
            .unwrap()
            .iter()
            .map(|(args, _)| args.clone())
            .collect()
    }

    fn output(
        status: i32,
        stdout: impl Into<String>,
        stderr: impl Into<String>,
    ) -> Result<Output, String> {
        Ok(Output {
            status,
            stdout: stdout.into(),
            stderr: stderr.into(),
        })
    }
}

impl Docker for FakeDocker {
    fn invoke(&self, args: &[String], timeout: Duration) -> Result<Output, String> {
        self.calls.lock().unwrap().push((args.to_vec(), timeout));
        let first = args.first().map(String::as_str).unwrap_or("");
        match args
            .iter()
            .map(String::as_str)
            .collect::<Vec<_>>()
            .as_slice()
        {
            ["context", "show"] => Self::output(0, "default", ""),
            ["context", "inspect", "default"] => Self::output(
                0,
                format!(
                    r#"[{{"Endpoints":{{"docker":{{"Host":"{}"}}}}}}]"#,
                    self.context
                ),
                "",
            ),
            ["image", "inspect", _] => Self::output(0, &self.image, ""),
            ["volume", "create", ..] => {
                if let Some(label) = args
                    .iter()
                    .find(|arg| arg.starts_with(&format!("{}=", super::VOLUME_LABEL)))
                {
                    *self.owner.lock().unwrap() = label.split_once('=').unwrap().1.to_owned();
                }
                Self::output(0, args.last().unwrap(), "")
            }
            ["volume", "inspect", _] => {
                let count = self.volume_inspects.fetch_add(1, Ordering::SeqCst);
                let owner = if self.relabel && count > 0 {
                    "changed".to_owned()
                } else {
                    self.owner.lock().unwrap().clone()
                };
                Self::output(
                    0,
                    format!(
                        r#"[{{"Labels":{{"{}":"{}"}}}}]"#,
                        super::VOLUME_LABEL,
                        owner
                    ),
                    "",
                )
            }
            ["volume", "rm", _] if self.fail_volume_remove => {
                Self::output(1, "", "simulated volume removal failure")
            }
            ["rm", "--force", _] if self.fail_container_remove => {
                Err("simulated container removal timeout".into())
            }
            ["volume", "rm", _]
            | ["rm", "--force", _]
            | ["start", _]
            | ["restart", ..]
            | ["stop", ..] => {
                if first == "stop" {
                    *self.stopped.lock().unwrap() = true;
                }
                Self::output(0, "", "")
            }
            ["create", ..] => {
                if self.fail_create {
                    Err("simulated Docker timeout".into())
                } else {
                    Self::output(0, self.create_output, "")
                }
            }
            ["inspect", id] if *id == CONTAINER_ID || id.starts_with("forge-image-smoke-") => {
                let running = !*self.stopped.lock().unwrap();
                let state = format!(r#"{{"Running":{running},"OOMKilled":false,"ExitCode":0}}"#);
                let owner = self.owner.lock().unwrap();
                let label = if *id == CONTAINER_ID || self.pending_owned {
                    owner.as_str()
                } else {
                    "unrelated"
                };
                Self::output(
                    0,
                    format!(
                        r#"[{{"Id":"{CONTAINER_ID}","Config":{{"Labels":{{"{}":"{}"}}}},"HostConfig":{{"ReadonlyRootfs":{},"NetworkMode":"{}"}},"State":{state}}}]"#,
                        super::VOLUME_LABEL,
                        label,
                        self.readonly,
                        self.network
                    ),
                    "",
                )
            }
            ["exec", id, "forge-service", "check"] if *id == CONTAINER_ID => {
                if self.timeout_ready {
                    Err("docker exec exceeded 0.001s".into())
                } else {
                    Self::output(0, "", "")
                }
            }
            ["exec", id, "id", "-u"] if *id == CONTAINER_ID => Self::output(0, "1000", ""),
            ["exec", "--user", "0", id, "sh", "-c", _] if *id == CONTAINER_ID => {
                Self::output(1, "", self.probe_error)
            }
            ["exec", id, "sh", "-c", _, "sh", marker] if *id == CONTAINER_ID => {
                *self.marker.lock().unwrap() = marker.to_string();
                Self::output(0, "", "")
            }
            ["exec", id, "cat", "/data/.forge-image-smoke"] if *id == CONTAINER_ID => {
                let marker = self.marker.lock().unwrap().clone();
                Self::output(
                    0,
                    if self.corrupt_marker {
                        format!("{marker}-wrong")
                    } else {
                        marker
                    },
                    "",
                )
            }
            _ => Self::output(125, "", format!("unexpected mocked command: {args:?}")),
        }
    }
}

fn timeouts() -> Timeouts {
    Timeouts {
        startup: Duration::from_secs(20),
        stop: Duration::from_secs(DEFAULT_STOP_TIMEOUT),
    }
}
#[test]
fn accepts_local_supported_service_image_and_returns_pinned_id() {
    let fake = FakeDocker::good();
    let found = inspect_local_image(&fake, "cache:local").unwrap();
    assert_eq!(found.id, IMAGE_ID);
    assert_eq!(found.user, "1000:1000");
}

#[test]
fn refuses_wrapped_wrong_command_or_unavailable_image() {
    for image_json in [
        format!(
            r#"[{{"Id":"{IMAGE_ID}","Config":{{"Entrypoint":["sh"],"Cmd":["forge-service","/data","9092"],"User":"1000"}}}}]"#
        ),
        format!(r#"[{{"Id":"{IMAGE_ID}","Config":{{"Cmd":["sh"],"User":"1000"}}}}]"#),
    ] {
        let mut fake = FakeDocker::good();
        fake.image = image_json;
        assert!(
            inspect_local_image(&fake, "cache:local")
                .unwrap_err()
                .contains("does not match")
        );
    }
    let mut unavailable = FakeDocker::good();
    unavailable.image = "not-json".into();
    assert!(inspect_local_image(&unavailable, "missing:local").is_err());
    let mut unpinned = FakeDocker::good();
    unpinned.image =
        r#"[{"Id":"short","Config":{"Cmd":["forge-service","/data","9092"],"User":"1000"}}]"#
            .into();
    assert!(
        inspect_local_image(&unpinned, "unpinned:local")
            .unwrap_err()
            .contains("immutable ID")
    );
    let mut malformed = FakeDocker::good();
    malformed.image = format!(
        r#"[{{"Id":"{IMAGE_ID}","Config":{{"Cmd":["forge-service","/data","9092",false],"User":"1000"}}}}]"#
    );
    assert!(
        inspect_local_image(&malformed, "malformed:local")
            .unwrap_err()
            .contains("does not match")
    );
    let mut empty_entrypoint = FakeDocker::good();
    empty_entrypoint.image = format!(
        r#"[{{"Id":"{IMAGE_ID}","Config":{{"Entrypoint":"","Cmd":["forge-service","/data","9092"],"User":"1000"}}}}]"#
    );
    assert!(inspect_local_image(&empty_entrypoint, "empty-entrypoint:local").is_ok());
}

#[test]
fn complete_runtime_checks_pinned_container_and_owned_cleanup() {
    let fake = FakeDocker::good();
    check_runtime(&fake, "cache:local", timeouts()).unwrap();
    let calls = fake.events();
    let create = calls
        .iter()
        .find(|args| args.first().is_some_and(|arg| arg == "create"))
        .unwrap();
    assert!(
        create.contains(&IMAGE_ID.to_owned()),
        "create must use the immutable image ID: {create:?}"
    );
    for command in ["start", "restart", "stop", "inspect", "exec", "rm"] {
        for call in calls
            .iter()
            .filter(|args| args.first().is_some_and(|arg| arg == command))
        {
            if command == "inspect"
                && call
                    .get(1)
                    .is_some_and(|id| id.starts_with("forge-image-smoke-"))
            {
                continue;
            }
            assert!(
                call.iter().any(|arg| arg == CONTAINER_ID),
                "{command} did not use immutable container ID: {call:?}"
            );
        }
    }
    assert!(calls.iter().any(|args| args.starts_with(&[
        "stop".into(),
        "--time".into(),
        DEFAULT_STOP_TIMEOUT.to_string()
    ])));
    assert!(calls.iter().any(|args| args.starts_with(&[
        "rm".into(),
        "--force".into(),
        CONTAINER_ID.into()
    ])));
    assert_eq!(
        calls
            .iter()
            .filter(|args| args.starts_with(&["volume".into(), "inspect".into()]))
            .count(),
        2
    );
    assert!(
        calls
            .iter()
            .any(|args| args.starts_with(&["volume".into(), "rm".into()]))
    );
}

#[test]
fn wrong_network_and_rootfs_configuration_fail_and_remove_owned_resources() {
    let mut network = FakeDocker::good();
    network.network = "bridge";
    assert!(
        check_runtime(&network, "cache:local", timeouts())
            .unwrap_err()
            .contains("network mode none")
    );
    assert!(network.events().iter().any(|args| args.starts_with(&[
        "rm".into(),
        "--force".into(),
        CONTAINER_ID.into()
    ])));
    assert!(
        network
            .events()
            .iter()
            .any(|args| args.starts_with(&["volume".into(), "rm".into()]))
    );

    let mut writable = FakeDocker::good();
    writable.readonly = false;
    assert!(
        check_runtime(&writable, "cache:local", timeouts())
            .unwrap_err()
            .contains("read-only root filesystem")
    );
    assert!(writable.events().iter().any(|args| args.starts_with(&[
        "rm".into(),
        "--force".into(),
        CONTAINER_ID.into()
    ])));
}

#[test]
fn rootfs_probe_accepts_only_read_only_filesystem_failure() {
    let mut arbitrary = FakeDocker::good();
    arbitrary.probe_error = "Operation not permitted";
    assert!(
        check_runtime(&arbitrary, "cache:local", timeouts())
            .unwrap_err()
            .contains("unexpected reason")
    );
    assert!(arbitrary.events().iter().any(|args| args.starts_with(&[
        "rm".into(),
        "--force".into(),
        CONTAINER_ID.into()
    ])));
    assert!(
        arbitrary
            .events()
            .iter()
            .any(|args| args.starts_with(&["volume".into(), "rm".into()]))
    );
}

#[test]
fn relabelled_volume_is_never_removed() {
    let mut fake = FakeDocker::good();
    fake.relabel = true;
    let error = check_runtime(&fake, "cache:local", timeouts()).unwrap_err();
    assert!(error.contains("cleanup skipped unowned or relabeled volume"));
    assert!(
        !fake
            .events()
            .iter()
            .any(|args| args.starts_with(&["volume".into(), "rm".into()]))
    );
}

#[test]
fn invalid_create_output_is_never_a_cleanup_target() {
    for create_output in ["unrelated-container", "--all", &CONTAINER_ID[..12]] {
        for pending_owned in [true, false] {
            let mut fake = FakeDocker::good();
            fake.create_output = create_output;
            fake.pending_owned = pending_owned;
            let error = check_runtime(&fake, "cache:local", timeouts()).unwrap_err();
            assert!(error.contains("full immutable container ID"));

            let calls = fake.events();
            let create = calls.iter().find(|args| args[0] == "create").unwrap();
            let name = &create[create.iter().position(|arg| arg == "--name").unwrap() + 1];
            assert!(calls.iter().any(|args| args == &["inspect", name.as_str()]));
            assert!(
                !calls
                    .iter()
                    .any(|args| args.iter().any(|arg| arg == create_output))
            );
            let discarded: Vec<_> = calls.iter().filter(|args| args[0] == "rm").collect();
            if pending_owned {
                assert_eq!(discarded.len(), 1);
                assert_eq!(discarded[0], &["rm", "--force", CONTAINER_ID]);
            } else {
                assert!(discarded.is_empty());
                assert!(error.contains("unowned pending container"));
            }
        }
    }
}

#[test]
fn cleanup_failures_are_reported_after_both_removals_are_attempted() {
    for corrupt_marker in [false, true] {
        let mut fake = FakeDocker::good();
        fake.corrupt_marker = corrupt_marker;
        fake.fail_container_remove = true;
        fake.fail_volume_remove = true;
        let error = check_runtime(&fake, "cache:local", timeouts()).unwrap_err();
        assert_eq!(
            error.starts_with("named volume marker did not survive"),
            corrupt_marker
        );
        assert!(error.contains("simulated container removal timeout"));
        assert!(error.contains("simulated volume removal failure"));
        assert!(
            fake.events()
                .iter()
                .any(|args| args.starts_with(&["volume".into(), "rm".into()]))
        );
    }
}

#[test]
fn remote_docker_context_is_refused_before_image_inspection() {
    let mut fake = FakeDocker::good();
    fake.context = "ssh://builder.example";
    assert!(
        check_runtime(&fake, "cache:local", timeouts())
            .unwrap_err()
            .contains("not local")
    );
    assert!(
        !fake
            .events()
            .iter()
            .any(|args| args.starts_with(&["image".into(), "inspect".into()]))
    );
}

#[test]
fn changed_data_and_failed_create_are_reported_with_scoped_cleanup() {
    let mut corrupted = FakeDocker::good();
    corrupted.corrupt_marker = true;
    assert!(
        check_runtime(&corrupted, "cache:local", timeouts())
            .unwrap_err()
            .contains("marker did not survive")
    );
    assert!(corrupted.events().iter().any(|args| args.starts_with(&[
        "rm".into(),
        "--force".into(),
        CONTAINER_ID.into()
    ])));

    let mut failed = FakeDocker::good();
    failed.fail_create = true;
    assert!(
        check_runtime(&failed, "cache:local", timeouts())
            .unwrap_err()
            .contains("simulated Docker timeout")
    );
    let calls = failed.events();
    assert!(calls.iter().any(|args| {
        args.starts_with(&["inspect".into()])
            && args
                .get(1)
                .is_some_and(|name| name.starts_with("forge-image-smoke-"))
    }));
    assert!(calls.iter().any(|args| args.starts_with(&[
        "rm".into(),
        "--force".into(),
        CONTAINER_ID.into()
    ])));
    assert!(
        calls
            .iter()
            .any(|args| args.starts_with(&["volume".into(), "rm".into()]))
    );
}

#[test]
fn readiness_timeout_expires_and_cleans_up_without_retrying_unboundedly() {
    let mut fake = FakeDocker::good();
    fake.timeout_ready = true;
    let short = Timeouts {
        startup: Duration::from_millis(5),
        stop: Duration::from_secs(DEFAULT_STOP_TIMEOUT),
    };
    assert!(
        check_runtime(&fake, "cache:local", short)
            .unwrap_err()
            .contains("did not become ready")
    );
    assert!(fake.events().iter().any(|args| args.starts_with(&[
        "rm".into(),
        "--force".into(),
        CONTAINER_ID.into()
    ])));
}

#[test]
fn command_timeouts_are_bounded_for_every_runtime_call() {
    let fake = FakeDocker::good();
    check_runtime(&fake, "cache:local", timeouts()).unwrap();
    for (_, timeout) in fake.calls.lock().unwrap().iter() {
        assert!(!timeout.is_zero());
        assert!(*timeout <= Duration::from_secs(50));
    }
}

#[test]
fn missing_docker_cli_fails_closed_without_invoking_a_process() {
    assert!(
        DockerCli::discover_from_path(None)
            .unwrap_err()
            .contains("PATH is not set")
    );
    let empty = std::env::temp_dir().join(format!(
        "forge-image-contract-empty-path-{}",
        std::process::id()
    ));
    std::fs::create_dir_all(&empty).unwrap();
    assert!(
        DockerCli::discover_from_path(Some(empty.as_os_str().to_owned()))
            .unwrap_err()
            .contains("not installed")
    );
    std::fs::remove_dir(empty).unwrap();
}

#[test]
fn parser_rejects_out_of_bounds_timeouts_before_discovering_docker() {
    let args = [
        OsString::from("cache:local"),
        OsString::from("--stop-timeout"),
        OsString::from("500"),
    ];
    assert!(super::run(&args).unwrap_err().contains("1..=60s"));
}
