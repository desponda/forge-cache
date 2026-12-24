use std::{
    ffi::OsString,
    fs::File,
    io::Read,
    thread,
    time::{Duration, Instant},
};

use serde_json::Value;

use crate::docker::{self, Docker, DockerCli};

pub const DEFAULT_STOP_TIMEOUT: u64 = 45;
const DEFAULT_STARTUP_TIMEOUT: u64 = 20;
const COMMAND_TIMEOUT: Duration = Duration::from_secs(30);
const VOLUME_LABEL: &str = "org.forge-cache.image-smoke";
const ROOT_WRITE_PROBE: &str = "/.forge-image-smoke-rootfs-probe";
const MAX_TIMEOUT: u64 = 120;

#[derive(Clone, Copy, Debug)]
pub struct Timeouts {
    pub startup: Duration,
    pub stop: Duration,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Image {
    pub id: String,
    pub user: String,
}

fn is_immutable_id(value: &str) -> bool {
    let digest = value.strip_prefix("sha256:").unwrap_or(value);
    digest.len() == 64 && digest.bytes().all(|byte| byte.is_ascii_hexdigit())
}

fn is_container_id(value: &str) -> bool {
    value.len() == 64 && value.bytes().all(|byte| byte.is_ascii_hexdigit())
}

fn inspect(docker: &impl Docker, args: &[&str], timeout: Duration) -> Result<Value, String> {
    let output = docker::checked(docker, &docker::words(args), timeout)?;
    serde_json::from_str(&output).map_err(|error| format!("invalid Docker JSON: {error}"))
}

pub fn inspect_local_image(docker: &impl Docker, reference: &str) -> Result<Image, String> {
    let document = inspect(docker, &["image", "inspect", reference], COMMAND_TIMEOUT)?;
    let record = document
        .as_array()
        .and_then(|rows| rows.first())
        .ok_or("Docker returned no image record")?;
    let config = record.get("Config").unwrap_or(&Value::Null);
    let entrypoint = config.get("Entrypoint").is_some_and(|value| match value {
        Value::Null | Value::Bool(false) => false,
        Value::String(value) => !value.is_empty(),
        Value::Array(value) => !value.is_empty(),
        Value::Number(value) => value.as_f64().is_some_and(|number| number != 0.0),
        Value::Object(value) => !value.is_empty(),
        Value::Bool(true) => true,
    });
    let command = config
        .get("Cmd")
        .and_then(Value::as_array)
        .and_then(|values| values.iter().map(Value::as_str).collect::<Option<Vec<_>>>());
    if entrypoint || command.as_deref() != Some(["forge-service", "/data", "9092"].as_slice()) {
        return Err(format!(
            "image command does not match deploy/Dockerfile: {reference}"
        ));
    }
    let id = record
        .get("Id")
        .and_then(Value::as_str)
        .filter(|id| is_immutable_id(id))
        .ok_or("image has no immutable ID")?;
    let user = config
        .get("User")
        .and_then(Value::as_str)
        .filter(|user| !user.is_empty())
        .ok_or("image does not declare its runtime user")?;
    Ok(Image {
        id: id.to_owned(),
        user: user.to_owned(),
    })
}

fn require_local_context(docker: &impl Docker) -> Result<(), String> {
    if let Some(host) = std::env::var_os("DOCKER_HOST") {
        let host = host.to_string_lossy();
        if !host.starts_with("unix://") {
            return Err("DOCKER_HOST must be a local Unix socket".into());
        }
    }
    let current = docker::checked(
        docker,
        &docker::words(&["context", "show"]),
        Duration::from_secs(10),
    )?;
    let document = inspect(
        docker,
        &["context", "inspect", &current],
        Duration::from_secs(10),
    )?;
    let host = document
        .as_array()
        .and_then(|rows| rows.first())
        .and_then(|row| row.pointer("/Endpoints/docker/Host"))
        .and_then(Value::as_str)
        .ok_or("cannot inspect active Docker endpoint")?;
    if !host.starts_with("unix://") {
        return Err(format!("active Docker endpoint is not local: {host}"));
    }
    Ok(())
}

fn random_token() -> Result<String, String> {
    let mut bytes = [0_u8; 16];
    File::open("/dev/urandom")
        .and_then(|mut file| file.read_exact(&mut bytes))
        .map_err(|error| format!("cannot create unique cleanup labels: {error}"))?;
    Ok(bytes.iter().map(|byte| format!("{byte:02x}")).collect())
}

fn labels(docker: &impl Docker, volume: &str, timeout: Duration) -> Result<Value, String> {
    let value = inspect(docker, &["volume", "inspect", volume], timeout)?;
    Ok(value
        .as_array()
        .and_then(|rows| rows.first())
        .and_then(|row| row.get("Labels"))
        .cloned()
        .unwrap_or(Value::Null))
}

fn wait_ready(docker: &impl Docker, container: &str, timeout: Duration) -> Result<(), String> {
    let end = Instant::now() + timeout;
    let mut last_error = "service has not started".to_owned();
    while Instant::now() < end {
        let remaining = end.saturating_duration_since(Instant::now());
        let raw = docker::checked(
            docker,
            &docker::words(&["inspect", container]),
            remaining.min(COMMAND_TIMEOUT),
        )?;
        let state: Value = serde_json::from_str(&raw)
            .map_err(|error| format!("invalid container inspect JSON: {error}"))?;
        let state = state
            .as_array()
            .and_then(|rows| rows.first())
            .and_then(|row| row.get("State"))
            .ok_or("container inspect omitted State")?;
        if state.get("Running").and_then(Value::as_bool) != Some(true) {
            return Err(format!("service exited during startup: {state}"));
        }
        let probe = docker.invoke(
            &docker::words(&["exec", container, "forge-service", "check"]),
            remaining.min(Duration::from_secs(3)),
        );
        let probe = match probe {
            Ok(probe) => probe,
            Err(error) if error.contains("exceeded") => {
                last_error = "readiness command timed out".into();
                thread::sleep(
                    Duration::from_millis(200).min(end.saturating_duration_since(Instant::now())),
                );
                continue;
            }
            Err(error) => return Err(error),
        };
        if probe.status == 0 {
            return Ok(());
        }
        last_error = if probe.stderr.is_empty() {
            probe.stdout
        } else {
            probe.stderr
        };
        thread::sleep(
            Duration::from_millis(200).min(end.saturating_duration_since(Instant::now())),
        );
    }
    Err(format!(
        "service did not become ready in {}s: {last_error}",
        timeout.as_secs()
    ))
}

fn rootfs_is_readonly(docker: &impl Docker, container: &str) -> Result<(), String> {
    let output = docker.invoke(
        &docker::words(&[
            "exec",
            "--user",
            "0",
            container,
            "sh",
            "-c",
            &format!("touch {ROOT_WRITE_PROBE}"),
        ]),
        Duration::from_secs(5),
    )?;
    let error = output.stderr.to_ascii_lowercase();
    if output.status == 0
        || (!error.contains("read-only file system") && !error.contains("read-only filesystem"))
    {
        return Err(format!(
            "rootfs write failed for an unexpected reason: {}",
            output.stderr
        ));
    }
    Ok(())
}

fn owned_pending_container(
    docker: &impl Docker,
    name: &str,
    owner: &str,
) -> Result<String, String> {
    let record = inspect(docker, &["inspect", name], Duration::from_secs(5))?;
    let row = record
        .as_array()
        .and_then(|rows| rows.first())
        .ok_or("Docker returned no pending container record")?;
    let id = row
        .get("Id")
        .and_then(Value::as_str)
        .filter(|id| is_container_id(id))
        .ok_or("Docker returned no full pending container ID")?;
    if row
        .pointer("/Config/Labels")
        .and_then(|labels| labels.get(VOLUME_LABEL))
        .and_then(Value::as_str)
        != Some(owner)
    {
        return Err(format!("cleanup skipped unowned pending container {name}"));
    }
    Ok(id.to_owned())
}

fn cleanup(
    docker: &impl Docker,
    container: &str,
    pending_name: &str,
    volume: &str,
    owner: &str,
    volume_created: bool,
) -> Result<(), String> {
    let mut errors = Vec::new();
    let id = if is_container_id(container) {
        Some(container.to_owned())
    } else if !pending_name.is_empty() {
        match owned_pending_container(docker, pending_name, owner) {
            Ok(id) => Some(id),
            Err(error) => {
                errors.push(error);
                None
            }
        }
    } else {
        None
    };
    if let Some(id) = id
        && let Err(error) = docker::checked(
            docker,
            &docker::words(&["rm", "--force", &id]),
            Duration::from_secs(10),
        )
    {
        errors.push(error);
    }
    if volume_created {
        match labels(docker, volume, Duration::from_secs(10)) {
            Ok(found) if found.get(VOLUME_LABEL).and_then(Value::as_str) == Some(owner) => {
                if let Err(error) = docker::checked(
                    docker,
                    &docker::words(&["volume", "rm", volume]),
                    Duration::from_secs(10),
                ) {
                    errors.push(error);
                }
            }
            Ok(_) => errors.push(format!(
                "cleanup skipped unowned or relabeled volume {volume}"
            )),
            Err(error) => errors.push(format!(
                "cleanup could not verify volume ownership for {volume}: {error}"
            )),
        }
    }
    if errors.is_empty() {
        Ok(())
    } else {
        Err(errors.join("\n"))
    }
}

pub fn check_runtime(
    docker: &impl Docker,
    reference: &str,
    timeouts: Timeouts,
) -> Result<(), String> {
    require_local_context(docker)?;
    let image = inspect_local_image(docker, reference)?;
    let suffix = random_token()?;
    let volume = format!("forge-image-smoke-{}-{}", std::process::id(), &suffix[..8]);
    let container_name = volume.clone();
    let owner = random_token()?;
    let mut volume_created = false;
    let mut container_id = String::new();
    let mut pending_name = String::new();

    let result = (|| {
        docker::checked(
            docker,
            &docker::words(&[
                "volume",
                "create",
                "--label",
                &format!("{VOLUME_LABEL}={owner}"),
                &volume,
            ]),
            COMMAND_TIMEOUT,
        )?;
        let initial_labels = labels(docker, &volume, COMMAND_TIMEOUT)?;
        if initial_labels.get(VOLUME_LABEL).and_then(Value::as_str) != Some(owner.as_str()) {
            return Err(format!("refusing to use unowned volume {volume}"));
        }
        volume_created = true;
        pending_name = container_name.clone();
        let id = docker::checked(
            docker,
            &docker::words(&[
                "create",
                "--name",
                &container_name,
                "--label",
                &format!("{VOLUME_LABEL}={owner}"),
                "--pull=never",
                "--read-only",
                "--network=none",
                &format!("--stop-timeout={}", timeouts.stop.as_secs()),
                "--mount",
                &format!("type=volume,source={volume},target=/data"),
                &image.id,
            ]),
            COMMAND_TIMEOUT,
        )?;
        if !is_container_id(&id) {
            return Err("docker create did not return a full immutable container ID".into());
        }
        container_id = id;
        pending_name.clear();
        docker::checked(
            docker,
            &docker::words(&["start", &container_id]),
            COMMAND_TIMEOUT,
        )?;
        wait_ready(docker, &container_id, timeouts.startup)?;

        let record = inspect(docker, &["inspect", &container_id], COMMAND_TIMEOUT)?;
        let host = record
            .as_array()
            .and_then(|rows| rows.first())
            .and_then(|row| row.get("HostConfig"))
            .ok_or("container inspect omitted HostConfig")?;
        if host.get("ReadonlyRootfs").and_then(Value::as_bool) != Some(true) {
            return Err("container inspect does not report a read-only root filesystem".into());
        }
        if host.get("NetworkMode").and_then(Value::as_str) != Some("none") {
            return Err("container inspect does not report network mode none".into());
        }
        let uid = docker::checked(
            docker,
            &docker::words(&["exec", &container_id, "id", "-u"]),
            Duration::from_secs(5),
        )?;
        if uid.parse::<u32>().ok().is_none_or(|uid| uid == 0) {
            return Err(format!(
                "service is running as uid {uid:?}, expected nonroot"
            ));
        }
        rootfs_is_readonly(docker, &container_id)?;

        let marker = format!("image-smoke-{suffix}");
        docker::checked(
            docker,
            &docker::words(&[
                "exec",
                &container_id,
                "sh",
                "-c",
                "printf '%s' \"$1\" > /data/.forge-image-smoke",
                "sh",
                &marker,
            ]),
            COMMAND_TIMEOUT,
        )?;
        docker::checked(
            docker,
            &docker::words(&[
                "restart",
                "--time",
                &timeouts.stop.as_secs().to_string(),
                &container_id,
            ]),
            timeouts.stop + Duration::from_secs(5),
        )?;
        wait_ready(docker, &container_id, timeouts.startup)?;
        let actual = docker::checked(
            docker,
            &docker::words(&["exec", &container_id, "cat", "/data/.forge-image-smoke"]),
            Duration::from_secs(5),
        )?;
        if actual != marker {
            return Err("named volume marker did not survive the container restart".into());
        }

        let started = Instant::now();
        docker::checked(
            docker,
            &docker::words(&[
                "stop",
                "--time",
                &timeouts.stop.as_secs().to_string(),
                &container_id,
            ]),
            timeouts.stop + Duration::from_secs(5),
        )?;
        let elapsed = started.elapsed();
        let record = inspect(docker, &["inspect", &container_id], COMMAND_TIMEOUT)?;
        let state = record
            .as_array()
            .and_then(|rows| rows.first())
            .and_then(|row| row.get("State"))
            .ok_or("container inspect omitted State")?;
        if state.get("Running").and_then(Value::as_bool) == Some(true)
            || state.get("OOMKilled").and_then(Value::as_bool) == Some(true)
            || state.get("ExitCode").and_then(Value::as_i64) != Some(0)
        {
            return Err(format!("container did not stop cleanly: {state}"));
        }
        if elapsed >= timeouts.stop {
            return Err(format!(
                "container required the full stop timeout ({:.2}s)",
                elapsed.as_secs_f64()
            ));
        }
        println!(
            "PASS: local image {} ran nonroot with read-only rootfs",
            &image.id[..image.id.len().min(19)]
        );
        println!("PASS: network-isolated service and named volume marker survived restart");
        println!(
            "PASS: docker stop returned before timeout ({:.2}s)",
            elapsed.as_secs_f64()
        );
        println!(
            "NOTE: this checks bounded process exit; it does not prove in-flight RPC draining"
        );
        Ok(())
    })();
    let cleanup_result = cleanup(
        docker,
        &container_id,
        &pending_name,
        &volume,
        &owner,
        volume_created,
    );
    match (result, cleanup_result) {
        (Ok(()), Err(error)) => Err(format!("image contract cleanup failed\n{error}")),
        (Err(primary), Err(error)) => {
            Err(format!("{primary}\nImage contract cleanup failed\n{error}"))
        }
        (result, Ok(())) => result,
    }
}

pub fn run(args: &[OsString]) -> Result<(), String> {
    let mut image = None;
    let mut startup = DEFAULT_STARTUP_TIMEOUT;
    let mut stop = DEFAULT_STOP_TIMEOUT;
    let mut cursor = args.iter();
    while let Some(arg) = cursor.next() {
        if arg == "--startup-timeout" {
            startup = cursor
                .next()
                .ok_or("--startup-timeout needs seconds")?
                .to_string_lossy()
                .parse()
                .map_err(|_| "invalid startup timeout")?;
        } else if arg == "--stop-timeout" {
            stop = cursor
                .next()
                .ok_or("--stop-timeout needs seconds")?
                .to_string_lossy()
                .parse()
                .map_err(|_| "invalid stop timeout")?;
        } else if arg == "--help" || arg == "-h" {
            println!(
                "Usage: image-contract IMAGE [--startup-timeout SECONDS] [--stop-timeout SECONDS]"
            );
            return Ok(());
        } else if arg.to_string_lossy().starts_with('-') {
            return Err(format!("unknown option {}", arg.to_string_lossy()));
        } else if image.replace(arg.to_string_lossy().into_owned()).is_some() {
            return Err("only one image reference is accepted".into());
        }
    }
    let image = image.ok_or("image is required")?;
    if startup == 0 || stop == 0 || startup > MAX_TIMEOUT || stop > 60 {
        return Err("startup timeout must be 1..=120s and stop timeout 1..=60s".into());
    }
    let docker = DockerCli::discover()?;
    check_runtime(
        &docker,
        &image,
        Timeouts {
            startup: Duration::from_secs(startup),
            stop: Duration::from_secs(stop),
        },
    )
}

#[cfg(test)]
#[path = "tests.rs"]
mod tests;
