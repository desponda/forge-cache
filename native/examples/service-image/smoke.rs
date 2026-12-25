use crate::docker::{Docker, Failure, Output};
use serde_json::Value;
use std::{
    thread,
    time::{Duration, Instant},
};

const COMMAND: Duration = Duration::from_secs(30);
const CLEANUP: Duration = Duration::from_secs(10);
const PROBE: Duration = Duration::from_secs(5);
const READY_PROBE: Duration = Duration::from_secs(3);
const RETRY_READY: Duration = Duration::from_millis(200);
const LABEL: &str = "org.forge-cache.image-smoke";
const ROOT_WRITE: &str = "touch /.forge-image-smoke-rootfs-probe";

type Result<T> = std::result::Result<T, String>;

#[derive(Debug)]
pub(crate) struct Settings {
    pub(crate) startup: Duration,
    pub(crate) stop: u64,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            startup: Duration::from_secs(20),
            stop: 45,
        }
    }
}

pub(crate) struct Names {
    name: String,
    owner: String,
    marker: String,
}

impl Names {
    pub(crate) fn new(pid: u32, owner: String, marker: String) -> Self {
        Self {
            name: format!("forge-image-smoke-{pid}-{owner}"),
            owner,
            marker: format!("image-smoke-{marker}"),
        }
    }
    #[cfg(unix)]
    pub(crate) fn random() -> Result<Self> {
        use std::{fs::File, io::Read};
        let mut entropy = [0u8; 32];
        File::open("/dev/urandom")
            .and_then(|mut source| source.read_exact(&mut entropy))
            .map_err(|err| format!("could not generate disposable resource identities: {err}"))?;
        let (owner, marker) = entropy.split_at(16);
        let hex = |bytes: &[u8]| bytes.iter().map(|byte| format!("{byte:02x}")).collect();
        Ok(Self::new(std::process::id(), hex(owner), hex(marker)))
    }
}

pub(crate) struct Report {
    pub(crate) image_id: String,
    pub(crate) stopped_in: Duration,
}

fn command(docker: &mut impl Docker, args: &[&str], timeout: Duration) -> Result<Output> {
    docker
        .invoke(args, timeout)
        .map_err(|failure| match failure {
            Failure::Timeout => format!(
                "docker {} exceeded {}s",
                args.join(" "),
                timeout.as_secs_f64()
            ),
            Failure::Other(message) => message,
        })
}

fn checked(docker: &mut impl Docker, args: &[&str], timeout: Duration) -> Result<String> {
    let out = command(docker, args, timeout)?;
    match out.code {
        Some(0) => Ok(out.stdout),
        Some(code) => Err(format!(
            "docker {} failed ({code}): {}",
            args.join(" "),
            out.stderr
        )),
        None => Err(format!(
            "docker {} terminated without an exit code",
            args.join(" ")
        )),
    }
}

fn record(raw: &str) -> Result<Value> {
    let value = serde_json::from_str::<Value>(raw)
        .map_err(|err| format!("invalid Docker inspection JSON: {err}"))?;
    let Some([row]) = value.as_array().map(Vec::as_slice) else {
        return Err("expected one Docker inspection record".into());
    };
    if !row.is_object() {
        return Err("expected a Docker inspection object".into());
    }
    Ok(row.clone())
}

fn canonical_id(id: &str) -> bool {
    id.len() == 64
        && id
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
}

fn image_id(docker: &mut impl Docker, image: &str) -> Result<String> {
    let image = record(&checked(
        docker,
        &["image", "inspect", "--", image],
        COMMAND,
    )?)?;
    let config = &image["Config"];
    let empty_entrypoint = config["Entrypoint"].is_null()
        || config["Entrypoint"].as_array().is_some_and(Vec::is_empty);
    if !empty_entrypoint || config["Cmd"] != serde_json::json!(["forge-service", "/data", "9092"]) {
        return Err("image command does not match deploy/Dockerfile".into());
    }
    if !config["User"]
        .as_str()
        .is_some_and(|user| !user.trim().is_empty())
    {
        return Err("image does not declare its runtime user".into());
    }
    let id = image["Id"].as_str().unwrap_or_default();
    if !id.strip_prefix("sha256:").is_some_and(canonical_id) {
        return Err("image does not report an immutable image ID".into());
    }
    Ok(id.to_owned())
}

fn container_record(docker: &mut impl Docker, id: &str, timeout: Duration) -> Result<Value> {
    record(&checked(
        docker,
        &["inspect", "--type", "container", id],
        timeout,
    )?)
}

fn wait_ready(docker: &mut impl Docker, id: &str, timeout: Duration) -> Result<()> {
    let deadline = Instant::now()
        .checked_add(timeout)
        .ok_or("startup timeout out of range")?;
    let mut last_error = "service has not started".to_owned();
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(format!(
                "service did not become ready in {}s: {last_error}",
                timeout.as_secs_f64()
            ));
        }
        let row = container_record(docker, id, remaining.min(COMMAND))?;
        if row["State"]["Running"].as_bool() != Some(true) {
            return Err(format!("service exited during startup: {}", row["State"]));
        }
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            continue;
        }
        match docker.invoke(
            &["exec", id, "forge-service", "check"],
            remaining.min(READY_PROBE),
        ) {
            Ok(out) if out.code == Some(0) && Instant::now() < deadline => return Ok(()),
            Ok(out) if out.code.is_none() => {
                return Err("readiness command terminated without an exit code".into());
            }
            Ok(out) => {
                last_error = [out.stderr.trim(), out.stdout.trim()]
                    .into_iter()
                    .find(|message| !message.is_empty())
                    .unwrap_or("readiness check failed")
                    .to_owned();
            }
            Err(Failure::Timeout) => last_error = "readiness command timed out".into(),
            Err(Failure::Other(message)) => return Err(message),
        }
        thread::sleep(RETRY_READY.min(deadline.saturating_duration_since(Instant::now())));
    }
}

fn volume_owned(docker: &mut impl Docker, names: &Names, timeout: Duration) -> Result<bool> {
    let row = record(&checked(
        docker,
        &["volume", "inspect", &names.name],
        timeout,
    )?)?;
    Ok(row["Name"].as_str() == Some(names.name.as_str())
        && row["Labels"][LABEL].as_str() == Some(names.owner.as_str()))
}

fn owns_container(row: &Value, names: &Names) -> bool {
    row["Config"]["Labels"][LABEL].as_str() == Some(names.owner.as_str())
        && row["Name"].as_str().and_then(|name| name.strip_prefix('/')) == Some(names.name.as_str())
}

struct Trial<'a, D> {
    docker: &'a mut D,
    names: &'a Names,
    container: Option<String>,
    container_attempted: bool,
    volume_attempted: bool,
}

impl<D: Docker> Trial<'_, D> {
    fn exercise(&mut self, image: &str, settings: &Settings) -> Result<Duration> {
        let names = self.names;
        let docker = &mut *self.docker;
        let stop = settings.stop.to_string();
        let stop_arg = format!("--stop-timeout={stop}");
        let shutdown = Duration::from_secs(settings.stop);
        let stop_command = shutdown
            .checked_add(PROBE)
            .ok_or("stop timeout out of range")?;

        let label = format!("{LABEL}={}", names.owner);
        self.volume_attempted = true;
        checked(
            docker,
            &["volume", "create", "--label", &label, &names.name],
            COMMAND,
        )?;
        if !volume_owned(docker, names, COMMAND)? {
            return Err(format!("refusing to use unowned volume {:?}", names.name));
        }
        let mount = format!("type=volume,source={},target=/data", names.name);
        self.container_attempted = true;
        let created = checked(
            docker,
            &[
                "create",
                "--name",
                &names.name,
                "--label",
                &label,
                "--pull=never",
                "--read-only",
                "--network=none",
                &stop_arg,
                "--mount",
                &mount,
                image,
            ],
            COMMAND,
        )?;
        let id = created
            .strip_suffix('\n')
            .filter(|id| canonical_id(id))
            .ok_or("docker create returned no immutable container ID")?
            .to_owned();
        let row = container_record(docker, &id, COMMAND)?;
        if row["Id"].as_str() != Some(id.as_str()) || !owns_container(&row, names) {
            return Err("refusing to start an unowned container".into());
        }
        self.container = Some(id.clone());
        if row["Image"].as_str() != Some(image) {
            return Err("container inspect reports a different image ID".into());
        }
        let host = &row["HostConfig"];
        if host["ReadonlyRootfs"].as_bool() != Some(true) {
            return Err("container inspect does not report a read-only root filesystem".into());
        }
        if host["NetworkMode"].as_str() != Some("none") {
            return Err("container inspect does not report network mode none".into());
        }
        let data_mounts: Vec<_> = row["Mounts"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|mount| mount["Destination"].as_str() == Some("/data"))
            .collect();
        let [mount] = data_mounts.as_slice() else {
            return Err("container inspect does not report one /data mount".into());
        };
        if mount["Type"].as_str() != Some("volume")
            || mount["Name"].as_str() != Some(names.name.as_str())
            || mount["RW"].as_bool() != Some(true)
        {
            return Err("container /data mount is not the owned writable volume".into());
        }

        checked(docker, &["start", &id], COMMAND)?;
        wait_ready(docker, &id, settings.startup)?;
        let uid = checked(docker, &["exec", &id, "id", "-u"], COMMAND)?;
        if !uid.strip_suffix('\n').is_some_and(|line| {
            line.bytes().all(|byte| byte.is_ascii_digit())
                && line.parse::<u32>().is_ok_and(|uid| uid > 0)
        }) {
            return Err(format!(
                "service is running as uid {uid:?}, expected nonroot"
            ));
        }
        let probe = command(
            docker,
            &["exec", "--user", "0", &id, "sh", "-c", ROOT_WRITE],
            PROBE,
        )?;
        match probe.code {
            Some(0) => return Err("container root filesystem accepted a write".into()),
            Some(_) => {
                let reason = probe.stderr.to_ascii_lowercase();
                if !reason.contains("read-only file system")
                    && !reason.contains("read-only filesystem")
                {
                    return Err(format!(
                        "rootfs write failed for an unexpected reason: {reason:?}"
                    ));
                }
            }
            None => {
                return Err("read-only rootfs write probe terminated without an exit code".into());
            }
        }
        checked(
            docker,
            &[
                "exec",
                &id,
                "sh",
                "-c",
                "printf '%s' \"$1\" > /data/.forge-image-smoke",
                "sh",
                &names.marker,
            ],
            COMMAND,
        )?;
        checked(docker, &["restart", "--time", &stop, &id], stop_command)?;
        wait_ready(docker, &id, settings.startup)?;
        let saved = checked(
            docker,
            &["exec", &id, "cat", "/data/.forge-image-smoke"],
            COMMAND,
        )?;
        // The writer uses printf without a terminator. Cat returns file data.
        if saved != names.marker {
            return Err("named volume marker did not survive the container restart".into());
        }

        let started = Instant::now();
        checked(docker, &["stop", "--time", &stop, &id], stop_command)?;
        let elapsed = started.elapsed();
        let row = container_record(docker, &id, COMMAND)?;
        let state = &row["State"];
        if state["Running"].as_bool() != Some(false)
            || state["OOMKilled"].as_bool() != Some(false)
            || state["ExitCode"].as_i64() != Some(0)
        {
            return Err(format!("container did not stop cleanly: {state}"));
        }
        if elapsed >= shutdown {
            return Err(format!(
                "container required the full stop timeout ({:.2}s)",
                elapsed.as_secs_f64()
            ));
        }
        Ok(elapsed)
    }

    fn cleanup(self, warn: &mut impl FnMut(String)) -> Result<()> {
        let docker = self.docker;
        let names = self.names;
        let id = if self.container_attempted && self.container.is_none() {
            // A timeout can lose the ID after the daemon creates the container.
            // Re-resolve our label, then remove only the verified immutable ID.
            match container_record(docker, &names.name, CLEANUP) {
                Ok(row) if owns_container(&row, names) => row["Id"]
                    .as_str()
                    .filter(|id| canonical_id(id))
                    .map(str::to_owned),
                _ => None,
            }
        } else {
            self.container
        };
        let container = match id {
            Some(id) => checked(docker, &["rm", "--force", &id], CLEANUP).map(drop),
            None => Ok(()),
        };
        let volume = if self.volume_attempted {
            match volume_owned(docker, names, CLEANUP) {
                Ok(true) => checked(docker, &["volume", "rm", &names.name], CLEANUP).map(drop),
                Ok(false) => {
                    warn(format!(
                        "cleanup skipped unowned or relabeled volume {:?}",
                        names.name
                    ));
                    Ok(())
                }
                Err(err) => {
                    warn(format!(
                        "cleanup could not verify volume ownership for {:?}: {err}",
                        names.name
                    ));
                    Ok(())
                }
            }
        } else {
            Ok(())
        };
        combine(container, volume)
    }
}

fn combine<T>(result: Result<T>, cleanup: Result<()>) -> Result<T> {
    match (result, cleanup) {
        (Ok(value), Ok(())) => Ok(value),
        (Err(err), Ok(())) => Err(err),
        (Ok(_), Err(err)) => Err(format!("cleanup failed: {err}")),
        (Err(primary), Err(err)) => Err(format!("{primary}; cleanup also failed: {err}")),
    }
}

pub(crate) fn run(
    docker: &mut impl Docker,
    image: &str,
    settings: &Settings,
    names: &Names,
    mut warn: impl FnMut(String),
) -> Result<Report> {
    let image_id = image_id(docker, image)?;
    let mut trial = Trial {
        docker,
        names,
        container: None,
        container_attempted: false,
        volume_attempted: false,
    };
    let stopped_in = trial.exercise(&image_id, settings);
    let cleanup = trial.cleanup(&mut warn);
    Ok(Report {
        image_id,
        stopped_in: combine(stopped_in, cleanup)?,
    })
}
