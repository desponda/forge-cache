use super::{Fixture, Output, Result, support::Service};
use serde_json::Value;
use std::{
    ffi::{OsStr, OsString},
    fs::{self, File},
    io::{self, Read},
    net::{Ipv4Addr, TcpListener, TcpStream},
    path::{Path, PathBuf},
    process::Command,
    time::{Duration, Instant},
};

type Groups<T> = [[T; 3]; 2];

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{from_str, json};

    fn report() -> Value {
        from_str(
            r#"{
          "generation":1,
          "groups":[
            {"group":0,"weight":1,"buckets":32768,"ports":[101,102,103],
             "responding_members":1,"status":"two_unavailable",
             "owners":[{"port":101,"status":"timeout","elapsed_ms":2000},
                       {"port":102,"status":"transport_error","elapsed_ms":0},
                       {"port":103,"status":"ok","elapsed_ms":2}]},
            {"group":1,"weight":1,"buckets":32768,"ports":[104,105,106],
             "responding_members":3,"status":"full",
             "owners":[{"port":104,"status":"ok","elapsed_ms":0},
                       {"port":105,"status":"ok","elapsed_ms":1},
                       {"port":106,"status":"ok","elapsed_ms":2}]}
          ]
        }"#,
        )
        .unwrap()
    }

    #[test]
    fn requires_exact_group_and_owner_order_and_probe_bounds() {
        let ports = [[101, 102, 103], [104, 105, 106]];
        let expected = [["timeout", "transport_error", "ok"], ["ok"; 3]];
        let original = report();
        assert!(validate_report(&original, ports, expected).is_ok());
        for (pointer, value) in [
            ("/generation", json!(2)),
            ("/groups/0/buckets", json!(32767)),
            ("/groups/0/responding_members", json!(2)),
            ("/groups/0/status", json!("full")),
            ("/groups/0/ports", json!([102, 101, 103])),
            ("/groups/0/owners/0/port", json!(102)),
            ("/groups/0/owners/0/status", json!("rpc_error")),
            ("/groups/0/owners/0/elapsed_ms", json!(1749)),
            ("/groups/0/owners/0/elapsed_ms", json!(3000)),
            ("/groups/1/owners/0/elapsed_ms", json!(-1)),
        ] {
            let mut damaged = original.clone();
            *damaged.pointer_mut(pointer).unwrap() = value;
            assert!(
                validate_report(&damaged, ports, expected).is_err(),
                "{pointer}"
            );
        }
        let mut reordered = original;
        reordered["groups"].as_array_mut().unwrap().swap(0, 1);
        assert!(validate_report(&reordered, ports, expected).is_err());
    }

    #[test]
    fn distinguishes_report_exit_from_signal_and_corrupt_membership() {
        let check = |code, stdout: &str, stderr: &str, expected| {
            checked_output(
                Output {
                    code,
                    stdout: stdout.into(),
                    stderr: stderr.into(),
                },
                expected,
            )
        };
        assert!(check(Some(0), "{}", "", 0).is_ok());
        assert!(check(Some(1), "{}", "probe failed", 1).is_ok());
        assert!(check(Some(1), "", "corrupt membership", 1).is_ok());
        assert!(check(Some(1), "{}", "", 1).is_err());
        assert!(check(Some(0), "{}", "unexpected warning", 0).is_err());
        assert!(check(None, "{}", "terminated", 1).is_err());
    }
}

const START_TIMEOUT: Duration = Duration::from_secs(10);
const STOP_TIMEOUT: Duration = Duration::from_secs(2);
const COMMAND_TIMEOUT: Duration = Duration::from_secs(8);
const FULL: [&str; 3] = ["ok"; 3];

fn checked_output(output: Output, expected: i32) -> Result<String> {
    output.require_code(expected)?;
    if output.stderr.is_empty() != (expected == 0) {
        return Err(format!("unexpected diagnostic for exit {expected}: {output:?}").into());
    }
    Ok(output.stdout)
}

fn validate_report(report: &Value, ports: Groups<u16>, expected: Groups<&str>) -> Result<()> {
    let groups = report["groups"]
        .as_array()
        .filter(|groups| groups.len() == 2)
        .ok_or("expected two groups in health report")?;
    if report["generation"] != 1 {
        return Err(format!("expected generation 1, got {}", report["generation"]).into());
    }
    for (i, group) in groups.iter().enumerate() {
        let responding = expected[i].iter().filter(|&&status| status == "ok").count();
        let status = ["lost", "two_unavailable", "one_unavailable", "full"][responding];
        let owners = group["owners"]
            .as_array()
            .filter(|owners| owners.len() == 3)
            .ok_or_else(|| format!("expected three owners in group {i}: {group}"))?;
        if group["group"] != i
            || group["weight"] != 1
            || group["buckets"] != 32768
            || group["ports"] != serde_json::json!(ports[i])
            || group["responding_members"] != responding
            || group["status"] != status
        {
            return Err(format!("unexpected layout or health for group {i}: {group}").into());
        }
        for ((owner, port), status) in owners.iter().zip(ports[i]).zip(expected[i]) {
            let minimum = if status == "timeout" { 1750 } else { 0 };
            if owner["port"] != port
                || owner["status"] != status
                || !owner["elapsed_ms"]
                    .as_u64()
                    .is_some_and(|time| (minimum..3000).contains(&time))
            {
                return Err(
                    format!("expected {port} {status} with bounded elapsed_ms: {owner}").into(),
                );
            }
        }
    }
    Ok(())
}

fn metadata_file(actions: &Path, name: &str) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    let path = actions.join(name);
    if !fs::symlink_metadata(&path)?.is_file() {
        return Err(format!("expected regular metadata file {}", path.display()).into());
    }
    File::open(path)?.take(1 << 20).read_to_end(&mut bytes)?;
    if bytes.len() == 1 << 20 {
        return Err(format!("oversized metadata fixture {name}").into());
    }
    Ok(bytes)
}

#[derive(Debug, Eq, PartialEq)]
struct Metadata {
    names: Vec<OsString>,
    placement: Vec<u8>,
    membership: Vec<u8>,
}

fn metadata(actions: &Path) -> Result<Metadata> {
    let mut names = fs::read_dir(actions)?
        .take(33)
        .map(|entry| entry.map(|entry| entry.file_name()))
        .collect::<io::Result<Vec<_>>>()?;
    if names.len() > 32 {
        return Err("unexpected number of metadata entries".into());
    }
    names.sort();
    Ok(Metadata {
        names,
        placement: metadata_file(actions, "placement.v1")?,
        membership: metadata_file(actions, "members.v1")?,
    })
}

fn start(fixture: &Fixture, command: Command) -> Result<Service> {
    let service = fixture.root.start(command, START_TIMEOUT)?;
    if service.ready.inventory.is_some() {
        return Err("unexpected inventory listener".into());
    }
    Ok(service)
}

fn owner(fixture: &Fixture, dir: &Path, port: u16, retaining: bool) -> Result<Service> {
    let mut command = fixture.command();
    command.arg(dir).arg(port.to_string());
    if retaining {
        command.env("FORGE_RETENTION", "fifo");
    }
    let service = start(fixture, command)?;
    if port != 0 && service.ready.address.port() != port {
        return Err(format!("owner did not bind requested port {port}").into());
    }
    Ok(service)
}

fn crash(service: &mut Service) -> Result<()> {
    use std::os::unix::process::ExitStatusExt;
    let exit = service.crash(STOP_TIMEOUT)?;
    if exit.status.signal() != Some(9) {
        return Err(format!("expected a live process to exit on SIGKILL: {exit:?}").into());
    }
    Ok(())
}

fn stalled(port: u16) -> io::Result<TcpListener> {
    // The kernel completes handshakes, but no application accepts or replies
    // while the probe runs. Inspect the backlog after the command exits.
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, port))?;
    listener.set_nonblocking(true)?;
    Ok(listener)
}

pub(super) fn exercise(fixture: &Fixture) -> Result<()> {
    let dirs: Vec<PathBuf> = (0..6)
        .map(|i| fixture.root.store(&format!("owner{i}")))
        .collect::<io::Result<_>>()?;
    let mut owners = dirs
        .iter()
        .map(|dir| owner(fixture, dir, 0, false))
        .collect::<Result<Vec<_>>>()?;
    let ports: Vec<_> = owners
        .iter()
        .map(|owner| owner.ready.address.port())
        .collect();
    let [first, second] = ports.as_chunks::<3>().0 else {
        return Err("expected six owners".into());
    };
    let ports = [*first, *second];
    let groups = ports.map(|[a, b, c]| format!("{a},{b},{c}"));
    let actions = fixture.root.store("actions")?;
    let mut router_command = fixture.command();
    router_command
        .arg("cluster")
        .arg(&actions)
        .arg("0")
        .args(&groups);
    let mut router = start(fixture, router_command)?;
    let original = metadata(&actions)?;

    let command = |name: &str, code| -> Result<String> {
        let output = fixture.capture(
            &[OsStr::new(name), actions.as_os_str()],
            &[],
            COMMAND_TIMEOUT,
        )?;
        checked_output(output, code).map_err(|error| format!("{name}: {error}").into())
    };
    let check = |first, second| -> Result<()> {
        let expected: Groups<&str> = [first, second];
        let code = i32::from(expected.iter().flatten().any(|&status| status != "ok"));
        let report = serde_json::from_str(&command("cluster-health", code)?)?;
        validate_report(&report, ports, expected)
    };

    check(FULL, FULL)?;
    let mut first = FULL;
    for i in 0..3 {
        crash(&mut owners[i])?;
        first[i] = "transport_error";
        check(first, FULL)?;
    }
    owners[2] = owner(fixture, &dirs[2], ports[0][2], false)?;
    owners[0] = owner(fixture, &dirs[0], ports[0][1], false)?;
    owners[1] = owner(fixture, &dirs[1], ports[0][0], false)?;
    check(["identity_mismatch", "identity_mismatch", "ok"], FULL)?;

    crash(&mut owners[0])?;
    crash(&mut owners[1])?;
    owners[0] = owner(fixture, &dirs[0], ports[0][0], true)?;
    check(["wrong_role", "transport_error", "ok"], FULL)?;
    crash(&mut owners[0])?;
    owners[1] = owner(fixture, &dirs[1], ports[0][1], false)?;

    crash(&mut owners[3])?;
    let slow = [stalled(ports[0][0])?, stalled(ports[1][0])?];
    let started = Instant::now();
    check(["timeout", "ok", "ok"], ["timeout", "ok", "ok"])?;
    let elapsed = started.elapsed();
    if elapsed >= Duration::from_millis(3500) {
        return Err(format!("owner deadlines compounded: {elapsed:?}").into());
    }
    for listener in slow {
        let port = listener.local_addr()?.port();
        let _first = listener
            .accept()
            .map_err(|error| format!("no probe on {port}: {error}"))?;
        match listener.accept() {
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {}
            Err(error) => return Err(error.into()),
            Ok(_) => return Err(format!("more than one probe on {port}").into()),
        }
    }
    owners[0] = owner(fixture, &dirs[0], ports[0][0], false)?;
    owners[3] = owner(fixture, &dirs[3], ports[1][0], false)?;
    check(FULL, FULL)?;
    TcpStream::connect_timeout(&router.ready.address.into(), STOP_TIMEOUT)?;
    if metadata(&actions)? != original {
        return Err("health probes changed action directory entries or committed metadata".into());
    }

    crash(&mut router)?;
    for service in &mut owners {
        crash(service)?;
    }
    let inspected = command("inspect-cluster", 0)?;
    let expected = format!(
        "generation=1\ngroup=0 ports={} weight=1 buckets=32768\ngroup=1 ports={} weight=1 buckets=32768\n",
        groups[0], groups[1]
    );
    if inspected != expected {
        return Err(format!("unexpected offline inspection: {inspected:?}").into());
    }
    let mut damaged = original.membership;
    *damaged.last_mut().ok_or("empty membership file")? ^= 1;
    fs::write(actions.join("members.v1"), &damaged)?;
    let rejected = command("cluster-health", 1)?;
    if !rejected.is_empty() {
        return Err(format!("corrupt membership emitted a report: {rejected:?}").into());
    }
    if metadata_file(&actions, "members.v1")? != damaged {
        return Err("health command rewrote the damaged membership".into());
    }

    println!("cluster-health fixture passed");
    Ok(())
}
