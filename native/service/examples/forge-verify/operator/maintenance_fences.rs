//! Exercise storage and placement locks through the executable on loopback.
use super::{
    Fixture, Result,
    rpc::{Blob, Client, digest},
};
use crate::{
    support::Service,
    wire::build::bazel::remote::execution::v2::{ActionResult, Digest, OutputFile},
};
use std::{
    fs::{self, File},
    io::Read,
    net::{Ipv4Addr, TcpListener},
    os::unix::process::ExitStatusExt,
    path::Path,
    process::{Command, Output},
    time::{Duration, Instant},
};

const COMMAND: Duration = Duration::from_secs(15);
const EXIT: Duration = Duration::from_secs(10);
const GROWTH: &str =
    "generation=2 scanned_entries=6 moved_objects=1 logical_bytes=8 copies=3 caught_up=1";

fn refused(code: Option<i32>, stdout: &[u8], stderr: &str, expected: &[&str]) -> Result<()> {
    if code == Some(1) && stdout.is_empty() && expected.iter().any(|reason| stderr.contains(reason))
    {
        Ok(())
    } else {
        Err(format!(
            "expected refusal {expected:?}, got {code:?}, stdout {stdout:?}, stderr {stderr:?}"
        )
        .into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn contender_needs_lock_error_and_empty_stdout() {
        assert!(refused(Some(1), b"", "Error: WouldBlock", LOCK).is_ok());
        for (code, stdout, stderr) in [
            (Some(0), b"".as_slice(), "WouldBlock"),
            (None, b"", "WouldBlock"),
            (Some(1), b"generation=2", "WouldBlock"),
            (Some(1), b"", "could not parse path"),
        ] {
            assert!(refused(code, stdout, stderr, LOCK).is_err());
        }
    }

    #[test]
    fn placement_and_acknowledgement_vectors_are_fixed() {
        let bucket = |bytes| {
            let key = digest(bytes);
            let first = u8::from_str_radix(&key.hash[..2], 16).unwrap();
            let second = u8::from_str_radix(&key.hash[2..4], 16).unwrap();
            u16::from_le_bytes([first, second])
        };
        assert_eq!(bucket(b"anchor"), 49017);
        assert_eq!(bucket(b"portable"), 59137);
        assert_eq!(b"portable".len(), 8);
    }
}

const LOCK: &[&str] = &["WouldBlock", "Resource temporarily unavailable"];

fn command(fixture: &Fixture) -> Command {
    let mut cmd = fixture.command();
    cmd.env("FORGE_MAX_BYTES", "65536")
        .env("FORGE_MAX_OBJECTS", "32")
        .env("FORGE_MAX_PARTS", "128");
    cmd
}

pub(crate) async fn capture(mut cmd: Command, deadline: Instant) -> Result<Output> {
    let description = format!("{cmd:?}");
    tokio::task::spawn_blocking(move || {
        super::super::process::output_child_until(&mut cmd, COMMAND, deadline, 4096)
    })
    .await?
    .map_err(|error| format!("{description}: {error}").into())
}

fn rejected(output: &Output, expectations: &[&str]) -> Result<()> {
    refused(
        output.status.code(),
        &output.stdout,
        &String::from_utf8_lossy(&output.stderr),
        expectations,
    )
}

fn success(output: Output) -> Result<String> {
    if !output.status.success() {
        return Err(format!("unexpected command exit: {output:?}").into());
    }
    Ok(String::from_utf8(output.stdout)?)
}

async fn stop(mut service: Service, crash: bool) -> Result<()> {
    let address = service.ready.address;
    let exit = tokio::task::spawn_blocking(move || {
        if crash {
            service.crash(EXIT)
        } else {
            service.terminate(EXIT)
        }
    })
    .await??;
    if (crash && exit.status.signal() == Some(9)) || (!crash && exit.status.success()) {
        Ok(())
    } else {
        Err(format!("unexpected exit at {address}: {exit:?}").into())
    }
}

fn start_owner(fixture: &Fixture, dir: &Path, port: u16) -> Result<Service> {
    let mut cmd = command(fixture);
    cmd.arg(dir).arg(port.to_string());
    let service = fixture.start(cmd)?;
    if port != 0 && service.ready.address.port() != port {
        return Err(format!("owner did not bind port {port}").into());
    }
    Ok(service)
}

fn start_router(fixture: &Fixture, actions: &Path, port: u16, groups: &[&str]) -> Result<Service> {
    let mut cmd = command(fixture);
    cmd.arg("cluster")
        .arg(actions)
        .arg(port.to_string())
        .args(groups);
    let service = fixture.start(cmd)?;
    if port != 0 && service.ready.address.port() != port {
        return Err(format!("router did not bind port {port}").into());
    }
    Ok(service)
}

fn read(path: &Path) -> Result<Vec<u8>> {
    if !fs::symlink_metadata(path)?.is_file() {
        return Err(format!("expected a regular fixture file: {}", path.display()).into());
    }
    let mut data = Vec::new();
    File::open(path)?
        .take((1 << 20) + 1)
        .read_to_end(&mut data)?;
    if data.len() > 1 << 20 {
        return Err(format!("fixture file exceeded 1 MiB: {}", path.display()).into());
    }
    Ok(data)
}

fn segment(dir: &Path) -> Result<Vec<u8>> {
    read(&dir.join("payload.v1.seg"))
}

fn equals<T: PartialEq + std::fmt::Debug>(got: T, expected: T, stage: &str) -> Result<()> {
    if got != expected {
        return Err(format!("{stage}: got {got:?}, expected {expected:?}").into());
    }
    Ok(())
}

async fn verify_action(
    client: &Client,
    key: &Digest,
    action: &ActionResult,
    items: &[&Blob],
) -> Result<()> {
    let actual = client.action(key).await?;
    let outputs = |a: ActionResult| {
        a.output_files
            .into_iter()
            .map(|file| (file.path, file.digest))
            .collect::<Vec<_>>()
    };
    equals(
        outputs(actual),
        outputs(action.clone()),
        "routed action outputs",
    )?;
    client.read(items, &[]).await
}

pub(super) async fn exercise(fixture: &Fixture) -> Result<()> {
    let capture = |cmd| capture(cmd, fixture.deadline);
    let dirs = (0..6)
        .map(|i| fixture.root.store(&format!("owner-{i}")))
        .collect::<std::io::Result<Vec<_>>>()?;
    let (old, incoming) = dirs.split_at(3);
    let actions = fixture.root.store("actions")?;
    let mut owners = old
        .iter()
        .map(|dir| start_owner(fixture, dir, 0))
        .collect::<Result<Vec<_>>>()?;
    let ports = owners
        .iter()
        .map(|s| s.ready.address.port())
        .collect::<Vec<_>>();
    let group = |ports: &[u16]| {
        ports
            .iter()
            .map(u16::to_string)
            .collect::<Vec<_>>()
            .join(",")
    };
    let first = group(&ports);
    let router = start_router(fixture, &actions, 0, &[&first])?;
    let router_port = router.ready.address.port();
    let cas = Client::connect(&router).await?;
    let [anchor, portable, victim] =
        [b"anchor".as_slice(), b"portable", b"tail only"].map(|bytes| Blob::new(bytes.to_vec()));
    let items = [&anchor, &portable];
    let key = digest(b"maintenance replay");
    let action = ActionResult {
        output_files: items
            .iter()
            .enumerate()
            .map(|(index, blob)| OutputFile {
                path: format!("{index}.o"),
                digest: Some(blob.digest.clone()),
                ..Default::default()
            })
            .collect(),
        ..Default::default()
    };
    cas.put(&items).await?;
    cas.update(&key, &action).await?;
    verify_action(&cas, &key, &action, &items).await?;
    let original = old
        .iter()
        .map(|dir| segment(dir))
        .collect::<Result<Vec<_>>>()?;

    let owner = owners.remove(0);
    let direct = Client::connect(&owner).await?;
    direct.put(&[&victim]).await?;
    let with_victim = [original[0].as_slice(), &victim.bytes].concat();
    equals(segment(&old[0])?, with_victim.clone(), "owner tail append")?;

    let evict = || {
        let mut cmd = command(fixture);
        cmd.args(["maintenance", "evict"])
            .arg(&old[0])
            .arg(&victim.digest.hash);
        cmd
    };
    let mut competing = command(fixture);
    competing
        .arg(&old[0])
        .arg("0")
        .env("FORGE_RETENTION", "fifo");
    let all_items = [&anchor, &portable, &victim];
    let (competing, eviction, readback) = tokio::join!(
        capture(competing),
        capture(evict()),
        direct.read(&all_items, &[])
    );
    rejected(&competing?, LOCK)?;
    rejected(&eviction?, LOCK)?;
    readback?;
    equals(
        segment(&old[0])?,
        with_victim,
        "refusals preserved the tail",
    )?;

    let reserved = (0..3)
        .map(|_| TcpListener::bind((Ipv4Addr::LOCALHOST, 0)))
        .collect::<std::io::Result<Vec<_>>>()?;
    let add_ports = reserved
        .iter()
        .map(|listener| listener.local_addr().map(|addr| addr.port()))
        .collect::<std::io::Result<Vec<_>>>()?;
    let unique = ports
        .iter()
        .copied()
        .chain([router_port])
        .chain(add_ports.iter().copied())
        .collect::<std::collections::BTreeSet<_>>();
    equals(unique.len(), 7, "seven distinct fixture ports")?;
    drop(direct);
    stop(owner, false).await?;
    equals(
        success(capture(evict()).await?)?.trim(),
        format!(
            "evicted=1 invalidations=0 reclaimed_bytes={}",
            victim.bytes.len()
        )
        .as_str(),
        "tail eviction report",
    )?;
    equals(
        segment(&old[0])?,
        original[0].clone(),
        "tail eviction segment bytes",
    )?;

    let second = group(&add_ports);
    let grow = || {
        let mut cmd = command(fixture);
        cmd.arg("grow")
            .arg(&actions)
            .args(["1", &second])
            .args(&dirs);
        cmd
    };
    let placement = actions.join("placement.v1");
    let membership = actions.join("members.v1");
    let original_placement = read(&placement)?;
    let original_membership = read(&membership)?;
    let check_unchanged = || -> Result<()> {
        equals(
            read(&placement)?,
            original_placement.clone(),
            "placement before cutover",
        )?;
        equals(
            read(&membership)?,
            original_membership.clone(),
            "membership before cutover",
        )?;
        equals(
            old.iter()
                .map(|dir| segment(dir))
                .collect::<Result<Vec<_>>>()?,
            original.clone(),
            "segments before cutover",
        )?;
        for dir in incoming {
            if fs::read_dir(dir)?.next().is_some() {
                return Err(format!("refused cutover populated {}", dir.display()).into());
            }
        }
        Ok(())
    };
    for service in owners {
        stop(service, false).await?;
    }
    let mut plan = command(fixture);
    plan.arg("plan-growth").arg(&actions).arg("1");
    let plan = success(capture(plan).await?)?;
    if !plan.starts_with("generation=1 weights=[1, 1] moved_buckets=32768 ") {
        return Err(format!("wrong growth plan: {plan:?}").into());
    }
    let mut contender = command(fixture);
    contender.arg("cluster").arg(&actions).args(["0", &first]);
    rejected(&capture(contender).await?, LOCK)?;
    let mut wrong_role = command(fixture);
    wrong_role.arg(&actions).arg("0");
    rejected(
        &capture(wrong_role).await?,
        &["use cluster mode for an action directory"],
    )?;
    rejected(&capture(grow()).await?, LOCK)?;
    check_unchanged()?;
    drop(cas);
    stop(router, true).await?;

    let owner = start_owner(fixture, &old[0], ports[0])?;
    let direct = Client::connect(&owner).await?;
    direct.read(&items, &[&victim]).await?;
    rejected(&capture(grow()).await?, LOCK)?;
    check_unchanged()?;
    direct.read(&items, &[&victim]).await?;
    drop(direct);
    stop(owner, true).await?;

    let (left, right) = tokio::join!(capture(grow()), capture(grow()));
    let (left, right) = (left?, right?);
    let (winner, loser) = if left.status.success() {
        (left, right)
    } else {
        (right, left)
    };
    equals(success(winner)?.trim(), GROWTH, "single growth report")?;
    rejected(
        &loser,
        &[
            "WouldBlock",
            "Resource temporarily unavailable",
            "expected all current directories",
        ],
    )?;
    let mut inspect = command(fixture);
    inspect.arg("inspect-cluster").arg(&actions);
    equals(success(capture(inspect).await?)?.trim(),
        format!("generation=2\ngroup=0 ports={first} weight=1 buckets=32768\ngroup=1 ports={second} weight=1 buckets=32768").as_str(),
        "published topology")?;
    equals(
        read(&placement)?,
        original_placement,
        "original base placement",
    )?;
    equals(
        old.iter()
            .map(|dir| segment(dir))
            .collect::<Result<Vec<_>>>()?,
        original,
        "original payloads after growth",
    )?;
    for dir in incoming {
        equals(
            segment(dir)?,
            portable.bytes.clone(),
            "added owner byte-exact payload",
        )?;
    }
    let mut owners = old
        .iter()
        .zip(ports)
        .map(|(dir, port)| start_owner(fixture, dir, port))
        .collect::<Result<Vec<_>>>()?;
    drop(reserved);
    for (dir, port) in incoming.iter().zip(add_ports) {
        owners.push(start_owner(fixture, dir, port)?);
    }
    let router = start_router(fixture, &actions, router_port, &[&first, &second])?;
    let cas = Client::connect(&router).await?;
    verify_action(&cas, &key, &action, &items).await?;
    for (index, service) in owners.iter().enumerate() {
        let direct = Client::connect(service).await?;
        if index < 3 {
            direct.read(&items, &[&victim]).await?;
        } else {
            direct.read(&[&portable], &[&anchor, &victim]).await?;
        }
    }
    drop(cas);
    stop(router, false).await?;
    for owner in owners {
        stop(owner, false).await?;
    }
    println!(
        "Maintenance fences passed owner and action-directory contention, lock release and one intact growth"
    );
    Ok(())
}
