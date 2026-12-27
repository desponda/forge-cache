//! Opt-in fixed-shard Bazel evidence across a post-hit CAS process loss.
#![cfg(target_os = "linux")]

#[path = "disposable_deferred/bazel.rs"]
mod bazel;
#[path = "../examples/forge-verify/process.rs"]
#[allow(dead_code)]
mod process;
#[path = "disposable_deferred/relay.rs"]
mod relay;
#[path = "support/restart_ports.rs"]
mod restart_ports;
#[allow(dead_code)]
mod support;
#[allow(dead_code, clippy::doc_lazy_continuation)]
mod wire {
    tonic::include_proto!("api");
}
mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}
#[allow(dead_code)]
#[path = "cluster_contract/wire_client.rs"]
mod wire_client;

use std::{
    env, fs, io,
    net::{SocketAddr, TcpStream},
    os::unix::process::ExitStatusExt as _,
    path::Path,
    process::Command,
    time::Duration,
};
use support::{Service, TestRoot};
use tonic::Code;
use wire::build::bazel::remote::execution::v2 as api;
use wire_client::{Blob, Client, digest};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
const START: Duration = Duration::from_secs(15);
const RPC: Duration = Duration::from_secs(6);

fn command(verb: &str) -> Command {
    let mut child = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    child.env_clear().env("TOKIO_WORKER_THREADS", "2").arg(verb);
    child
}

fn setup(child: &mut Command) -> Result<String> {
    let output = process::output(child, START, 4096)?;
    if !output.status.success() || !output.stderr.is_empty() {
        return Err(format!("{child:?}: {output:?}").into());
    }
    Ok(String::from_utf8(output.stdout)?)
}

fn pin(dir: &Path, port: u16) -> Result<String> {
    let output = setup(command("prepare-member").arg(dir))?;
    let Some(pin) = output.strip_suffix('\n') else {
        return Err("prepare-member did not print a single pin".into());
    };
    if pin.len() != 64
        || !pin.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
        || pin.bytes().all(|b| b == b'0')
    {
        return Err("invalid member pin".into());
    }
    Ok(format!("{port}={pin}"))
}

fn shards(root: &TestRoot, protected: bool) -> Result<(Service, Service, [Service; 2])> {
    let [cas, left, right] = restart_ports::reserve()?;
    let cas_port = cas.local_addr()?.port();
    let action_ports = [left.local_addr()?.port(), right.local_addr()?.port()];
    let cas_dir = root.store("cas")?;
    let action_dirs = [root.store("ac-left")?, root.store("ac-right")?];
    let layout = root.path().join("layout");
    let actions = [
        pin(&action_dirs[0], action_ports[0])?,
        pin(&action_dirs[1], action_ports[1])?,
    ];
    setup(
        command("disposable-layout")
            .arg(&layout)
            .arg(pin(&cas_dir, cas_port)?)
            .arg(actions.join(",")),
    )?;
    let mut stores = Vec::new();
    for ((dir, port), socket) in action_dirs.iter().zip(action_ports).zip([left, right]) {
        setup(
            command("disposable-bind")
                .arg(&layout)
                .arg(port.to_string())
                .arg(dir),
        )?;
        restart_ports::release(socket);
        let mut child = command("disposable-actions");
        child.arg(&layout).arg(port.to_string()).arg(dir);
        stores.push(root.start(child, START)?);
    }
    restart_ports::release(cas);
    let mut owner = root.owner(&cas_dir, cas_port);
    owner
        .env_clear()
        .env("TOKIO_WORKER_THREADS", "2")
        .env("FORGE_REQUIRE_EXISTING_STORE", "1");
    let owner = root.start(owner, START)?;
    let mut edge = command("disposable-edge");
    edge.arg(layout).arg("0");
    if protected {
        edge.env("FORGE_DISPOSABLE_HANDOFF", "1");
    }
    Ok((
        owner,
        root.start(edge, START)?,
        stores.try_into().ok().unwrap(),
    ))
}

async fn arm(protected: bool, executable: &Path) -> Result<()> {
    let root = TestRoot::new()?;
    let (mut owner, edge, _authorities) = shards(&root, protected)?;
    let endpoint = edge.ready.address.into();
    let lab = bazel::Lab::new(&root, executable)?;
    let bytes = vec![0; 8192];
    let seed = lab.build("seed", endpoint, true).await??;
    lab.verify("seed", seed, false, &bytes)?;
    Client::new(&owner)
        .read(&[&Blob::new(&bytes)], &[Code::Ok])
        .await;

    let relay = relay::Relay::start(endpoint, digest(&bytes)).await?;
    let hold = lab.scratch.join("gate/hold");
    fs::File::create_new(&hold)?;
    let mut build = lab.build("deferred", relay.address, false);
    let entered = lab.scratch.join("gate/entered");
    let ordered_cut = tokio::select! {
        result = &mut build => {
            fs::remove_file(&hold)?;
            return Err(format!("Bazel exited before owner loss: {result:?}").into());
        }
        gate = relay.await_hit(&entered) => gate,
    };
    let cut = ordered_cut.and_then(|()| {
        let addr = owner.ready.address;
        let exit = owner.crash(START)?;
        if exit.status.signal() != Some(9) {
            return Err(format!("CAS did not exit by SIGKILL: {exit:?}").into());
        }
        match TcpStream::connect_timeout(&addr.into(), RPC) {
            Err(error) if error.kind() == io::ErrorKind::ConnectionRefused => relay.release(),
            result => Err(format!("CAS did not refuse a fresh dial: {result:?}").into()),
        }
    });
    // Release and join even on a failed ordering witness.
    let unhold = fs::remove_file(hold);
    let result = build.await;
    cut?;
    unhold?;
    let output = result??;
    let outcome = relay.outcome()?;
    if protected {
        assert_eq!(outcome, relay::Download::Exact);
        lab.verify("deferred", output, true, &bytes)?;
        println!("protected: exact deferred remote hit after CAS exit");
    } else {
        assert_eq!(outcome, relay::Download::Missing);
        if output.status.success() {
            lab.verify("deferred", output, false, &bytes)?;
            println!("control: {outcome:?}, Bazel recovered by local execution");
        } else {
            let expected = digest(&bytes);
            let missing = format!("Missing digest: {}/{}", expected.hash, expected.size_bytes);
            let stderr = String::from_utf8_lossy(&output.stderr);
            if output.status.code() != Some(39)
                || !stderr.lines().any(|line| {
                    line.contains("Executing genrule //:consume failed:")
                        && line.contains(&missing)
                        && line.ends_with("/payload.bin")
                })
            {
                return Err(format!("unexpected control failure: {output:?}").into());
            }
            println!("control: {outcome:?}, Bazel exited 39, {missing}");
        }
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires trusted local standalone Bazel 7.6.1 via FORGE_TEST_BAZEL"]
async fn disposable_same_edge_deferred_owner_loss() -> Result<()> {
    let executable = env::var_os("FORGE_TEST_BAZEL").ok_or("set FORGE_TEST_BAZEL")?;
    let executable = Path::new(&executable);
    arm(false, executable).await?;
    arm(true, executable).await
}
