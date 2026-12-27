//! Measure streamed versus owner-local action dependency validation.
#![forbid(unsafe_code)]

mod large;
#[allow(dead_code)]
#[path = "../ram-load/local.rs"]
mod local;
#[allow(dead_code)]
#[cfg_attr(test, allow(clippy::byte_char_slices, clippy::sliced_string_as_bytes))]
#[path = "../quorum-drill/relay.rs"]
mod owner_relay;
mod procfs;
mod shared;
mod traffic;
mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}
#[allow(clippy::doc_lazy_continuation)] // Upstream protobuf comments.
pub mod wire {
    include!(concat!(env!("OUT_DIR"), "/api.rs"));
}

use forge_service::store::Store;
use local::{Server, TrialDir};
use procfs::Sample;
use serde_json::json;
use std::{
    env,
    ffi::OsString,
    fs,
    path::Path,
    process::{Command, Stdio},
    sync::Arc,
    time::Duration,
};
use tokio::{
    signal::unix::{SignalKind, signal},
    time::timeout,
};
use traffic::{Action, Blob, Op};
use wire::build::bazel::remote::execution::v2 as api;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;
const MAX_BYTES: u64 = 24 << 20;
const MAX_OBJECTS: u64 = 64;
const MAX_PARTS: u64 = 4096;
const TRIAL_LIMIT: Duration = Duration::from_secs(40);
const RUN_LIMIT: Duration = Duration::from_secs(240);
const FILE_SEED: u64 = 0x4911_2b6b_2b3f_4344;
const LOG_SEED: u64 = 0xfe3b_840f_ee2a_f298;

fn open(path: &Path) -> Result<Store> {
    Ok(Store::open(path, MAX_BYTES, MAX_OBJECTS, MAX_PARTS)?)
}

fn command(binary: &Path, root: &Path, local_verify: bool) -> Command {
    let mut command = Server::command(binary, root);
    command
        .stderr(Stdio::null())
        .env("FORGE_MAX_BYTES", MAX_BYTES.to_string())
        .env("FORGE_MAX_OBJECTS", MAX_OBJECTS.to_string())
        .env("FORGE_MAX_PARTS", MAX_PARTS.to_string());
    if local_verify {
        command.env("FORGE_LOCAL_VERIFY", "1");
    }
    command
}

fn verify_copies(paths: &[std::path::PathBuf; 3], blobs: &[Blob; 2]) -> Result<()> {
    for (slot, path) in paths.iter().enumerate() {
        let store = Store::open_existing(path, MAX_BYTES, MAX_OBJECTS, MAX_PARTS)?;
        for blob in blobs {
            if store
                .get(blob.key, blob.digest.size_bytes as u64)?
                .as_deref()
                != Some(blob.bytes.as_slice())
            {
                return Err(format!("owner {slot} failed exact post-trial CAS read").into());
            }
        }
    }
    Ok(())
}

async fn trial(
    binary: &Path,
    blobs: &[Blob; 2],
    actions: &[Action],
    pair: usize,
    local_verify: bool,
    isolated_loopback: bool,
) -> Result<()> {
    let root = Arc::new(TrialDir::new()?);
    let paths = std::array::from_fn::<_, 3, _>(|i| root.0.join(format!("owner-{i}")));
    for path in &paths {
        fs::create_dir(path)?;
        let mut store = open(path)?;
        for blob in blobs {
            store.put(blob.key, &blob.bytes)?;
        }
    }
    let mut owners = Vec::new();
    let mut ports = [0; 3];
    for (path, port) in paths.iter().zip(&mut ports) {
        let mut child = command(binary, &root.0, local_verify);
        child.arg(path).arg("0");
        let (server, address, _) = Server::start(child, &root, None).await?;
        owners.push(server);
        *port = address.port();
    }
    let authority = root.0.join("authority");
    fs::create_dir(&authority)?;
    let mut child = command(binary, &root.0, local_verify);
    let [a, b, c] = ports;
    child
        .env("FORGE_MIRROR_ACKS", "3")
        .arg("cluster")
        .arg(authority)
        .arg("0")
        .arg(format!("{a},{b},{c}"));
    let (mut router, address, _) = Server::start(child, &root, None).await?;
    let mut client = traffic::connect(address).await?;
    let pids = [
        router.pid(),
        owners[0].pid(),
        owners[1].pid(),
        owners[2].pid(),
    ];
    let start = Sample::capture(pids, isolated_loopback)?;
    traffic::warm(
        &mut client,
        &Action::new(0, &blobs[0].digest, &blobs[1].digest),
    )
    .await?;
    let before = Sample::capture(pids, isolated_loopback)?;
    let publish = traffic::measure(&mut client, actions, Op::Publish).await;
    let middle = Sample::capture(pids, isolated_loopback)?;
    let lookup = traffic::measure(&mut client, actions, Op::Lookup).await;
    let after = Sample::capture(pids, isolated_loopback)?;
    let probe = traffic::missing_probe(&mut client, &blobs[0].digest).await;

    router.running()?;
    router.stop().await?;
    for mut owner in owners {
        owner.running()?;
        owner.stop().await?;
    }
    verify_copies(&paths, blobs)?;
    let valid = publish.complete && lookup.complete && probe.is_ok();
    println!(
        "{}",
        json!({
            "type": "trial", "pair": pair, "local_verify_requested": local_verify,
        "publish": {"traffic": publish.report, "resources": middle.since(&before)?},
            "lookup": {"traffic": lookup.report, "resources": after.since(&middle)?},
            "warmup_resources": before.since(&start)?,
            "missing_probe_error": probe.err().map(|error| error.to_string()),
            "verified_owner_copies": 6, "valid": valid,
        })
    );
    if !valid {
        return Err("action validation trial failed".into());
    }
    Ok(())
}

async fn run(binary: &Path, quick: bool, loopback_requested: bool) -> Result<()> {
    let (pairs, count) = if quick { (1, 4) } else { (5, 16) };
    let blobs = [Blob::new(FILE_SEED), Blob::new(LOG_SEED)];
    assert_ne!(blobs[0].key, blobs[1].key);
    let actions: Vec<_> = (1..=count)
        .map(|id| Action::new(id, &blobs[0].digest, &blobs[1].digest))
        .collect();
    let isolated_loopback = loopback_requested && procfs::loopback().is_some();
    println!(
        "{}",
        json!({
            "type": "workload", "version": "verify-load-v1", "pairs": pairs, "actions": count,
            "binary_sha256": local::binary_hash(binary)?, "host": local::machine(),
            "strict_acks": 3, "clients": 1, "dependency_bytes_each": traffic::BYTES, "distinct_dependencies": 2,
            "seeds": [format!("0x{FILE_SEED:016x}"), format!("0x{LOG_SEED:016x}")],
            "fixture_digests": blobs.iter().map(|blob| blob.digest.hash.as_str()).collect::<Vec<_>>(),
            "loopback_requested": loopback_requested, "loopback_available": isolated_loopback,
        })
    );
    for pair in 0..pairs {
        for local_verify in [pair % 2 != 0, pair % 2 == 0] {
            timeout(
                TRIAL_LIMIT,
                trial(
                    binary,
                    &blobs,
                    &actions,
                    pair + 1,
                    local_verify,
                    isolated_loopback,
                ),
            )
            .await
            .map_err(|_| {
                format!(
                    "trial deadline: pair {} local verifier {local_verify}",
                    pair + 1
                )
            })??;
        }
    }
    Ok(())
}

const USAGE: &str = "usage: verify-load FORGE_SERVICE [--quick] [--isolated-loopback]
\
                     verify-load FORGE_SERVICE --shared ETCD ETCDCTL --isolated-loopback [--quick]
\
                     verify-load FORGE_SERVICE --large BYTES [--quick] [--isolated-loopback | --no-tcp-proxy] [--parallel-owners]
\
                     verify-load FORGE_SERVICE --shared-large BYTES ETCD ETCDCTL --isolated-loopback [--quick | --repair-proof streamed|compact]";

struct Arguments {
    binary: OsString,
    quick: bool,
    loopback: bool,
    large_controls: large::Controls,
    shared_tools: Option<[OsString; 2]>,
    shared_large: Option<(usize, [OsString; 2])>,
    repair_proof: Option<shared::repair_trial::Proof>,
    large_size: Option<usize>,
}

fn parse_arguments(mut args: impl Iterator<Item = OsString>) -> Result<Arguments> {
    let binary = args.next().ok_or(USAGE)?;
    let (mut quick, mut loopback) = (false, false);
    let mut large_controls = large::Controls::default();
    let mut shared_tools = None;
    let mut shared_large = None;
    let mut repair_proof = None;
    let mut large_size = None;
    while let Some(arg) = args.next() {
        match arg.to_str() {
            Some("--quick") if !quick => quick = true,
            Some("--isolated-loopback") if !loopback => loopback = true,
            Some("--no-tcp-proxy") if !large_controls.no_tcp_proxy => {
                large_controls.no_tcp_proxy = true;
            }
            Some("--parallel-owners") if !large_controls.parallel_owners => {
                large_controls.parallel_owners = true;
            }
            Some("--large") if large_size.is_none() => {
                large_size = Some(large::size(&args.next().ok_or(USAGE)?)?);
            }
            Some("--shared-large") if shared_large.is_none() => {
                shared_large = Some((
                    large::size(&args.next().ok_or(USAGE)?)?,
                    [args.next().ok_or(USAGE)?, args.next().ok_or(USAGE)?],
                ));
            }
            Some("--repair-proof") if repair_proof.is_none() => {
                repair_proof = Some(shared::repair_trial::Proof::parse(
                    &args.next().ok_or(USAGE)?,
                )?);
            }
            Some("--shared") if shared_tools.is_none() => {
                shared_tools = Some([args.next().ok_or(USAGE)?, args.next().ok_or(USAGE)?]);
            }
            _ => return Err(USAGE.into()),
        }
    }
    if shared_large.is_some()
        && (!loopback
            || large_size.is_some()
            || shared_tools.is_some()
            || large_controls.no_tcp_proxy
            || large_controls.parallel_owners)
    {
        return Err(USAGE.into());
    }
    if large_controls.no_tcp_proxy && (large_size.is_none() || loopback || shared_tools.is_some()) {
        return Err(
            "--no-tcp-proxy requires --large without --isolated-loopback or --shared".into(),
        );
    }
    if large_controls.parallel_owners && (large_size.is_none() || shared_tools.is_some()) {
        return Err("--parallel-owners requires --large without --shared".into());
    }
    if repair_proof.is_some() && (shared_large.is_none() || quick) {
        return Err("--repair-proof requires --shared-large without --quick".into());
    }
    Ok(Arguments {
        binary,
        quick,
        loopback,
        large_controls,
        shared_tools,
        shared_large,
        repair_proof,
        large_size,
    })
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> Result<()> {
    let Arguments {
        binary,
        quick,
        loopback,
        large_controls,
        shared_tools,
        shared_large,
        repair_proof,
        large_size,
    } = parse_arguments(env::args_os().skip(1))?;
    if !cfg!(target_os = "linux") {
        return Err("verify-load requires Linux procfs".into());
    }
    let binary = Path::new(&binary).canonicalize()?;
    if !binary.metadata()?.is_file() {
        return Err("expected a regular forge-service executable".into());
    }
    if shared_tools.is_some() && !loopback {
        return Err("shared verify-load requires an isolated loopback-only namespace".into());
    }
    let run = async {
        if let Some((bytes, [etcd, etcdctl])) = shared_large {
            let tools = shared::Tools::new(etcd, etcdctl)?;
            if let Some(proof) = repair_proof {
                use shared::repair_trial;
                return timeout(
                    repair_trial::LIMIT,
                    repair_trial::run(&binary, &tools, bytes, proof),
                )
                .await?;
            }
            return timeout(
                shared::large_trial::LIMIT,
                shared::large_trial::run(&binary, &tools, bytes, quick),
            )
            .await?;
        }
        match (shared_tools, large_size) {
            (Some(_), Some(_)) => Err(USAGE.into()),
            (Some([etcd, etcdctl]), None) => {
                let tools = shared::Tools::new(etcd, etcdctl)?;
                timeout(shared::RUN_LIMIT, shared::run(&binary, &tools, quick)).await?
            }
            (None, Some(bytes)) => {
                timeout(
                    large::RUN_LIMIT,
                    large::run(&binary, bytes, quick, loopback, large_controls),
                )
                .await?
            }
            (None, None) => timeout(RUN_LIMIT, run(&binary, quick, loopback)).await?,
        }
    };
    let mut terminate = signal(SignalKind::terminate())?;
    tokio::select! {
        result = run => result,
        _ = terminate.recv() => Err("interrupted by SIGTERM".into()),
        result = tokio::signal::ctrl_c() => {
            result?;
            Err("interrupted by SIGINT".into())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(args: &[&str]) -> Result<Arguments> {
        parse_arguments(
            std::iter::once("forge-service")
                .chain(args.iter().copied())
                .map(OsString::from),
        )
    }

    #[test]
    fn large_controls_parse_independently_and_together() {
        let fixture = "134217728";
        let plain = parse(&["--large", fixture]).unwrap();
        assert!(!plain.large_controls.no_tcp_proxy && !plain.large_controls.parallel_owners);

        let direct = parse(&["--no-tcp-proxy", "--large", fixture]).unwrap();
        assert!(direct.large_controls.no_tcp_proxy && !direct.large_controls.parallel_owners);

        let parallel = parse(&[
            "--large",
            fixture,
            "--parallel-owners",
            "--isolated-loopback",
        ])
        .unwrap();
        assert!(!parallel.large_controls.no_tcp_proxy && parallel.large_controls.parallel_owners);
        assert!(parallel.loopback);

        let combined = parse(&[
            "--large",
            fixture,
            "--no-tcp-proxy",
            "--parallel-owners",
            "--quick",
        ])
        .unwrap();
        assert!(combined.large_controls.no_tcp_proxy && combined.large_controls.parallel_owners);
        assert_eq!(combined.large_size, Some(134_217_728));
        assert!(combined.quick);
    }

    #[test]
    fn shared_large_requires_its_own_loopback_mode_and_full_size() {
        let args = ["--shared-large", "16777217", "etcd", "etcdctl"];
        assert!(parse(&args).is_err());
        let mut valid = args.to_vec();
        valid.extend(["--isolated-loopback", "--quick"]);
        let mode = parse(&valid).unwrap();
        assert_eq!(mode.shared_large.unwrap().0, 16_777_217);
        assert!(mode.quick && mode.loopback);
        for extra in [
            &["--large", "16777217"][..],
            &["--shared", "etcd", "etcdctl"],
            &["--parallel-owners"],
            &["--no-tcp-proxy"],
            &args,
        ] {
            let mut both = valid.clone();
            both.extend(extra);
            assert!(parse(&both).is_err());
        }
        valid[1] = "16777216";
        assert!(parse(&valid).is_err());
    }

    #[test]
    fn repair_proof_is_an_explicit_shared_large_arm() {
        use shared::repair_trial::Proof;
        let base = [
            "--shared-large",
            "16777253",
            "etcd",
            "etcdctl",
            "--isolated-loopback",
        ];
        assert_eq!(parse(&base).unwrap().repair_proof, None);
        for (name, proof) in [("streamed", Proof::Streamed), ("compact", Proof::Compact)] {
            let mut valid = base.to_vec();
            valid.extend(["--repair-proof", name]);
            assert_eq!(parse(&valid).unwrap().repair_proof, Some(proof));
            for extra in [&["--quick"][..], &["--repair-proof", name][..]] {
                let mut bad = valid.clone();
                bad.extend(extra);
                assert!(parse(&bad).is_err());
            }
        }
        assert!(parse(&["--repair-proof", "compact"]).is_err());
        let mut bad = base.to_vec();
        bad.extend(["--repair-proof", "auto"]);
        assert!(parse(&bad).is_err());
    }

    #[test]
    fn large_controls_reject_wrong_modes_and_duplicates() {
        for flag in ["--no-tcp-proxy", "--parallel-owners"] {
            assert!(parse(&[flag]).is_err());
            assert!(parse(&["--large", "134217728", flag, flag]).is_err());
            assert!(
                parse(&["--shared", "etcd", "etcdctl", "--large", "134217728", flag,]).is_err()
            );
        }
        assert!(
            parse(&[
                "--large",
                "134217728",
                "--no-tcp-proxy",
                "--isolated-loopback",
            ])
            .is_err()
        );
    }
}
