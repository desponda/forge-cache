//! Process-level configuration and default-off router RAM checks.
#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

#[allow(dead_code)]
#[path = "router_recovery/client.rs"]
mod client;
#[allow(dead_code)]
#[path = "telemetry/http.rs"]
mod http;
#[allow(dead_code)]
mod support;

#[allow(dead_code, clippy::doc_lazy_continuation)]
mod wire {
    tonic::include_proto!("api");
}
mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

use client::Client;
use sha2::{Digest as _, Sha256};
use std::{
    fs,
    io::ErrorKind,
    net::{Ipv4Addr, TcpListener},
    process::Command,
    time::Duration,
};
use support::{Service, TestRoot};
use tokio::time::timeout;
use wire::build::bazel::remote::execution::v2::Digest;

const START: Duration = Duration::from_secs(8);
const CONNECT: Duration = Duration::from_secs(3);
const CALL: Duration = Duration::from_secs(8);
const BYTES: &str = "FORGE_FRONTEND_RAM_BYTES";
const ADMISSION: &str = "FORGE_FRONTEND_RAM_ADMISSION";
const COALESCE: &str = "FORGE_FRONTEND_RAM_COALESCE";
const FRONTEND_METRICS: &str = "FORGE_FRONTEND_METRICS_PORT";

fn command() -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    command.env_clear();
    command
}

fn refused(root: &TestRoot, command: Command, setting: &str, message: &str) {
    let error = match root.start(command, START) {
        Ok(_) => panic!("{setting} unexpectedly allowed startup"),
        Err(error) => error,
    };
    assert!(error.cleanup_error.is_none(), "{error}");
    let exit = error
        .exit
        .expect("invalid configuration must exit before readiness");
    assert_eq!(exit.status.code(), Some(1), "{exit:?}");
    assert!(exit.stdout.is_empty(), "{exit:?}");
    assert!(
        exit.stderr.contains(setting) && exit.stderr.contains(message),
        "{exit:?}"
    );
}

fn catalog_config(voters: [u16; 3], owners: [u16; 3]) -> Vec<u8> {
    // The bootstrap format is documented in catalog/config.rs. A valid
    // strict config is required to reach the serving router's RAM parser.
    let mut bytes = b"forge-catalog-config-v1\0".to_vec();
    bytes.extend(71u64.to_le_bytes());
    bytes.extend(1u64.to_le_bytes());
    for (id, port) in [91u64, 92, 93].into_iter().zip(voters) {
        bytes.extend(id.to_le_bytes());
        bytes.extend(port.to_le_bytes());
    }
    bytes.push(1);
    for (id, port) in [1, 2, 3].into_iter().zip(owners) {
        bytes.extend(port.to_le_bytes());
        bytes.extend([id; 32]);
    }
    let checksum = Sha256::digest(&bytes);
    bytes.extend(checksum);
    bytes
}

#[test]
fn invalid_router_settings_refuse_before_creating_files_or_contacting_peers() {
    let root = TestRoot::new().unwrap();
    let actions = root.store("actions").unwrap();
    let catalog = root.store("catalog").unwrap();
    let listeners = std::array::from_fn::<_, 9, _>(|_| {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        listener.set_nonblocking(true).unwrap();
        listener
    });
    let [v1, v2, v3, a, b, c, x, y, z] = listeners
        .each_ref()
        .map(|listener| listener.local_addr().unwrap().port());
    let config = catalog_config([v1, v2, v3], [a, b, c]);
    let config_path = catalog.join("catalog.conf");
    fs::write(&config_path, &config).unwrap();

    for (setting, value, diagnostic) in [
        (BYTES, "268435457", "must be between"),
        (ADMISSION, "third-hit", "must be first-hit or second-hit"),
        (COALESCE, "2", "must be 0 or 1"),
        ("FORGE_LOCAL_VERIFY", "2", "must be 0 or 1"),
        (FRONTEND_METRICS, "0", "unsupported"),
    ] {
        let local = root.router(&actions, 0, &[[a, b, c]]);
        let mut quorum = command();
        quorum.arg("quorum-router").arg(&config_path).arg("0");
        for mut process in [local, quorum] {
            if matches!(setting, ADMISSION | COALESCE) {
                process.env(BYTES, "0");
            }
            process.env(setting, value);
            refused(&root, process, setting, diagnostic);
        }
        assert!(fs::read_dir(&actions).unwrap().next().is_none());
        assert_eq!(fs::read(&config_path).unwrap(), config);
    }

    let fresh_config = catalog.join("must-not-exist.conf");
    let voters = format!("{v1},{v2},{v3}");
    let owners = format!("{a},{b},{c}");
    let target = format!("{x},{y},{z}");
    let target = target.as_str();
    for (verb, args, setting, value) in [
        (
            "quorum-init",
            &[voters.as_str(), owners.as_str()][..],
            BYTES,
            "0",
        ),
        ("quorum-status", &[][..], ADMISSION, "first-hit"),
        ("quorum-prepare", &["1", "1", target][..], COALESCE, "0"),
        ("quorum-grow", &["1", "1", target][..], BYTES, "1"),
        (
            "quorum-abort",
            &["1", "1", target, "2"][..],
            ADMISSION,
            "second-hit",
        ),
        ("quorum-resume", &["1", "1", target, "2"][..], COALESCE, "1"),
    ] {
        let path = if verb == "quorum-init" {
            &fresh_config
        } else {
            &config_path
        };
        let mut process = command();
        process.arg(verb).arg(path).args(args).env(setting, value);
        refused(&root, process, setting, "requires a serving quorum router");
        assert!(!fresh_config.exists(), "{verb} created a bootstrap file");
        assert_eq!(fs::read(&config_path).unwrap(), config, "{verb}");
    }
    assert_eq!(fs::read_dir(&catalog).unwrap().count(), 1);
    for listener in listeners {
        assert_eq!(listener.accept().unwrap_err().kind(), ErrorKind::WouldBlock);
    }
}

#[test]
fn plain_quorum_router_accepts_local_verification_policy_values() {
    let root = TestRoot::new().unwrap();
    let config = root.path().join("missing-catalog.conf");
    for value in ["0", "1"] {
        let mut process = command();
        process
            .arg("quorum-router")
            .arg(&config)
            .arg("0")
            .env("FORGE_LOCAL_VERIFY", value);
        let error = root
            .start(process, START)
            .err()
            .expect("missing bootstrap should stop the router after policy parsing");
        assert!(error.cleanup_error.is_none(), "{error}");
        let exit = error
            .exit
            .expect("invalid bootstrap must exit before readiness");
        assert_eq!(exit.status.code(), Some(1), "{exit:?}");
        assert!(exit.stdout.is_empty(), "{exit:?}");
        assert!(
            exit.stderr.contains("No such file or directory"),
            "{value}: {exit:?}"
        );
        assert!(
            !exit.stderr.contains("FORGE_LOCAL_VERIFY"),
            "{value}: local verification was refused: {exit:?}"
        );
        assert!(!config.exists());
    }
}

struct Blob {
    label: &'static str,
    data: Vec<u8>,
    digest: Digest,
}

impl Blob {
    fn resource(&self) -> String {
        format!("blobs/{}/{}", self.digest.hash, self.digest.size_bytes)
    }
}

fn stop(mut service: Service) {
    let exit = service.terminate(START).expect("stop fixture service");
    assert!(exit.status.success(), "{exit:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn default_and_zero_ram_allow_cluster_reopen_and_leave_reads_uncached() {
    let root = TestRoot::new().unwrap();
    let actions = root.store("actions").unwrap();
    let owners = std::array::from_fn::<_, 3, _>(|slot| {
        let dir = root.store(&format!("owner-{slot}")).unwrap();
        root.start(root.owner(&dir, 0), START).expect("owner ready")
    });
    let ports = owners.each_ref().map(|owner| owner.ready.address.port());
    let data = b"persisted bytes while router RAM is off".to_vec();
    let blob = Blob {
        label: "default-off fixture",
        digest: Digest {
            hash: format!("{:x}", Sha256::digest(&data)),
            size_bytes: data.len() as i64,
        },
        data,
    };
    for reopen in [false, true] {
        let mut process = if reopen {
            let mut process = command();
            process
                .arg("cluster-current")
                .arg(&actions)
                .arg("0")
                .env(BYTES, "0")
                .env(ADMISSION, "second-hit")
                .env(COALESCE, "1");
            process
        } else {
            root.router(&actions, 0, &[ports])
        };
        process.env("FORGE_INVENTORY_PORT", "0");
        let router = root
            .start(process, START)
            .expect("disabled RAM router ready");
        let client = Client::connect(router.ready.address).await;
        if !reopen {
            timeout(CALL, client.put_batch(&[&blob]))
                .await
                .unwrap()
                .unwrap();
        }
        for _ in 0..2 {
            timeout(CALL, client.stream(&blob, 0, 0))
                .await
                .unwrap()
                .unwrap();
        }
        let report = http::scrape(router.ready.inventory.expect("inventory endpoint")).await;
        assert!(!report.contains("forge_cache_frontend_ram_"));
        let attempts: Vec<u64> = report
            .lines()
            .filter(|line| line.starts_with("forge_mirror_read_attempts_total{group=\"0\",peer="))
            .map(|line| line.split_once(' ').unwrap().1.parse().unwrap())
            .collect();
        assert_eq!(attempts.len(), 3);
        assert_eq!(attempts.into_iter().sum::<u64>(), 2);
        drop(client);
        stop(router);
    }
    owners.into_iter().for_each(stop);
}
