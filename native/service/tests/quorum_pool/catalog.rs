use super::{CAPTURE, START, child::Managed, process, service, triple};
use crate::support;
use std::{
    env,
    net::{Ipv4Addr, TcpListener},
    path::{Path, PathBuf},
    process::Command,
    time::Duration,
};
use support::{Service, TestRoot};

pub(super) struct Catalog {
    pub(super) config: PathBuf,
    pub(super) owners: Vec<Service>,
    pub(super) endpoints: [u16; 3],
    voters: Vec<Managed>,
}

fn binary(setting: &str) -> PathBuf {
    let path = PathBuf::from(env::var_os(setting).unwrap_or_else(|| panic!("set {setting}")));
    assert!(
        path.is_absolute() && path.is_file(),
        "expected local binary: {path:?}"
    );
    path
}

fn reserve() -> TcpListener {
    TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap()
}

fn endpoint(port: u16) -> String {
    format!("http://127.0.0.1:{port}")
}

impl Catalog {
    pub(super) async fn start(root: &TestRoot) -> Self {
        Self::start_with_quota(root, 16 << 20).await
    }

    pub(super) async fn start_with_restart_ports(root: &TestRoot) -> Self {
        let ports = crate::restart_ports::reserve().expect("reserve restartable owner endpoints");
        Self::start_topology(root, 16 << 20, 1, &[], Some(ports)).await
    }

    // Leave headroom for MVCC history so Forge reaches its own 64 MiB
    // action limit before the test voters reach their storage limit.
    pub(super) async fn start_for_pressure(root: &TestRoot) -> Self {
        Self::start_with_quota(root, 128 << 20).await
    }

    async fn start_with_quota(root: &TestRoot, backend_bytes: u64) -> Self {
        Self::start_topology(root, backend_bytes, 1, &[], None).await
    }

    pub(super) async fn start_for_ram(root: &TestRoot) -> Self {
        Self::start_topology(root, 16 << 20, 2, &[("FORGE_INVENTORY_PORT", "0")], None).await
    }

    pub(super) async fn start_for_capacity(root: &TestRoot) -> Self {
        Self::start_topology(root, 16 << 20, 1, &[("FORGE_PREFILL_SOURCE", "1")], None).await
    }

    async fn start_topology(
        root: &TestRoot,
        backend_bytes: u64,
        groups: usize,
        owner_env: &[(&str, &str)],
        restart_ports: Option<[TcpListener; 3]>,
    ) -> Self {
        let etcd = binary("FORGE_TEST_ETCD");
        let etcdctl = binary("FORGE_TEST_ETCDCTL");
        let reserved: [[TcpListener; 2]; 3] = std::array::from_fn(|_| [reserve(), reserve()]);
        let ports = reserved
            .each_ref()
            .map(|pair| pair.each_ref().map(|s| s.local_addr().unwrap().port()));
        let names = ["v1", "v2", "v3"];
        let topology = names
            .into_iter()
            .zip(ports)
            .map(|(name, [_, peer])| format!("{name}={}", endpoint(peer)))
            .collect::<Vec<_>>()
            .join(",");
        let token = root.path().file_name().unwrap().to_str().unwrap();
        let mut voters = Vec::new();
        for (i, reservation) in reserved.into_iter().enumerate() {
            let [client, peer] = ports[i].map(endpoint);
            let dir = root.store(names[i]).unwrap();
            let mut command = Command::new(&etcd);
            command
                .env_clear()
                .env("GOMAXPROCS", "2")
                .args([
                    "--name",
                    names[i],
                    "--listen-client-urls",
                    &client,
                    "--advertise-client-urls",
                    &client,
                    "--listen-peer-urls",
                    &peer,
                    "--initial-advertise-peer-urls",
                    &peer,
                    "--initial-cluster",
                    &topology,
                    "--initial-cluster-state",
                    "new",
                    "--initial-cluster-token",
                    token,
                    "--log-level",
                    "warn",
                    "--quota-backend-bytes",
                    &backend_bytes.to_string(),
                    "--max-wals",
                    "2",
                    "--max-snapshots",
                    "2",
                    "--data-dir",
                ])
                .arg(dir);
            drop(reservation);
            voters.push(Managed::start(root.path(), names[i], &mut command));
        }

        let endpoints = ports.map(|pair| pair[0]);
        let urls = endpoints.map(endpoint).join(",");
        super::child::until(START, "all three linearizable voters", || {
            for voter in &voters {
                voter.alive();
            }
            let output = process::output(
                Command::new(&etcdctl).env_clear().args([
                    &format!("--endpoints={urls}"),
                    "--dial-timeout=500ms",
                    "--command-timeout=1s",
                    "endpoint",
                    "health",
                ]),
                Duration::from_secs(2),
                CAPTURE,
            )
            .ok()?;
            output.status.success().then_some(())
        })
        .await;

        let mut restart_ports = restart_ports.map(IntoIterator::into_iter);
        let owners: Vec<_> = (0..groups * 3)
            .map(|index| {
                let path = root.store(&format!("owner-{index}")).unwrap();
                let port = restart_ports.as_mut().map_or(0, |ports| {
                    crate::restart_ports::release(ports.next().expect("reserved owner port"))
                });
                let mut command = root.owner(&path, port);
                command.envs(owner_env.iter().copied());
                root.start(command, START).expect("owner readiness")
            })
            .collect();
        let roster = owners
            .as_chunks::<3>()
            .0
            .iter()
            .map(|group| triple(std::array::from_fn(|i| group[i].ready.address.port())));
        let config = root.path().join("quorum.conf");
        let report = process::output(
            service("quorum-init")
                .env("FORGE_MIRROR_ACKS", "2")
                .arg(&config)
                .arg(triple(endpoints))
                .args(roster),
            START,
            CAPTURE,
        )
        .expect("bounded quorum init");
        assert!(report.status.success(), "quorum init: {report:?}");
        assert!(report.stdout.is_empty());
        Self {
            config,
            owners,
            endpoints,
            voters,
        }
    }

    pub(super) async fn stop(self) {
        for mut owner in self.owners {
            assert!(owner.terminate(START).unwrap().status.success());
        }
        for voter in &self.voters {
            // The pool is already shut down. Match the existing quorum drill's
            // exact signal-and-reap cleanup for disposable etcd processes.
            voter.kill().await;
        }
    }

    /// Clean up after a fixture has already reaped one owner and strict reopen
    /// failed. Preserve cleanup of every other owner and voter without trying
    /// to signal the reaped process a second time.
    pub(super) async fn stop_with_dead_owner(
        self,
        dead_owner: usize,
    ) -> std::result::Result<(), String> {
        if dead_owner >= self.owners.len() {
            return Err(format!(
                "dead owner slot {dead_owner} is outside the roster"
            ));
        }
        let mut failures = Vec::new();
        for (slot, mut owner) in self.owners.into_iter().enumerate() {
            if slot == dead_owner {
                continue;
            }
            match owner.terminate(START) {
                Ok(exit) if exit.status.success() => {}
                Ok(exit) => failures.push(format!("owner {slot} shutdown failed: {exit:?}")),
                Err(error) => failures.push(format!("owner {slot} shutdown failed: {error}")),
            }
        }
        for voter in &self.voters {
            voter.kill().await;
        }
        if failures.is_empty() {
            Ok(())
        } else {
            Err(failures.join("; "))
        }
    }
}

pub(super) fn perturb(config: &Path) -> Vec<u8> {
    use sha2::{Digest, Sha256};
    let original = std::fs::read(config).unwrap();
    // Swap two owner port+pin pairs in this one-triple fixture, then re-seal.
    // The file is syntactically valid but its roster order is different.
    let mut changed = original.clone();
    assert!(changed.starts_with(b"forge-catalog-config-2a\0"));
    let end = changed.len() - 32;
    assert_eq!(changed[end - 3 * 34 - 1], 1);
    let start = end - 3 * 34;
    let (first, second) = changed[start..start + 2 * 34].split_at_mut(34);
    first.swap_with_slice(second);
    let checksum = Sha256::digest(&changed[..end]);
    changed[end..].copy_from_slice(&checksum);
    replace(config, &changed);
    original
}

pub(super) fn replace(config: &Path, bytes: &[u8]) {
    let temporary = config.with_extension("swap");
    std::fs::write(&temporary, bytes).unwrap();
    std::fs::rename(temporary, config).unwrap();
}
