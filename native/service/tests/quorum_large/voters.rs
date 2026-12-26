use super::{
    CAPTURE, START, TestRoot,
    child::{Managed, until},
    process,
};
use std::{
    env,
    net::{Ipv4Addr, TcpListener},
    path::PathBuf,
    process::Command,
    time::Duration,
};

pub(super) struct Voters {
    pub(super) ports: [u16; 3],
    processes: Vec<Managed>,
}

fn binary(setting: &str) -> PathBuf {
    let path = PathBuf::from(env::var_os(setting).unwrap_or_else(|| panic!("set {setting}")));
    assert!(
        path.is_absolute() && path.is_file(),
        "invalid local voter tool: {setting}"
    );
    path
}

fn endpoint(port: u16) -> String {
    format!("http://127.0.0.1:{port}")
}

impl Voters {
    pub(super) async fn start(root: &TestRoot) -> Self {
        let etcd = binary("FORGE_TEST_ETCD");
        let etcdctl = binary("FORGE_TEST_ETCDCTL");
        let reservations: [[TcpListener; 2]; 3] = std::array::from_fn(|_| {
            std::array::from_fn(|_| TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap())
        });
        let ports = reservations.each_ref().map(|pair| {
            pair.each_ref()
                .map(|listener| listener.local_addr().unwrap().port())
        });
        let names = ["large-v1", "large-v2", "large-v3"];
        let topology = names
            .into_iter()
            .zip(ports)
            .map(|(name, [_, peer])| format!("{name}={}", endpoint(peer)))
            .collect::<Vec<_>>()
            .join(",");
        let token = root.path().file_name().unwrap();
        let mut processes = Vec::with_capacity(3);
        for (slot, (name, reservation)) in names.into_iter().zip(reservations).enumerate() {
            let [client, peer] = ports[slot].map(endpoint);
            let mut command = Command::new(&etcd);
            command
                .env_clear()
                .env("GOMAXPROCS", "2")
                .args([
                    "--name",
                    name,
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
                    "--log-level",
                    "warn",
                    "--quota-backend-bytes",
                    "16777216",
                    "--max-wals",
                    "2",
                    "--max-snapshots",
                    "2",
                    "--initial-cluster-token",
                ])
                .arg(token)
                .arg("--data-dir")
                .arg(root.store(name).unwrap());
            drop(reservation);
            processes.push(Managed::start(root.path(), name, &mut command));
        }
        let ports = ports.map(|pair| pair[0]);
        let urls = ports.map(endpoint).join(",");
        until(START, "three healthy real voters", || {
            for voter in &processes {
                voter.alive();
            }
            let reply = process::output(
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
            .expect("bounded etcdctl health check");
            reply.status.success().then_some(())
        })
        .await;
        Self { ports, processes }
    }

    pub(super) async fn stop(self) {
        for voter in &self.processes {
            // Match the existing real-voter fixture's exact owned-process reap.
            voter.kill().await;
        }
    }
}
