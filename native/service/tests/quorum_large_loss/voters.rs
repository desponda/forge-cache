//! Same three-voter loopback topology as the quorum pool fixture. Keep
//! allocation independent of quorum-init so only the large namespace is made.
use super::{CAPTURE, Command, Result, START, TestRoot, child, process, triple};
use std::{
    env,
    net::{Ipv4Addr, TcpListener},
    path::PathBuf,
    time::Duration,
};

pub(super) struct Voters {
    ctl: PathBuf,
    ports: [u16; 3],
    members: Vec<child::Managed>,
}

fn binary(name: &str) -> Result<PathBuf> {
    let path = PathBuf::from(env::var_os(name).ok_or_else(|| format!("set {name}"))?);
    if !path.is_absolute() || !path.is_file() {
        return Err(format!("{name} must name a trusted absolute binary path").into());
    }
    Ok(path)
}

fn endpoint(port: u16) -> String {
    format!("http://127.0.0.1:{port}")
}

impl Voters {
    pub(super) async fn start(root: &TestRoot) -> Result<Self> {
        let etcd = binary("FORGE_TEST_ETCD")?;
        let ctl = binary("FORGE_TEST_ETCDCTL")?;
        let reserved = (0..3)
            .map(|_| {
                Ok::<_, std::io::Error>([
                    TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?,
                    TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?,
                ])
            })
            .collect::<std::io::Result<Vec<_>>>()?;
        let names = ["large-voter-1", "large-voter-2", "large-voter-3"];
        let mut ports = [0; 3];
        let mut peers = [0; 3];
        for (i, [client, peer]) in reserved.iter().enumerate() {
            ports[i] = client.local_addr()?.port();
            peers[i] = peer.local_addr()?.port();
        }
        let cluster = names
            .into_iter()
            .zip(peers)
            .map(|(name, peer)| format!("{name}={}", endpoint(peer)))
            .collect::<Vec<_>>()
            .join(",");
        let token = root.path().file_name().unwrap();
        let mut members = Vec::new();
        for (i, sockets) in reserved.into_iter().enumerate() {
            let client = endpoint(ports[i]);
            let peer = endpoint(peers[i]);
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
                    &cluster,
                    "--initial-cluster-state",
                    "new",
                    "--quota-backend-bytes",
                    "16777216",
                    "--max-wals",
                    "2",
                    "--max-snapshots",
                    "2",
                    "--log-level",
                    "warn",
                ])
                .arg("--initial-cluster-token")
                .arg(token)
                .arg("--data-dir")
                .arg(root.store(names[i])?);
            drop(sockets);
            members.push(child::Managed::start(root.path(), names[i], &mut command));
        }
        let voters = Self {
            ctl,
            ports,
            members,
        };
        child::until(START, "three healthy private large-profile voters", || {
            for member in &voters.members {
                member.alive();
            }
            let endpoints = ports.map(endpoint).join(",");
            let output = process::output(
                voters.ctl(&endpoints).args(["endpoint", "health"]),
                Duration::from_secs(2),
                CAPTURE,
            )
            .ok()?;
            output.status.success().then_some(())
        })
        .await;
        Ok(voters)
    }

    fn ctl(&self, endpoints: &str) -> Command {
        let mut command = Command::new(&self.ctl);
        command.env_clear().args([
            &format!("--endpoints={endpoints}"),
            "--dial-timeout=500ms",
            "--command-timeout=1500ms",
        ]);
        command
    }

    pub(super) fn ports(&self) -> String {
        triple(self.ports)
    }

    pub(super) fn snapshot(&self) -> Result<Vec<u8>> {
        let mut command = self.ctl(&endpoint(self.ports[0]));
        command.args([
            "--write-out=json",
            "get",
            "/forge/v1/",
            "--prefix",
            "--limit=12",
        ]);
        let output = process::output(&mut command, Duration::from_secs(3), CAPTURE)?;
        assert!(
            output.status.success() && output.stderr.is_empty(),
            "{output:?}"
        );
        Ok(output.stdout)
    }

    pub(super) async fn stop(self) {
        for member in &self.members {
            member.kill().await;
        }
    }
}
