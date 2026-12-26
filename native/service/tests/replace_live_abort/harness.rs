use super::{GENERATION, RPC, wire};
use forge_service::store::Store;
use rustix::fs::{OFlags, fcntl_getfl, fcntl_setfl};
use std::{
    fs,
    io::{self, ErrorKind, Read, Write},
    net::Ipv4Addr,
    os::unix::process::ExitStatusExt,
    path::Path,
    process::Command,
    time::{Duration, Instant},
};
use tokio::{
    net::TcpSocket,
    time::{sleep, timeout},
};
use tonic::transport::Endpoint;
use wire::build::bazel::remote::execution::v2::{
    GetCapabilitiesRequest, capabilities_client::CapabilitiesClient,
};

use crate::support::{Exit, Service, TestRoot};

const START: Duration = Duration::from_secs(10);
const CLI: Duration = Duration::from_secs(45);
const EXIT: Duration = Duration::from_secs(5);
const OUTPUT: u64 = 4096;

pub(super) struct Lab {
    pub(super) root: TestRoot,
    deadline: Instant,
}

impl Lab {
    pub(super) fn new(budget: Duration) -> Self {
        Self {
            root: TestRoot::new().unwrap(),
            deadline: Instant::now() + budget,
        }
    }

    fn limit(&self, cap: Duration) -> Duration {
        let left = self.deadline.saturating_duration_since(Instant::now());
        assert!(!left.is_zero(), "replacement recovery budget exhausted");
        left.min(cap)
    }

    fn start(&self, command: Command) -> Service {
        self.root
            .start_until(command, self.limit(START), self.deadline)
            .unwrap()
    }

    pub(super) fn owner(&self, dir: &Path, port: u16, strict: bool) -> Service {
        let mut command = self.root.owner(dir, port);
        command.env("FORGE_PREFILL_SOURCE", "1");
        if strict {
            command.env("FORGE_REQUIRE_EXISTING_STORE", "1");
        }
        let owner = self.start(command);
        if port != 0 {
            assert_eq!(owner.ready.address.port(), port);
        }
        owner
    }

    pub(super) fn authority(
        &self,
        dir: &Path,
        port: u16,
        ports: [u16; 3],
        strict: bool,
    ) -> Service {
        let mut command = self.root.router(dir, port, &[ports]);
        command.env("FORGE_MIRROR_ACKS", "2");
        if strict {
            command.env("FORGE_REQUIRE_EXISTING_STORE", "1");
        }
        let authority = self.start(command);
        if port != 0 {
            assert_eq!(authority.ready.address.port(), port);
        }
        authority
    }

    fn command(&self) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
        command.env_clear().current_dir(self.root.path());
        command
    }

    pub(super) fn replace(
        &self,
        dir: &Path,
        operation: &str,
        attempt: u64,
        port: u16,
        candidate: [u8; 32],
    ) -> Command {
        let mut command = self.command();
        command.arg("replace-live").arg(dir).arg(operation).args([
            GENERATION.to_string(),
            attempt.to_string(),
            port.to_string(),
            hex(candidate),
        ]);
        command
    }

    fn output(&self, command: Command) -> (Exit, String) {
        let (reader, writer) = io::pipe().unwrap();
        let report = self.root.start_report(command, writer).unwrap();
        // Each operation emits one bounded record. If it fills the pipe
        // instead, the process deadline reaps it without draining extras.
        let exit = report.wait(self.limit(CLI)).unwrap();
        // A stray descriptor must not keep this bounded report read waiting
        // after the supervised CLI has exited.
        let flags = fcntl_getfl(&reader).unwrap();
        fcntl_setfl(&reader, flags | OFlags::NONBLOCK).unwrap();
        let mut stdout = String::new();
        reader.take(OUTPUT + 1).read_to_string(&mut stdout).unwrap();
        assert!(stdout.len() as u64 <= OUTPUT, "oversize operation report");
        (exit, stdout)
    }

    pub(super) fn success(&self, command: Command) -> String {
        let (exit, stdout) = self.output(command);
        assert!(exit.status.success(), "{exit:?}\n{stdout}");
        assert!(
            !stdout.trim().is_empty(),
            "missing operator acknowledgement"
        );
        stdout
    }

    pub(super) fn refused(&self, command: Command) {
        let (exit, stdout) = self.output(command);
        assert_eq!(exit.status.code(), Some(1), "{exit:?}\n{stdout}");
        assert!(
            stdout.is_empty(),
            "refused operation acknowledged: {stdout}"
        );
        assert!(!exit.stderr.trim().is_empty(), "missing refusal diagnostic");
    }

    pub(super) fn preflight(&self, dir: &Path, authority: u16, retired: u16) {
        let mut command = self.command();
        command
            .arg("replacement-preflight")
            .arg(dir)
            .args([
                authority.to_string(),
                GENERATION.to_string(),
                retired.to_string(),
            ])
            .args(["16", "start"]);
        let reply: serde_json::Value = serde_json::from_str(&self.success(command)).unwrap();
        assert_eq!(reply["generation"].as_u64(), Some(GENERATION));
        assert_eq!(reply["missing_port"].as_u64(), Some(u64::from(retired)));
        assert_eq!(reply["missing_probe"].as_str(), Some("connection_refused"));
    }

    pub(super) async fn crash_with_report_blocked(
        &self,
        command: Command,
        authority: Service,
        members: &Path,
        predecessor: &[u8],
    ) {
        let (reader, mut writer) = io::pipe().unwrap();
        fill_pipe(&mut writer);
        let mut report = self.root.start_report(command, writer).unwrap();
        timeout(self.limit(CLI), async {
            loop {
                assert!(
                    report.try_wait().unwrap().is_none(),
                    "restore exited before the publication witness"
                );
                if fs::read(members).unwrap() == predecessor {
                    break;
                }
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("restore did not publish the canonical predecessor");
        // Keep the pipe full through the authority's SIGKILL and the CLI
        // guard's cleanup. No client can read even a partial report.
        crash(authority);
        drop(report);
        drop(reader);
    }
}

fn fill_pipe(writer: &mut io::PipeWriter) {
    let flags = fcntl_getfl(&*writer).unwrap();
    fcntl_setfl(&*writer, flags | OFlags::NONBLOCK).unwrap();
    let filler = [b'x'; 4096];
    let mut occupied = 0;
    for bytes in [filler.as_slice(), &filler[..1]] {
        loop {
            match writer.write(bytes) {
                Err(error) if error.kind() == ErrorKind::WouldBlock => break,
                Ok(n) if n > 0 => occupied += n,
                other => panic!("could not fill the private report pipe: {other:?}"),
            }
            assert!(occupied <= 1 << 20, "report pipe exceeded the fixture cap");
        }
    }
    assert!(occupied > 0);
    fcntl_setfl(&*writer, flags).unwrap();
}

pub(super) fn reserve(port: u16) -> TcpSocket {
    let socket = TcpSocket::new_v4().unwrap();
    socket.set_reuseaddr(true).unwrap();
    socket.bind((Ipv4Addr::LOCALHOST, port).into()).unwrap();
    socket
}

pub(super) fn reopen_store(dir: &Path) -> Store {
    Store::open_existing(dir, 16 << 20, 1024, 4096).unwrap()
}

pub(super) fn port(node: &Service) -> u16 {
    node.ready.address.port()
}

pub(super) fn crash(mut service: Service) {
    let exit = service.crash(EXIT).unwrap();
    assert_eq!(exit.status.signal(), Some(9), "{exit:?}");
}

pub(super) fn stop(mut service: Service) {
    let exit = service.terminate(EXIT).unwrap();
    assert!(exit.status.success(), "{exit:?}");
}

pub(super) async fn pin(node: &Service, id: [u8; 32]) {
    let channel = Endpoint::from_shared(format!("http://{}", node.ready.address))
        .unwrap()
        .connect_timeout(Duration::from_secs(2))
        .connect_lazy();
    let mut client = CapabilitiesClient::new(channel);
    let reply = timeout(
        RPC,
        client.get_capabilities(GetCapabilitiesRequest::default()),
    )
    .await
    .unwrap()
    .unwrap();
    let all = reply.metadata().get_all("x-forge-static-replica-v1");
    let mut pins = all.iter();
    let expected = hex(id);
    assert_eq!(pins.next().unwrap().to_str().unwrap(), expected.as_str());
    assert!(pins.next().is_none(), "duplicate owner identity");
}

fn hex(id: [u8; 32]) -> String {
    format!("{:x}", sha2::digest::Output::<sha2::Sha256>::from(id))
}
