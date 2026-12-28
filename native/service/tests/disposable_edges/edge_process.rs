//! Process and wire helpers shared by the disposable edge fixtures.
use super::*;

pub(super) const START: Duration = Duration::from_secs(10);
pub(super) const RPC: Duration = Duration::from_secs(6);

pub(super) fn command() -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    command.env_clear().env("TOKIO_WORKER_THREADS", "2");
    command
}

pub(super) fn fleet_command(verb: &str, map: &Path, root: &Path) -> Command {
    let mut cmd = command();
    cmd.arg(format!("disposable-live-{verb}"))
        .arg(map)
        .arg(root);
    cmd
}

pub(super) fn setup(command: &mut Command) -> String {
    let result = process::output(command, START, 4096).expect("bounded setup command");
    assert!(result.status.success(), "{command:?}: {result:?}");
    String::from_utf8(result.stdout).unwrap()
}

pub(super) fn prepare(dir: &Path) -> String {
    prepared_pin(setup(command().arg("prepare-member").arg(dir)))
}

pub(super) fn prepared_pin(output: String) -> String {
    let pin = output.strip_suffix('\n').expect("prepared member pin");
    assert_eq!(pin.len(), 64);
    assert!(
        pin.bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
    );
    pin.to_owned()
}

pub(super) fn member_list(ports: [u16; 2], pins: &[String; 2]) -> String {
    format!("{}={},{}={}", ports[0], pins[0], ports[1], pins[1])
}

pub(super) fn authority(root: &TestRoot, layout: &Path, port: u16, dir: &Path) -> Service {
    let mut start = command();
    start
        .arg("disposable-actions")
        .arg(layout)
        .arg(port.to_string())
        .arg(dir);
    let service = root.start(start, START).expect("bound action shard");
    assert_eq!(service.ready.address.port(), port);
    service
}

pub(super) async fn lose(mut service: Service) {
    let addr = service.ready.address;
    let exit = service.crash(START).expect("kill and reap member");
    assert_eq!(exit.status.signal(), Some(9), "{exit:?}");
    let error = timeout(RPC, TcpStream::connect(addr))
        .await
        .expect("fresh dial deadline")
        .unwrap_err();
    assert_eq!(
        error.kind(),
        ErrorKind::ConnectionRefused,
        "{addr}: {error}"
    );
}

pub(super) fn stop(mut service: Service) {
    let exit = service.terminate(START).expect("stop and reap service");
    assert!(exit.status.success(), "{exit:?}");
}

pub(super) async fn miss(client: &Client, key: &api::Digest) {
    assert_eq!(
        client.action(key).await.unwrap_err().code(),
        Code::NotFound,
        "{key:?}"
    );
}

pub(super) enum PresencePin<'a> {
    Standard(&'a str),
    Turnover(&'a str),
}

pub(super) async fn pinned_presence(
    service: &Service,
    pin: PresencePin<'_>,
    item: &Blob,
    present: Option<bool>,
) {
    let endpoint =
        tonic::transport::Endpoint::from_shared(format!("http://{}", service.ready.address))
            .unwrap()
            .connect_timeout(RPC)
            .timeout(RPC);
    let key = digest(&item.data);
    let mut request = tonic::Request::new(api::FindMissingBlobsRequest {
        blob_digests: vec![key.clone()],
        digest_function: 1,
        ..Default::default()
    });
    // Exercise the wire contract independently of the edge's connector.
    let header = match pin {
        PresencePin::Standard(pin) => pin.to_owned(),
        PresencePin::Turnover(pin) => format!("disposable-v1-{pin}"),
    };
    request
        .metadata_mut()
        .insert("x-forge-static-replica-v1", header.parse().unwrap());
    let response = api::content_addressable_storage_client::ContentAddressableStorageClient::new(
        endpoint.connect_lazy(),
    )
    .find_missing_blobs(request)
    .await;
    let Some(present) = present else {
        let error = response.unwrap_err();
        assert_eq!(error.code(), Code::Unavailable);
        assert_eq!(error.message(), "wrong storage member");
        return;
    };
    assert_eq!(
        response.unwrap().into_inner().missing_blob_digests,
        if present { vec![] } else { vec![key] }
    );
}
