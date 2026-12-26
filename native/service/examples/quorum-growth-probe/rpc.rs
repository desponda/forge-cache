use super::{
    Result, api,
    corpus::{BYTES, Record},
    failure,
    wire::google::bytestream::{QueryWriteStatusRequest, byte_stream_client::ByteStreamClient},
};
use api::{
    action_cache_client::ActionCacheClient, capabilities_client::CapabilitiesClient,
    content_addressable_storage_client::ContentAddressableStorageClient,
};
use std::{
    future::Future,
    net::{Ipv4Addr, SocketAddrV4},
    time::Duration,
};
use tokio::time::timeout;
use tonic::{
    Code, Request, Response, Status,
    metadata::{Ascii, MetadataMap, MetadataValue},
    transport::{Channel, Endpoint},
};

const SHA256: i32 = 1;
const PIN: &str = "x-forge-static-replica-v1";
const CONNECT: Duration = Duration::from_secs(4);
const RPC: Duration = Duration::from_secs(10);
const MESSAGE_LIMIT: usize = BYTES + (16 << 10);

#[cfg(feature = "guest-lab")]
pub(super) const GUEST_PORTS: [[u16; 3]; 2] = [[19101, 19102, 19103], [19104, 19105, 19106]];

#[derive(Clone, Copy, Debug)]
pub(super) enum Network {
    Loopback,
    #[cfg(feature = "guest-lab")]
    Guest,
}

impl Network {
    pub(super) fn direct_mode(self) -> &'static str {
        match self {
            Self::Loopback => "direct",
            #[cfg(feature = "guest-lab")]
            Self::Guest => "guest-direct",
        }
    }

    fn link(self, port: u16) -> Result<(SocketAddrV4, Option<Ipv4Addr>)> {
        match self {
            Self::Loopback => Ok((SocketAddrV4::new(Ipv4Addr::LOCALHOST, port), None)),
            #[cfg(feature = "guest-lab")]
            Self::Guest => {
                if !GUEST_PORTS.iter().flatten().any(|&allowed| allowed == port) {
                    return Err(failure("port is outside the two fixed guest owner triples").into());
                }
                let destination =
                    super::guest::owner(port).ok_or_else(|| failure("missing guest owner link"))?;
                let [a, b, c, d] = destination.octets();
                let source = Ipv4Addr::new(a, b, c, d - 1);
                Ok((SocketAddrV4::new(destination, port), Some(source)))
            }
        }
    }
}

#[derive(Clone)]
pub(super) struct Router {
    port: u16,
    cas: ContentAddressableStorageClient<Channel>,
    actions: ActionCacheClient<Channel>,
    streams: ByteStreamClient<Channel>,
}

pub(super) struct Owner {
    port: u16,
    pin: MetadataValue<Ascii>,
    cas: ContentAddressableStorageClient<Channel>,
}

fn request<T>(data: T) -> Request<T> {
    let mut request = Request::new(data);
    request.set_timeout(RPC);
    request
}

async fn connect(role: &str, port: u16, network: Network) -> Result<Channel> {
    let (destination, source) = network.link(port)?;
    // The guest owner accepts only the adjacent gateway address. Tonic binds
    // each outgoing socket to that address, including on reconnect.
    let endpoint = Endpoint::from_shared(format!("http://{destination}"))?
        .local_address(source.map(Into::into))
        .connect_timeout(CONNECT);
    timeout(CONNECT, endpoint.connect())
        .await
        .map_err(|_| failure(format!("{role} {port} connection deadline")))?
        .map_err(|err| failure(format!("{role} {port} connection failed: {err}")).into())
}

async fn rpc_response<T>(
    role: &str,
    port: u16,
    op: &str,
    call: impl Future<Output = std::result::Result<Response<T>, Status>>,
) -> Result<Response<T>> {
    match timeout(RPC, call).await {
        Ok(Ok(reply)) => Ok(reply),
        Ok(Err(status)) => Err(failure(format!(
            "{role} {port} {op}: {:?}: {}",
            status.code(),
            status.message()
        ))
        .into()),
        Err(_) => Err(failure(format!("{role} {port} {op} exceeded its deadline")).into()),
    }
}

async fn rpc<T>(
    port: u16,
    op: &str,
    call: impl Future<Output = std::result::Result<Response<T>, Status>>,
) -> Result<T> {
    Ok(rpc_response("router", port, op, call).await?.into_inner())
}

fn owner_pin(metadata: &MetadataMap) -> Result<MetadataValue<Ascii>> {
    let entries = metadata.get_all(PIN);
    let mut pins = entries.iter();
    let pin = pins
        .next()
        .ok_or_else(|| failure("missing storage identity"))?;
    let bytes = pin.as_encoded_bytes();
    if pins.next().is_some()
        || bytes.len() != 64
        || !bytes
            .iter()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
        || bytes.iter().all(|&byte| byte == b'0')
    {
        return Err(failure("duplicate or invalid storage identity").into());
    }
    Ok(pin.clone())
}

fn blob_request(
    record: &Record,
    pin: Option<&MetadataValue<Ascii>>,
) -> Request<api::BatchReadBlobsRequest> {
    let mut read = request(api::BatchReadBlobsRequest {
        digests: vec![record.digest.clone()],
        digest_function: SHA256,
        ..Default::default()
    });
    if let Some(pin) = pin {
        read.metadata_mut().insert(PIN, pin.clone());
    }
    read
}

impl Owner {
    pub(super) async fn connect(port: u16, network: Network) -> Result<Self> {
        let channel = connect("owner", port, network).await?;
        let mut capabilities =
            CapabilitiesClient::new(channel.clone()).max_decoding_message_size(4096);
        let reply = rpc_response(
            "owner",
            port,
            "GetCapabilities",
            capabilities.get_capabilities(request(api::GetCapabilitiesRequest::default())),
        )
        .await?;
        let pin =
            owner_pin(reply.metadata()).map_err(|err| failure(format!("owner {port}: {err}")))?;
        let valid_profile = reply
            .get_ref()
            .cache_capabilities
            .as_ref()
            .is_some_and(|caps| {
                caps.digest_functions.contains(&SHA256)
                    && caps.max_batch_total_size_bytes >= BYTES as i64
                    && caps.max_cas_blob_size_bytes >= BYTES as i64
            });
        if !valid_profile {
            return Err(failure(format!("owner {port} lacks SHA-256 batch read capacity")).into());
        }
        Ok(Self {
            port,
            pin,
            cas: ContentAddressableStorageClient::new(channel)
                .max_decoding_message_size(MESSAGE_LIMIT)
                .max_encoding_message_size(MESSAGE_LIMIT),
        })
    }

    pub(super) fn identity(&self) -> String {
        self.pin
            .to_str()
            .expect("validated lowercase hex pin")
            .to_owned()
    }

    pub(super) async fn verify(&mut self, record: &Record) -> Result<()> {
        let request = blob_request(record, Some(&self.pin));
        let reply = rpc_response(
            "owner",
            self.port,
            "BatchReadBlobs",
            self.cas.batch_read_blobs(request),
        )
        .await?;
        verify_read("owner", self.port, record, reply.get_ref())
    }
}

impl Router {
    pub(super) async fn connect(port: u16) -> Result<Self> {
        let channel = connect("router", port, Network::Loopback).await?;
        Ok(Self {
            port,
            cas: ContentAddressableStorageClient::new(channel.clone())
                .max_decoding_message_size(MESSAGE_LIMIT)
                .max_encoding_message_size(MESSAGE_LIMIT),
            actions: ActionCacheClient::new(channel.clone())
                .max_decoding_message_size(MESSAGE_LIMIT),
            streams: ByteStreamClient::new(channel).max_decoding_message_size(MESSAGE_LIMIT),
        })
    }

    #[cfg(all(target_os = "linux", feature = "guest-lab"))]
    pub(super) async fn reread_stream(&mut self, record: &Record) -> Result<()> {
        use super::wire::google::bytestream::ReadRequest;

        timeout(RPC, async {
            let mut stream = self
                .streams
                .read(request(ReadRequest {
                    resource_name: format!(
                        "blobs/{}/{}",
                        record.digest.hash, record.digest.size_bytes
                    ),
                    read_offset: 0,
                    read_limit: 0,
                }))
                .await?
                .into_inner();
            let mut remaining = record.data.as_slice();
            while let Some(frame) = stream.message().await? {
                if frame.data.is_empty() || !remaining.starts_with(&frame.data) {
                    return Err(failure("continuity retry returned wrong ByteStream bytes").into());
                }
                remaining = &remaining[frame.data.len()..];
            }
            if !remaining.is_empty() {
                return Err(failure("continuity retry ended with missing ByteStream bytes").into());
            }
            Ok(())
        })
        .await
        .map_err(|_| failure("continuity ByteStream retry deadline"))?
    }

    pub(super) async fn require_missing(&mut self, digests: &[api::Digest]) -> Result<()> {
        let reply = rpc(
            self.port,
            "FindMissingBlobs",
            self.cas
                .find_missing_blobs(request(api::FindMissingBlobsRequest {
                    blob_digests: digests.to_vec(),
                    digest_function: SHA256,
                    ..Default::default()
                })),
        )
        .await?;
        if !same_digests(digests, reply.missing_blob_digests) {
            return Err(failure(format!(
                "router {}: expected a fresh blob cohort",
                self.port
            ))
            .into());
        }
        Ok(())
    }

    pub(super) async fn require_action_missing(&mut self, record: &Record) -> Result<()> {
        let result = timeout(RPC, self.actions.get_action_result(action_request(record)))
            .await
            .map_err(|_| failure(format!("router {} GetActionResult deadline", self.port)))?;
        match result {
            Err(status) if is_missing_action(&status) => Ok(()),
            Err(status) => Err(failure(format!(
                "router {} GetActionResult freshness check: {status}",
                self.port
            ))
            .into()),
            Ok(_) => Err(failure(format!(
                "router {}: expected a fresh action, found {}",
                self.port, record.action.hash
            ))
            .into()),
        }
    }

    pub(super) async fn write_blob(&mut self, record: &Record) -> Result<()> {
        let reply = rpc(
            self.port,
            "BatchUpdateBlobs",
            self.cas
                .batch_update_blobs(request(api::BatchUpdateBlobsRequest {
                    digest_function: SHA256,
                    requests: vec![api::batch_update_blobs_request::Request {
                        digest: Some(record.digest.clone()),
                        data: record.data.clone(),
                        compressor: 0,
                    }],
                    ..Default::default()
                })),
        )
        .await?;
        let [row] = reply.responses.as_slice() else {
            return Err(failure(format!(
                "router {} returned the wrong update item count",
                self.port
            ))
            .into());
        };
        if row.digest.as_ref() != Some(&record.digest) {
            return Err(failure(format!(
                "router {} returned the wrong update digest",
                self.port
            ))
            .into());
        }
        check_item("router", self.port, "BatchUpdateBlobs", row.status.as_ref())
    }

    pub(super) async fn write_action(&mut self, record: &Record) -> Result<()> {
        let result = rpc(
            self.port,
            "UpdateActionResult",
            self.actions
                .update_action_result(request(api::UpdateActionResultRequest {
                    action_digest: Some(record.action.clone()),
                    action_result: Some(record.result.clone()),
                    digest_function: SHA256,
                    ..Default::default()
                })),
        )
        .await?;
        self.check_action("UpdateActionResult", record, result)
    }

    pub(super) async fn verify(&mut self, record: &Record) -> Result<()> {
        let read = rpc(
            self.port,
            "BatchReadBlobs",
            self.cas.batch_read_blobs(blob_request(record, None)),
        )
        .await?;
        verify_read("router", self.port, record, &read)?;
        let status = rpc(
            self.port,
            "QueryWriteStatus",
            self.streams
                .query_write_status(request(QueryWriteStatusRequest {
                    resource_name: record.upload(),
                })),
        )
        .await?;
        if !status.complete || status.committed_size != record.digest.size_bytes {
            return Err(failure(format!(
                "router {} returned an incomplete or mis-sized upload",
                self.port
            ))
            .into());
        }
        let result = rpc(
            self.port,
            "GetActionResult",
            self.actions.get_action_result(action_request(record)),
        )
        .await?;
        self.check_action("GetActionResult", record, result)
    }

    fn check_action(&self, op: &str, record: &Record, result: api::ActionResult) -> Result<()> {
        if result != record.result {
            return Err(failure(format!(
                "router {} {op} returned a different action",
                self.port
            ))
            .into());
        }
        Ok(())
    }
}

fn action_request(record: &Record) -> Request<api::GetActionResultRequest> {
    request(api::GetActionResultRequest {
        action_digest: Some(record.action.clone()),
        digest_function: SHA256,
        ..Default::default()
    })
}

fn is_missing_action(status: &Status) -> bool {
    status.code() == Code::NotFound && status.message() == "missing action"
}

fn same_digests(expected: &[api::Digest], mut actual: Vec<api::Digest>) -> bool {
    if actual.len() != expected.len() {
        return false;
    }
    let mut expected = expected.to_vec();
    let by_digest = |a: &api::Digest, b: &api::Digest| {
        a.hash.cmp(&b.hash).then(a.size_bytes.cmp(&b.size_bytes))
    };
    actual.sort_unstable_by(by_digest);
    expected.sort_unstable_by(by_digest);
    actual == expected
}

fn check_item(
    role: &str,
    port: u16,
    op: &str,
    status: Option<&super::wire::google::rpc::Status>,
) -> Result<()> {
    if let Some(status) = status.filter(|status| status.code != 0) {
        return Err(failure(format!(
            "{role} {port} {op} item status {}: {}",
            status.code, status.message
        ))
        .into());
    }
    Ok(())
}

fn verify_read(
    role: &str,
    port: u16,
    record: &Record,
    reply: &api::BatchReadBlobsResponse,
) -> Result<()> {
    let [row] = reply.responses.as_slice() else {
        return Err(failure(format!("{role} {port} returned the wrong read item count")).into());
    };
    check_item(role, port, "BatchReadBlobs", row.status.as_ref())?;
    if row.digest.as_ref() != Some(&record.digest)
        || row.compressor != 0
        || row.data.as_ref() != record.data.as_slice()
    {
        return Err(failure(format!("{role} {port} returned a different blob")).into());
    }
    Ok(())
}

#[cfg(test)]
#[path = "rpc_owner_test.rs"]
mod owner_test;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn action_freshness_requires_the_exact_miss() {
        assert!(is_missing_action(&Status::not_found("missing action")));
        assert!(!is_missing_action(&Status::not_found("missing blob")));
        assert!(!is_missing_action(&Status::unavailable("missing action")));
    }

    #[test]
    fn freshness_rejects_duplicate_stale_or_mis_sized_page_entries() {
        let make_digest = |hash: &str| api::Digest {
            hash: hash.into(),
            size_bytes: 131072,
        };
        let a = make_digest("463935080e6fac58b272167ebefe56f13551f59c3b96f4450e7d79d1db451aad");
        let b = make_digest("677af1d06ac7f291064d996893b4fce34d14a401e01a2ebee3b563d5a9c8d761");
        let expected = [a.clone(), b.clone()];
        let stale = make_digest("5919d38277c7f5dfa1da43ab8baed63ae4373a3ede3c394a10392de5375cf805");
        assert!(same_digests(&expected, vec![b.clone(), a.clone()]));
        assert!(!same_digests(&expected, vec![b.clone()]));
        assert!(!same_digests(&expected, vec![a.clone(), a.clone()]));
        assert!(!same_digests(&expected, vec![a.clone(), stale]));
        let wrong_size = api::Digest {
            size_bytes: b.size_bytes - 1,
            ..b
        };
        assert!(!same_digests(&expected, vec![a, wrong_size]));
    }

    #[test]
    fn loopback_does_not_select_guest_network_by_port() {
        let (destination, source) = Network::Loopback.link(19101).unwrap();
        assert_eq!(destination, SocketAddrV4::new(Ipv4Addr::LOCALHOST, 19101));
        assert_eq!(source, None);
    }

    #[cfg(feature = "guest-lab")]
    #[test]
    fn guest_links_pin_both_addresses_and_only_the_two_owner_triples() {
        let ports = GUEST_PORTS.into_iter().flatten();
        for (port, octet) in ports.zip([2, 6, 10, 14, 18, 22]) {
            let (destination, source) = Network::Guest.link(port).unwrap();
            assert_eq!(
                destination,
                SocketAddrV4::new(Ipv4Addr::new(192, 0, 2, octet), port)
            );
            let source = source.unwrap();
            assert_eq!(source, Ipv4Addr::new(192, 0, 2, octet - 1));
            assert!(super::super::guest::accepts(
                destination.into(),
                SocketAddrV4::new(source, 40000).into()
            ));
        }
        for port in [0, 19100, 19107, 19112, 19113, 19201] {
            assert!(Network::Guest.link(port).is_err(), "{port}");
        }
    }

    #[test]
    fn direct_identity_requires_exactly_one_canonical_storage_pin() {
        let mut metadata = MetadataMap::new();
        assert!(owner_pin(&metadata).is_err());
        for invalid in [
            "0".repeat(64),
            "A".repeat(64),
            "a".repeat(63),
            "z".repeat(64),
        ] {
            metadata.insert(PIN, invalid.parse().unwrap());
            assert!(owner_pin(&metadata).is_err());
        }
        let valid: MetadataValue<Ascii> = "a".repeat(64).parse().unwrap();
        metadata.insert(PIN, valid.clone());
        let learned = owner_pin(&metadata).unwrap();
        assert_eq!(learned, valid);
        let record = Record::new(42);
        let read = blob_request(&record, Some(&learned));
        assert_eq!(read.metadata().get(PIN), Some(&valid));
        assert_eq!(read.get_ref().digests, vec![record.digest.clone()]);
        assert!(blob_request(&record, None).metadata().get(PIN).is_none());
        metadata.append(PIN, valid);
        assert!(owner_pin(&metadata).is_err());
    }

    #[test]
    fn batch_read_requires_one_exact_identity_item() {
        let record = Record::new(42);
        let good = api::batch_read_blobs_response::Response {
            digest: Some(record.digest.clone()),
            data: record.data.clone().into(),
            ..Default::default()
        };
        let check = |responses| {
            verify_read(
                "owner",
                1,
                &record,
                &api::BatchReadBlobsResponse { responses },
            )
        };
        assert!(check(vec![good.clone()]).is_ok());
        assert!(check(vec![]).is_err());
        assert!(check(vec![good.clone(), good.clone()]).is_err());
        let mut wrong_bytes = good.clone();
        let mut corrupted = record.data.clone();
        corrupted[record.data.len() - 1] ^= 1;
        wrong_bytes.data = corrupted.into();
        assert!(check(vec![wrong_bytes]).is_err());
        let mut other_id = good.clone();
        other_id.digest = Some(Record::new(1024).digest);
        assert!(check(vec![other_id]).is_err());
        let mut wrong_digest = good.clone();
        wrong_digest.digest.as_mut().unwrap().size_bytes += 1;
        assert!(check(vec![wrong_digest]).is_err());
        let mut wrong_compressor = good.clone();
        wrong_compressor.compressor = 1;
        assert!(check(vec![wrong_compressor]).is_err());
        let mut wrong_code = good;
        wrong_code.status = Some(super::super::wire::google::rpc::Status {
            code: 14,
            ..Default::default()
        });
        assert!(check(vec![wrong_code]).is_err());
    }
}
