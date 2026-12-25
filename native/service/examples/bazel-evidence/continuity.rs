//! Verify one cold artifact across several phases on one router connection.
use crate::{
    evidence::{Artifact, Result},
    wire::google::bytestream::{ReadRequest, byte_stream_client::ByteStreamClient},
};
use hyper_util::rt::TokioIo;
use sha2::{Digest, Sha256};
use std::{io, net::SocketAddrV4, time::Duration};
use tokio::{net::TcpStream, runtime::Runtime, time::timeout};
use tonic::{
    Request,
    transport::{Channel, Endpoint},
};
use tower::service_fn;

const DEADLINE: Duration = Duration::from_secs(5);
const FRAME_LIMIT: usize = 64 << 10;

pub(super) struct Canary {
    client: ByteStreamClient<Channel>,
    resource: String,
    bytes: usize,
    sha256: String,
    runtime: Runtime,
}

impl Canary {
    pub(super) fn open(router: SocketAddrV4, artifact: &Artifact) -> Result<Self> {
        if !router.ip().is_loopback() || router.port() == 0 {
            return Err("router continuity requires an IPv4 loopback endpoint".into());
        }
        if artifact.sha256.len() != 64
            || !artifact
                .sha256
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        {
            return Err("invalid router continuity artifact digest".into());
        }
        let endpoint = Endpoint::from_shared(format!("http://{router}"))
            .map_err(|error| format!("router continuity endpoint: {error}"))?;
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|error| format!("router continuity runtime: {error}"))?;
        let channel = runtime.block_on(async {
            timeout(DEADLINE, async {
                let mut socket = Some(TcpStream::connect(router).await?);
                let connector = service_fn(move |_| {
                    let next = socket.take();
                    async move {
                        next.map(TokioIo::new).ok_or_else(|| {
                            io::Error::other("router continuity connection cannot be replaced")
                        })
                    }
                });
                endpoint
                    .connect_with_connector(connector)
                    .await
                    .map_err(io::Error::other)
            })
            .await
            .map_err(|_| "router continuity connection timed out".to_string())?
            .map_err(|error| format!("open router continuity connection: {error}"))
        })?;
        Ok(Self {
            client: ByteStreamClient::new(channel).max_decoding_message_size(FRAME_LIMIT + 16),
            resource: format!("blobs/{}/{}", artifact.sha256, artifact.bytes),
            bytes: artifact.bytes,
            sha256: artifact.sha256.clone(),
            runtime,
        })
    }

    pub(super) fn check(&self) -> Result<()> {
        self.runtime.block_on(async {
            timeout(DEADLINE, self.read())
                .await
                .map_err(|_| "router continuity read timed out".to_string())?
        })
    }

    async fn read(&self) -> Result<()> {
        // Clones share the channel's transport and the single-use connector.
        let mut client = self.client.clone();
        let mut request = Request::new(ReadRequest {
            resource_name: self.resource.clone(),
            ..Default::default()
        });
        request.set_timeout(DEADLINE);
        let mut body = client
            .read(request)
            .await
            .map_err(|error| format!("router continuity read: {error}"))?
            .into_inner();
        let mut remaining = self.bytes;
        let mut hash = Sha256::new();
        // Tonic checks terminal gRPC status when message() reaches EOF.
        while let Some(frame) = body
            .message()
            .await
            .map_err(|error| format!("router continuity read completion: {error}"))?
        {
            let size = frame.data.len();
            if size == 0 || size > FRAME_LIMIT || size > remaining {
                return Err(
                    "router continuity response exceeds its expected frame or body size".into(),
                );
            }
            remaining -= size;
            hash.update(&frame.data);
        }
        if remaining != 0 || format!("{:x}", hash.finalize()) != self.sha256 {
            return Err(format!(
                "router continuity read did not reproduce {}",
                self.resource
            ));
        }
        Ok(())
    }
}
