//! Verify one cold artifact across several phases on one router connection.
use crate::{
    evidence::{Artifact, Result},
    wire::google::bytestream::byte_stream_client::ByteStreamClient,
};
use hyper_util::rt::TokioIo;
use std::{io, net::SocketAddrV4, time::Duration};
use tokio::{net::TcpStream, runtime::Runtime, time::timeout};
use tonic::transport::{Channel, Endpoint};
use tower::service_fn;

const DEADLINE: Duration = Duration::from_secs(5);
const FRAME_LIMIT: usize = 64 << 10;

pub(super) struct Canary<'a> {
    client: ByteStreamClient<Channel>,
    artifact: &'a Artifact,
    runtime: Runtime,
}

impl<'a> Canary<'a> {
    pub(super) fn open(router: SocketAddrV4, artifact: &'a Artifact) -> Result<Self> {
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
            artifact,
            runtime,
        })
    }

    pub(super) fn check(&self) -> Result<()> {
        self.runtime.block_on(async {
            // The client clone shares the channel and its single-use connector.
            let mut client = self.client.clone();
            timeout(
                DEADLINE,
                crate::direct::read(&mut client, self.artifact, None),
            )
            .await
            .map_err(|_| "router continuity read timed out".to_string())?
        })
    }
}
