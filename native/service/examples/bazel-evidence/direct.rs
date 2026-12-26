//! Tie recovery to the original storage process's durable identity. A
//! successful routed read could be served by either surviving replica.
use crate::{
    evidence::{Artifact, Result},
    wire::{
        build::bazel::remote::execution::v2::{
            GetCapabilitiesRequest, capabilities_client::CapabilitiesClient,
        },
        google::bytestream::{ReadRequest, byte_stream_client::ByteStreamClient},
    },
};
use sha2::{Digest, Sha256};
use std::{future::Future, time::Duration};
use tonic::{
    Request,
    metadata::{Ascii, MetadataMap, MetadataValue},
    transport::{Channel, Endpoint},
};

const MEMBER: &str = "x-forge-static-replica-v1";
// The Rust workspace includes linked binaries. Stream and hash them one
// frame at a time under the same wire bound as the small replay fixtures.
const FRAME_LIMIT: usize = 64 << 10;
pub(super) const LIMIT: usize = 8 << 20;
const FILE_LIMIT: usize = 16;

pub(super) struct Owner {
    endpoint: Endpoint,
    pin: MetadataValue<Ascii>,
}

fn bounded<T>(op: impl Future<Output = Result<T>>) -> Result<T> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| e.to_string())?
        .block_on(async {
            tokio::time::timeout(Duration::from_secs(5), op)
                .await
                .map_err(|_| "direct owner check timed out".to_string())?
        })
}

fn identity(headers: &MetadataMap) -> Result<MetadataValue<Ascii>> {
    let mut values = headers.get_all(MEMBER).iter();
    let id = values.next().ok_or("missing owner identity")?;
    let bytes = id.as_bytes();
    if values.next().is_some()
        || bytes.len() != 64
        || !bytes
            .iter()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(b))
        || bytes.iter().all(|&b| b == b'0')
    {
        return Err("expected a single standard owner identity".into());
    }
    Ok(id.clone())
}

async fn open(endpoint: &Endpoint) -> Result<(Channel, MetadataValue<Ascii>)> {
    let connection = endpoint.connect().await.map_err(|e| e.to_string())?;
    let reply = CapabilitiesClient::new(connection.clone())
        .max_decoding_message_size(4096)
        .get_capabilities(GetCapabilitiesRequest::default())
        .await
        .map_err(|e| format!("direct owner capabilities: {e}"))?;
    Ok((connection, identity(reply.metadata())?))
}

fn loopback(port: u16) -> Result<Endpoint> {
    if port == 0 {
        return Err("direct owner port must be nonzero".into());
    }
    Endpoint::from_shared(format!("http://127.0.0.1:{port}")).map_err(|e| e.to_string())
}

impl Owner {
    pub(super) fn capture(port: u16) -> Result<Self> {
        let endpoint = loopback(port)?;
        let (_, pin) = bounded(open(&endpoint))?;
        Ok(Self { endpoint, pin })
    }

    pub(super) fn pin(&self) -> Result<String> {
        self.pin
            .to_str()
            .map(str::to_owned)
            .map_err(|e| e.to_string())
    }

    /// Use the durable identity returned before binding the new volume.
    pub(super) fn pinned(port: u16, pin: &str) -> Result<Self> {
        let mut fields = MetadataMap::new();
        fields.insert(MEMBER, pin.parse().map_err(|_| "invalid owner identity")?);
        Ok(Self {
            endpoint: loopback(port)?,
            pin: identity(&fields)?,
        })
    }

    pub(super) fn check(&self, expected: [&Artifact; 2]) -> Result<()> {
        self.verify(&expected)
    }

    pub(super) fn verify(&self, files: &[&Artifact]) -> Result<()> {
        if !(1..=FILE_LIMIT).contains(&files.len()) {
            return Err("direct verification requires 1 through 16 artifacts".into());
        }
        if files.iter().any(|file| file.bytes > LIMIT) {
            return Err("fixture payload exceeds direct read limit".into());
        }
        bounded(async {
            let (channel, id) = open(&self.endpoint).await?;
            if self.pin != id {
                return Err("owner changed identity".into());
            }
            let mut client =
                ByteStreamClient::new(channel).max_decoding_message_size(FRAME_LIMIT + 16);
            for file in files {
                read(&mut client, file, Some(&self.pin)).await?;
            }
            Ok(())
        })
    }
}

pub(super) fn verify_group(owners: &[Owner; 3], files: &[&Artifact]) -> Result<()> {
    for (i, owner) in owners.iter().enumerate() {
        if owners[..i].iter().any(|prior| prior.pin == owner.pin) {
            return Err("direct verification requires three distinct owner identities".into());
        }
    }
    for owner in owners {
        owner.verify(files)?;
    }
    Ok(())
}

pub(super) async fn read(
    client: &mut ByteStreamClient<Channel>,
    file: &Artifact,
    pin: Option<&MetadataValue<Ascii>>,
) -> Result<()> {
    if file.bytes > LIMIT {
        return Err("fixture payload exceeds direct read limit".into());
    }
    let mut request = Request::new(ReadRequest {
        resource_name: format!("blobs/{}/{}", file.sha256, file.bytes),
        ..Default::default()
    });
    if let Some(pin) = pin {
        request.metadata_mut().insert(MEMBER, pin.clone());
    }
    let mut body = client
        .read(request)
        .await
        .map_err(|e| format!("fixture ByteStream read: {e}"))?
        .into_inner();
    let mut remaining = file.bytes;
    let mut hash = Sha256::new();
    // Require clean terminal status even after the expected byte count.
    while let Some(frame) = body
        .message()
        .await
        .map_err(|e| format!("fixture ByteStream completion: {e}"))?
    {
        if frame.data.is_empty() || frame.data.len() > remaining {
            return Err("unexpected fixture payload size".into());
        }
        remaining -= frame.data.len();
        hash.update(&frame.data);
    }
    verify(remaining, hash, file)
}

fn verify(remaining: usize, hash: Sha256, file: &Artifact) -> Result<()> {
    if remaining != 0 || format!("{:x}", hash.finalize()) != file.sha256 {
        return Err(format!("cache failed to reproduce {}", file.sha256));
    }
    Ok(())
}

#[cfg(test)]
mod tests;
