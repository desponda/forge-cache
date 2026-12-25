//! Tie recovery to the original storage process's durable identity. A
//! successful routed read could be served by either surviving replica.
use crate::{
    evidence::{Artifact, Result},
    growth::EditedOutputs,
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
const LIMIT: usize = 64 << 10;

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

impl Owner {
    pub(super) fn capture(port: u16) -> Result<Self> {
        let endpoint =
            Endpoint::from_shared(format!("http://127.0.0.1:{port}")).map_err(|e| e.to_string())?;
        let (_, pin) = bounded(open(&endpoint))?;
        Ok(Self { endpoint, pin })
    }

    pub(super) fn check(&self, expected: EditedOutputs<'_>) -> Result<()> {
        bounded(async {
            let (channel, id) = open(&self.endpoint).await?;
            if self.pin != id {
                return Err("returning owner changed identity".into());
            }
            let mut client = ByteStreamClient::new(channel).max_decoding_message_size(LIMIT + 16);
            for file in expected.0 {
                let mut request = Request::new(ReadRequest {
                    resource_name: format!("blobs/{}/{}", file.sha256, file.bytes),
                    ..Default::default()
                });
                request.metadata_mut().insert(MEMBER, self.pin.clone());
                let mut body = client
                    .read(request)
                    .await
                    .map_err(|e| format!("direct owner read: {e}"))?
                    .into_inner();
                let mut bytes = Vec::new();
                while let Some(frame) = body
                    .message()
                    .await
                    .map_err(|e| format!("direct owner read completion: {e}"))?
                {
                    if frame.data.is_empty()
                        || frame.data.len() > LIMIT.min(file.bytes).saturating_sub(bytes.len())
                    {
                        return Err("unexpected direct owner payload size".into());
                    }
                    bytes.extend_from_slice(&frame.data);
                }
                verify(&bytes, file)?;
            }
            Ok(())
        })
    }
}

fn verify(bytes: &[u8], file: &Artifact) -> Result<()> {
    if bytes.len() != file.bytes || format!("{:x}", Sha256::digest(bytes)) != file.sha256 {
        return Err(format!(
            "returning owner failed to reproduce {}",
            file.sha256
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_repair_row_with_missing_or_incorrect_bytes_is_insufficient() {
        let valid = b"edited object";
        let file = Artifact {
            bytes: valid.len(),
            sha256: format!("{:x}", Sha256::digest(valid)),
        };
        verify(valid, &file).unwrap();
        for damaged in [
            &valid[..valid.len() - 1],
            b"edited objecT",
            b"edited object!",
            b"",
        ] {
            assert!(verify(damaged, &file).is_err());
        }
    }

    #[test]
    fn only_one_standard_identity_can_pin_the_returning_owner() {
        let mut headers = MetadataMap::new();
        assert!(identity(&headers).is_err());
        for id in [
            "0".repeat(64),
            "f".repeat(63),
            "F".repeat(64),
            "a".repeat(65),
        ] {
            headers.insert(MEMBER, id.parse().unwrap());
            assert!(identity(&headers).is_err());
        }
        headers.insert(MEMBER, "9".repeat(64).parse().unwrap());
        let good = identity(&headers).unwrap();
        headers.append(MEMBER, good);
        assert!(identity(&headers).is_err());
    }
}
