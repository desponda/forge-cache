//! Interrupt a verified read prefix, then replay the same object from zero.
use crate::{
    Result,
    client::{Client, checked_read_bytes},
    corpus::Record,
    failover::{
        ATTEMPTS, CONTROL_WAIT, RPC_WINDOW, retry_read, retryable_transport, verify_action,
    },
    failure,
    wire::google::bytestream::ReadResponse,
};
use serde_json::{Value, json};
use std::net::Ipv4Addr;
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::TcpStream,
    time::{Instant, timeout, timeout_at},
};
use tonic::Streaming;

const PREFIX_BYTES: usize = 64 << 10;
const INTERRUPTED_LIMIT: usize = 96 << 10;
const RECORD_BYTES: usize = 131_089;

pub(super) async fn mid_read(port: u16, control: u16) -> Result<Value> {
    if port == 0 || control == 0 || port == control {
        return Err(failure("expected distinct nonzero endpoint and control ports").into());
    }
    let seeded = Record::new(0);
    let blob = &seeded.stdout;
    if blob.data.len() != RECORD_BYTES {
        return Err(failure("unexpected stdout size for seeded record 0").into());
    }
    let (mut client, mut body, remaining) = timeout(RPC_WINDOW, async {
        let mut client = Client::connect(port).await?;
        // This must be the first RPC. The relay budgets bytes from TCP connect.
        let mut body = client.open_read(blob, 0, 0).await?;
        let frame = body
            .message()
            .await?
            .ok_or_else(|| failure("initial read closed before the required prefix"))?;
        if frame.data.len() != PREFIX_BYTES {
            return Err(failure("initial read did not yield one 65536-byte frame").into());
        }
        let remaining = checked_read_bytes(&blob.data, &frame.data)?;
        Ok::<_, Box<dyn std::error::Error>>((client, body, remaining))
    })
    .await
    .map_err(|_| failure("initial read prefix exceeded 15 seconds"))??;

    let (prefix_to_cut_us, switched) = timeout(CONTROL_WAIT, async {
        let mut controller = TcpStream::connect((Ipv4Addr::LOCALHOST, control)).await?;
        let sent = Instant::now();
        handshake(&mut controller)
            .await
            .map_err(|error| failure(format!("mid-read control exchange: {error}")))?;
        let switched = Instant::now();
        Ok::<_, Box<dyn std::error::Error>>((switched.duration_since(sent).as_micros(), switched))
    })
    .await
    .map_err(|_| failure("mid-read controller exceeded its deadline"))??;

    let (interrupted_bytes, read_retries) = timeout_at(switched + RPC_WINDOW, async {
        let interrupted_bytes = expect_interrupted(&mut body, blob.data.len(), remaining).await?;
        drop(body);
        // One attempt was interrupted. Allow at most nine independent whole
        // reads from byte zero, each using this original Tonic channel.
        let replay_retries = retry_read(&mut client, ATTEMPTS - 2, async |client| {
            client.verify_whole_read(blob).await
        })
        .await?;
        verify_action(&mut client, &seeded).await?;
        Ok::<_, Box<dyn std::error::Error>>((interrupted_bytes, replay_retries + 1))
    })
    .await
    .map_err(|_| failure("mid-read recovery exceeded 15 seconds after switched"))??;

    Ok(json!({
        "schema": "forge-endpoint-mid-read-v1",
        "port": port,
        "resource": blob.resource(),
        "sha256": blob.digest.hash,
        "size_bytes": blob.data.len(),
        "prefix_bytes": PREFIX_BYTES,
        "interrupted_bytes": interrupted_bytes,
        "initial_transport_failures": 1,
        "read_retries": read_retries,
        "verified_bytes": blob.data.len(),
        "terminal_success": true,
        "action_verified": true,
        "written_after": 0,
        "prefix_to_cut_us": prefix_to_cut_us as u64,
        "switch_to_verified_us": switched.elapsed().as_micros() as u64,
    }))
}

async fn handshake(control: &mut (impl AsyncRead + AsyncWrite + Unpin)) -> Result<()> {
    control.write_all(b"prefix 65536\n").await?;
    let mut frame = [0; 9];
    control.read_exact(&mut frame).await?;
    if &frame != b"switched\n" {
        return Err(failure("expected the exact switched control frame").into());
    }
    Ok(())
}

async fn expect_interrupted(
    body: &mut Streaming<ReadResponse>,
    total: usize,
    mut remaining: &[u8],
) -> Result<usize> {
    loop {
        match body.message().await {
            Ok(Some(frame)) => {
                remaining = checked_read_bytes(remaining, &frame.data)?;
                if total - remaining.len() > INTERRUPTED_LIMIT || remaining.is_empty() {
                    return Err(failure(
                        "initial stream exceeded its interrupted prefix allowance",
                    )
                    .into());
                }
            }
            Ok(None) => {
                return Err(
                    failure("initial stream ended without a terminal transport failure").into(),
                );
            }
            Err(error) if retryable_transport(&error) => {
                return Ok(total - remaining.len());
            }
            Err(error) => {
                return Err(failure(format!(
                    "initial stream did not end in a recognized transport failure: {error}"
                ))
                .into());
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn controller_requires_the_exact_switch_frame() {
        for (reply, accepted) in [
            (&b"switched\n"[..], true),
            (&b"switched "[..], false),
            (&b"go\n"[..], false),
            (&b""[..], false),
        ] {
            let (mut probe, mut controller) = tokio::io::duplex(32);
            let (result, ()) = tokio::join!(handshake(&mut probe), async {
                let mut prefix = [0; 13];
                controller.read_exact(&mut prefix).await.unwrap();
                assert_eq!(&prefix, b"prefix 65536\n");
                controller.write_all(reply).await.unwrap();
                controller.shutdown().await.unwrap();
            });
            assert_eq!(result.is_ok(), accepted, "{reply:?}");
        }
    }
}
