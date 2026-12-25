//! Verify a controlled loopback endpoint switch on one existing gRPC channel.
use crate::{
    Result, check_action,
    client::{Client, Visibility, expect_error},
    corpus::Record,
    failure,
};
use serde_json::{Value, json};
use std::{error::Error as _, io, net::Ipv4Addr, time::Duration};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::TcpStream,
    time::{Instant, sleep, timeout, timeout_at},
};
use tonic::{Code, Status};

pub(super) const CONTROL_WAIT: Duration = Duration::from_secs(30);
pub(super) const RPC_WINDOW: Duration = Duration::from_secs(15);
pub(super) const ATTEMPTS: usize = 10;
const BACKOFF: Duration = Duration::from_millis(100);

pub(super) async fn run(port: u16, control: u16) -> Result<Value> {
    if port == 0 || control == 0 || port == control {
        return Err(failure("expected distinct nonzero endpoint and control ports").into());
    }
    let seeded = Record::new(0);
    let mut client = timeout(RPC_WINDOW, async {
        let mut client = Client::connect(port).await?;
        verify_record(&mut client, &seeded).await?;
        Ok::<_, Box<dyn std::error::Error>>(client)
    })
    .await
    .map_err(|_| failure("pre-switch verification exceeded its deadline"))??;

    timeout(CONTROL_WAIT, async {
        let mut controller = TcpStream::connect((Ipv4Addr::LOCALHOST, control)).await?;
        handshake(&mut controller).await
    })
    .await
    .map_err(|_| failure("endpoint controller exceeded its deadline"))??;
    let go = Instant::now();
    let (read_retries, recovery_us) = timeout_at(go + RPC_WINDOW, async {
        // Only the read probes of preseeded immutable blobs can be repeated.
        // A transport interruption may leave the first read partly delivered.
        // Each retry starts verification from scratch on the same channel.
        let read_retries = retry_read(&mut client, ATTEMPTS - 1, async |client| {
            client.check_blobs(&seeded, Visibility::Present).await?;
            Ok(())
        })
        .await?;
        verify_action(&mut client, &seeded).await?;
        let recovery_us = go.elapsed().as_micros() as u64;

        let fresh = Record::new(1);
        client
            .require_missing(fresh.blobs().map(|blob| blob.digest.clone()).into())
            .await?;
        expect_error(
            "fresh GetActionResult",
            client.action(&fresh.action).await?,
            &[Code::NotFound],
        )?;
        client.write_blobs(&fresh, false).await?;
        let expected = fresh.result(false);
        check_action(
            "fresh action update",
            client.update(&fresh.action, &expected).await?,
            &expected,
        )?;
        verify_record(&mut client, &fresh).await?;
        Ok::<_, Box<dyn std::error::Error>>((read_retries, recovery_us))
    })
    .await
    .map_err(|_| failure("post-switch verification exceeded 15 seconds"))??;

    Ok(json!({
        "schema": "forge-endpoint-v1",
        "port": port,
        "verified_before": 1,
        "verified_after": 2,
        "written_after": 1,
        "read_retries": read_retries,
        "recovery_us": recovery_us,
    }))
}

async fn handshake(control: &mut (impl AsyncRead + AsyncWrite + Unpin)) -> Result<()> {
    control.write_all(b"ready\n").await?;
    let mut frame = [0; 3];
    control.read_exact(&mut frame).await?;
    if &frame != b"go\n" {
        return Err(failure("expected the exact go control frame").into());
    }
    Ok(())
}

async fn verify_record(client: &mut Client, record: &Record) -> Result<()> {
    verify_action(client, record).await?;
    client.check_blobs(record, Visibility::Present).await?;
    Ok(())
}

pub(super) async fn verify_action(client: &mut Client, record: &Record) -> Result<()> {
    check_action(
        "failover action lookup",
        client.action(&record.action).await?,
        &record.result(false),
    )
}

pub(super) async fn retry_read<C>(
    client: &mut C,
    retry_limit: usize,
    mut read: impl AsyncFnMut(&mut C) -> Result<()>,
) -> Result<usize> {
    for retries in 0..retry_limit {
        match read(client).await {
            Ok(()) => return Ok(retries),
            Err(error) if retryable_transport(error.as_ref()) => sleep(BACKOFF).await,
            Err(error) => return Err(error),
        }
    }
    read(client).await?;
    Ok(retry_limit)
}

fn connection_io(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::ConnectionAborted
            | io::ErrorKind::ConnectionRefused
            | io::ErrorKind::ConnectionReset
            | io::ErrorKind::BrokenPipe
            | io::ErrorKind::UnexpectedEof
    )
}

pub(super) fn retryable_transport(error: &(dyn std::error::Error + 'static)) -> bool {
    let Some(status) = error.downcast_ref::<Status>() else {
        return false;
    };
    if !matches!(
        status.code(),
        Code::Unavailable | Code::Unknown | Code::Cancelled | Code::Internal
    ) {
        return false;
    }
    // Status codes and messages alone also describe server-side refusals.
    // Follow the local typed cause and only accept connection failures.
    let mut source = status.source();
    while let Some(cause) = source {
        if cause.downcast_ref::<io::Error>().is_some_and(connection_io)
            || cause.downcast_ref::<hyper::Error>().is_some_and(|error| {
                error.is_closed() || error.is_canceled() || error.is_incomplete_message()
            })
        {
            return true;
        }
        #[cfg(target_os = "linux")]
        if cause.downcast_ref::<h2::Error>().is_some_and(|error| {
            error.get_io().is_some_and(connection_io)
                || (error.is_remote()
                    && ((error.is_reset() && error.reason() == Some(h2::Reason::REFUSED_STREAM))
                        || (error.is_go_away() && error.reason() == Some(h2::Reason::NO_ERROR))))
        }) {
            return true;
        }
        source = cause.source();
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    fn local_status(code: Code, kind: io::ErrorKind) -> Status {
        let mut status = Status::new(code, "test status");
        status.set_source(Arc::new(io::Error::from(kind)));
        status
    }

    #[test]
    fn only_typed_connection_failures_are_retryable() {
        for kind in [
            io::ErrorKind::BrokenPipe,
            io::ErrorKind::ConnectionReset,
            io::ErrorKind::ConnectionRefused,
        ] {
            assert!(retryable_transport(&local_status(Code::Unknown, kind)));
        }
        for error in [
            Status::unavailable("transport error: broken pipe"),
            Status::unavailable("metadata quorum unavailable"),
            Status::cancelled("cancelled"),
            local_status(Code::DataLoss, io::ErrorKind::ConnectionReset),
            local_status(Code::Unavailable, io::ErrorKind::InvalidData),
            local_status(Code::Unavailable, io::ErrorKind::TimedOut),
        ] {
            assert!(!retryable_transport(&error), "{error:?}");
        }
        assert!(!retryable_transport(&io::Error::from(
            io::ErrorKind::BrokenPipe
        )));
    }

    #[tokio::test]
    async fn retry_count_is_bounded_and_a_later_refusal_is_final() {
        let read = async |attempts: &mut usize| -> Result<()> {
            *attempts += 1;
            Err(local_status(Code::Unavailable, io::ErrorKind::BrokenPipe).into())
        };
        let mut calls = 0;
        assert!(retry_read(&mut calls, ATTEMPTS - 1, read).await.is_err());
        assert_eq!(calls, 10);

        for success in [false, true] {
            let mut calls = 0;
            let result = retry_read(&mut calls, ATTEMPTS - 1, async |attempts| {
                *attempts += 1;
                if *attempts == 1 {
                    Err(local_status(Code::Unknown, io::ErrorKind::ConnectionReset).into())
                } else if success {
                    Ok(())
                } else {
                    Err(Status::unavailable("remote refusal").into())
                }
            })
            .await;
            assert_eq!(calls, 2);
            if success {
                assert_eq!(result.unwrap(), 1);
            } else {
                assert_eq!(
                    result
                        .unwrap_err()
                        .downcast_ref::<Status>()
                        .unwrap()
                        .message(),
                    "remote refusal"
                );
            }
        }
    }

    #[tokio::test]
    async fn controller_exchange_checks_newlines_and_short_frames() {
        for (frame, accepted) in [
            (&b"go\n"[..], true),
            (&b"go "[..], false),
            (&b"go"[..], false),
        ] {
            let (mut probe, mut controller) = tokio::io::duplex(8);
            let (response, ()) = tokio::join!(handshake(&mut probe), async {
                let mut ready = [0; 6];
                controller.read_exact(&mut ready).await.unwrap();
                assert_eq!(&ready, b"ready\n");
                controller.write_all(frame).await.unwrap();
                controller.shutdown().await.unwrap();
            });
            assert_eq!(response.is_ok(), accepted);
        }
    }
}
