//! Hold an admitted ByteStream upload across two SIGTERM deliveries.
mod h2_observer;

use super::{
    Fixture, Result,
    rpc::{Blob, Client},
};
use crate::{
    support::Service,
    wire::google::bytestream::{WriteRequest, WriteResponse},
};
use h2_observer::{Observation, Observed};
use http_body_util::{BodyExt, StreamBody};
use hyper::{
    Request,
    body::{Bytes, Frame},
    client::conn::http2,
};
use hyper_util::rt::{TokioExecutor, TokioIo};
use prost::Message;
use std::{convert::Infallible, path::Path, sync::mpsc::Receiver, time::Duration};
use tokio::{
    net::TcpStream,
    sync::{mpsc, watch},
    task::JoinHandle,
    time::{sleep, timeout},
};
use tokio_stream::wrappers::ReceiverStream;

const PHASE: Duration = Duration::from_secs(5);
const START_EXIT: Duration = Duration::from_secs(10);
const FRAME: usize = 64 << 10;
const FIXTURE_BYTES: usize = (1 << 20) + 35;
const UPLOAD_WINDOW: usize = 128 << 10;
const DRAIN_LINE: &[u8] = b"draining gRPC requests";

type Body = StreamBody<ReceiverStream<std::result::Result<Frame<Bytes>, Infallible>>>;

struct Connection {
    sender: http2::SendRequest<Body>,
    observe: watch::Receiver<Observation>,
    driver: JoinHandle<hyper::Result<()>>,
}

impl Connection {
    async fn new(service: &Service) -> Result<Self> {
        let address = service.ready.address;
        let socket = timeout(PHASE, TcpStream::connect(address)).await??;
        let (observed, observe) = Observed::new(socket);
        let (sender, driver) = timeout(
            PHASE,
            http2::handshake(TokioExecutor::new(), TokioIo::new(observed)),
        )
        .await??;
        Ok(Self {
            sender,
            observe,
            driver: tokio::spawn(driver),
        })
    }

    async fn wait(
        &mut self,
        label: &str,
        predicate: impl FnMut(&Observation) -> bool,
    ) -> Result<Observation> {
        match timeout(PHASE, self.observe.wait_for(predicate)).await {
            Ok(Ok(observation)) => Ok(*observation),
            Ok(Err(_)) => Err(format!("connection closed before {label}").into()),
            Err(_) => Err(format!("{label} timed out").into()),
        }
    }
}

impl Drop for Connection {
    fn drop(&mut self) {
        self.driver.abort();
    }
}

fn grpc_frame(message: &impl Message, buffer: &mut Vec<u8>) {
    buffer.push(0);
    buffer.extend_from_slice(&(message.encoded_len() as u32).to_be_bytes());
    message
        .encode(buffer)
        .expect("Vec can hold a bounded fixture frame");
}

fn upload_frames(blob: &Blob) -> (Vec<u8>, Vec<u8>) {
    let mut prefix = Vec::with_capacity(blob.bytes.len());
    let mut last = Vec::new();
    for (i, chunk) in blob.bytes.chunks(FRAME).enumerate() {
        let offset = i * FRAME;
        let finish = offset + chunk.len() == blob.bytes.len();
        let message = WriteRequest {
            resource_name: if offset == 0 {
                blob.upload_name("term-drain")
            } else {
                String::new()
            },
            write_offset: offset as i64,
            data: chunk.to_vec(),
            finish_write: finish,
        };
        grpc_frame(&message, if finish { &mut last } else { &mut prefix });
    }
    (prefix, last)
}

fn pending(observation: Observation) -> Result<()> {
    if observation.upload_headers || observation.upload_reset {
        return Err(
            format!("upload replied or reset before its final frame: {observation:?}").into(),
        );
    }
    Ok(())
}

fn goaway(observation: Observation) -> Result<()> {
    if !matches!(observation.goaway, Some((1.., 0))) {
        return Err(format!(
            "GOAWAY excluded the admitted upload or carried an error: {observation:?}"
        )
        .into());
    }
    pending(observation)
}

fn acknowledgement(wire: &[u8], expected: i64) -> Result<()> {
    if wire.len() < 5
        || wire[0] != 0
        || u32::from_be_bytes(wire[1..5].try_into().unwrap()) as usize != wire.len() - 5
    {
        return Err("expected exactly one uncompressed gRPC acknowledgement frame".into());
    }
    let reply = WriteResponse::decode(&wire[5..])?;
    if reply.committed_size != expected {
        return Err(format!(
            "expected {expected} committed bytes, got {}",
            reply.committed_size
        )
        .into());
    }
    Ok(())
}

async fn drain_diagnostic(watch: Receiver<()>, role: &'static str) -> Result<()> {
    tokio::task::spawn_blocking(move || watch.recv_timeout(PHASE))
        .await?
        .map_err(|error| format!("{role}: waiting for drain diagnostic: {error}").into())
}

async fn clean_exit(mut service: Service, role: &'static str) -> Result<()> {
    let exit = tokio::task::spawn_blocking(move || service.wait(START_EXIT))
        .await?
        .map_err(|error| format!("{role}: clean exit: {error}"))?;
    if !exit.status.success() {
        return Err(format!("{role}: expected clean exit: {exit:?}").into());
    }
    Ok(())
}

async fn finish_upload(owner: Service, watch: Receiver<()>, blob: &Blob) -> Result<()> {
    let mut conn = Connection::new(&owner).await?;
    let (prefix, last) = upload_frames(blob);
    let needed = prefix.len().saturating_sub(UPLOAD_WINDOW);
    let (tx, rx) = mpsc::channel(1);
    let request = Request::post(format!(
        "http://{}/google.bytestream.ByteStream/Write",
        owner.ready.address
    ))
    .header("content-type", "application/grpc")
    .header("te", "trailers")
    .body(StreamBody::new(ReceiverStream::new(rx)))?;
    let response = conn.sender.send_request(request);
    timeout(PHASE, tx.send(Ok(Frame::data(Bytes::from(prefix))))).await??;
    let observation = conn
        .wait("admitted upload credit", |state| {
            state.upload_credit >= needed || state.upload_headers || state.upload_reset
        })
        .await?;
    pending(observation)?;
    if observation.goaway.is_some() {
        return Err("upload connection received GOAWAY before SIGTERM".into());
    }

    owner.signal_terminate(PHASE)?;
    let (observed, ()) = tokio::try_join!(
        conn.wait("upload GOAWAY", |state| state.goaway.is_some()
            || state.upload_reset),
        drain_diagnostic(watch, "upload owner")
    )?;
    goaway(observed)?;

    owner.signal_terminate(PHASE)?;
    sleep(Duration::from_millis(50)).await;
    if conn.driver.is_finished() {
        return Err("repeated SIGTERM closed the admitted upload connection".into());
    }
    pending(*conn.observe.borrow())?;
    timeout(PHASE, tx.send(Ok(Frame::data(Bytes::from(last))))).await??;
    drop(tx);

    timeout(START_EXIT, async {
        let response = response.await?;
        if response.status() != 200 {
            return Err(format!("unexpected upload HTTP status {}", response.status()).into());
        }
        let mut body = response.into_body();
        let mut wire = Vec::new();
        let mut status = None;
        while let Some(frame) = body.frame().await {
            let frame = frame?;
            if let Some(data) = frame.data_ref() {
                if data.len() > 64 - wire.len() {
                    return Err("upload acknowledgement exceeded 64 bytes".into());
                }
                wire.extend_from_slice(data);
            }
            if let Some(trailers) = frame.trailers_ref() {
                status = trailers.get("grpc-status").cloned();
            }
        }
        if status.as_ref().is_none_or(|value| value != "0") {
            return Err(format!("expected successful upload trailers, got {status:?}").into());
        }
        acknowledgement(&wire, blob.digest.size_bytes)
    })
    .await
    .map_err(|_| "upload acknowledgement timed out")??;
    clean_exit(owner, "upload owner").await
}

async fn idle(service: Service, watch: Receiver<()>, role: &'static str) -> Result<()> {
    let mut conn = Connection::new(&service).await?;
    conn.wait("peer SETTINGS", |state| state.settings).await?;
    service.signal_terminate(PHASE)?;
    drain_diagnostic(watch, role).await?;
    clean_exit(service, role).await
}

fn start_watched(fixture: &Fixture, cmd: std::process::Command) -> Result<(Service, Receiver<()>)> {
    let (service, watch) = fixture
        .root
        .start_watching_stderr(cmd, START_EXIT, DRAIN_LINE)?;
    if service.ready.inventory.is_some() {
        return Err("unexpected inventory listener".into());
    }
    Ok((service, watch))
}

fn owner_command(fixture: &Fixture, dir: &Path) -> std::process::Command {
    let mut cmd = fixture.command();
    cmd.arg(dir).arg("0");
    cmd
}

fn payload() -> Blob {
    Blob::new(
        (0..FIXTURE_BYTES)
            .map(|i| ((i * 13 + (i >> 12)) & 255) as u8)
            .collect(),
    )
}

pub(super) async fn exercise(fixture: &Fixture) -> Result<()> {
    let first = fixture.root.store("term-owner")?;
    let (owner, watch) = start_watched(fixture, owner_command(fixture, &first))?;
    let blob = payload();
    finish_upload(owner, watch, &blob).await?;

    let reopened = fixture.start(owner_command(fixture, &first))?;
    let client = Client::connect(&reopened).await?;
    client.verify(&[&blob], &[]).await?;
    drop(client);

    let mut frontend = fixture.command();
    frontend
        .arg("frontend")
        .arg(reopened.ready.address.port().to_string())
        .arg("0");
    let (frontend, watch) = start_watched(fixture, frontend)?;
    idle(frontend, watch, "frontend").await?;

    let second = fixture.start(owner_command(fixture, &fixture.root.store("term-second")?))?;
    let third = fixture.start(owner_command(fixture, &fixture.root.store("term-third")?))?;
    let ports = [&reopened, &second, &third].map(|service| service.ready.address.port());
    let [a, b, c] = ports;
    let mut router = fixture.command();
    router
        .arg("cluster")
        .arg(fixture.root.store("term-actions")?)
        .arg("0")
        .arg(format!("{a},{b},{c}"));
    let (router, watch) = start_watched(fixture, router)?;
    idle(router, watch, "router").await?;

    println!(
        "{{\"fixture\":\"sigterm-drain-v1\",\"acknowledgedBytes\":{},\"idleRoles\":[\"frontend\",\"router\"]}}",
        blob.bytes.len()
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn requires_a_clean_goaway_including_the_upload() {
        let observed = |last, error| Observation {
            goaway: Some((last, error)),
            ..Observation::default()
        };
        assert!(goaway(observed(1, 0)).is_ok());
        assert!(goaway(observed(0, 0)).is_err());
        assert!(goaway(observed(1, 2)).is_err());
        assert!(
            goaway(Observation {
                upload_reset: true,
                ..observed(1, 0)
            })
            .is_err()
        );
    }

    #[test]
    fn validates_the_acknowledgement_size_and_framing() {
        let mut wire = Vec::new();
        grpc_frame(
            &WriteResponse {
                committed_size: FIXTURE_BYTES as i64,
            },
            &mut wire,
        );
        assert!(acknowledgement(&wire, FIXTURE_BYTES as i64).is_ok());
        assert!(acknowledgement(&wire, FIXTURE_BYTES as i64 - 1).is_err());
        assert!(acknowledgement(&wire[..wire.len() - 1], FIXTURE_BYTES as i64).is_err());
        let mut extra = wire.clone();
        extra.extend(&wire);
        assert!(acknowledgement(&extra, FIXTURE_BYTES as i64).is_err());
        wire[0] = 1;
        assert!(acknowledgement(&wire, FIXTURE_BYTES as i64).is_err());
    }

    #[test]
    fn final_frame_is_withheld_after_sixteen_full_payload_frames() {
        let blob = payload();
        assert_eq!(blob.bytes.len(), 1_048_611);
        assert_eq!(
            blob.digest.hash,
            "44f7cd2474feb8f0f475b6f5bf632636a6e2d90dd014952b98d9a90e0d772be4"
        );
        let (mut prefix, mut final_frame) = upload_frames(&blob);
        let mut frames = Vec::new();
        let mut read = |bytes: &mut Vec<u8>| {
            while !bytes.is_empty() {
                assert_eq!(bytes[0], 0);
                let size = u32::from_be_bytes(bytes[1..5].try_into().unwrap()) as usize;
                frames.push(WriteRequest::decode(&bytes[5..5 + size]).unwrap());
                bytes.drain(..5 + size);
            }
        };
        read(&mut prefix);
        read(&mut final_frame);
        assert_eq!(frames.len(), 17);
        for (i, frame) in frames.iter().enumerate() {
            assert_eq!(frame.write_offset, (i * FRAME) as i64);
            assert_eq!(frame.data.len(), if i == 16 { 35 } else { 65536 });
            assert_eq!(frame.finish_write, i == 16);
            assert_eq!(frame.resource_name.is_empty(), i != 0);
        }
        let bytes: Vec<_> = frames.into_iter().flat_map(|frame| frame.data).collect();
        assert_eq!(bytes, blob.bytes);
    }
}
