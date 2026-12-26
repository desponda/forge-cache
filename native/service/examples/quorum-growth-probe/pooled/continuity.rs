//! Hold one partial HTTP/2 response on the worker selected for the fault.
use super::{PORT, Process, bounded, listener, process};
use crate::{
    Record, Result, Router, failure, micros,
    placement::Placement,
    wire::google::bytestream::{ReadRequest, ReadResponse},
};
use h2::RecvStream;
use prost::Message;
use std::{fs, io, net::Ipv4Addr, path::PathBuf, time::Instant};
use tokio::{net::TcpStream, task::JoinHandle};
use tonic::codegen::{Bytes, http};

pub(super) const WRITE_ID: u64 = 262;
pub(super) const WINDOW: usize = 16 << 10;
const FRAME: usize = 64 << 10;
const TCP_LIMIT: u64 = 256 << 10;
const SCAN_LIMIT: usize = 128;

pub(super) struct Held {
    body: RecvStream,
    driver: Driver,
    pub(super) client_port: u16,
}

struct Driver(JoinHandle<std::result::Result<(), h2::Error>>);

impl Drop for Driver {
    fn drop(&mut self) {
        self.0.abort();
    }
}

fn listener_inode(table: &str, client: u16) -> Result<PathBuf> {
    let local = format!("0100007F:{PORT:04X}");
    let remote = format!("0100007F:{client:04X}");
    let mut matching = table.lines().filter_map(|line| {
        let words: Vec<_> = line.split_ascii_whitespace().take(10).collect();
        (words.len() == 10 && words[1] == local && words[2] == remote && words[3] == "01")
            .then(|| words[9])
    });
    let inode = matching
        .next()
        .filter(|text| text.parse::<u64>().is_ok_and(|n| n > 0))
        .ok_or_else(|| failure("held read is missing its established server socket"))?;
    if matching.next().is_some() {
        return Err(failure("held read matches more than one server socket").into());
    }
    Ok(format!("socket:[{inode}]").into())
}

fn holds_connection(pid: u32, socket: &PathBuf) -> Result<bool> {
    for (index, entry) in fs::read_dir(format!("/proc/{pid}/fd"))?.enumerate() {
        if index >= SCAN_LIMIT {
            return Err(failure("worker descriptor scan exceeded its bound").into());
        }
        match fs::read_link(entry?.path()) {
            Ok(link) if link == *socket => return Ok(true),
            Err(error) if error.kind() != io::ErrorKind::NotFound => return Err(error.into()),
            _ => {}
        }
    }
    Ok(false)
}

pub(super) fn only_survivor(parent: u32, survivor: u32, identity: Process) -> Result<bool> {
    let mut found = false;
    for (at, task) in fs::read_dir(format!("/proc/{parent}/task"))?.enumerate() {
        if at >= SCAN_LIMIT {
            return Err(failure("pool thread scan exceeded its bound").into());
        }
        let list = match bounded(task?.path().join("children"), 1024) {
            Ok(list) => list,
            Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error.into()),
        };
        for child in list.split_ascii_whitespace() {
            let child: u32 = child.parse()?;
            if child != survivor {
                return Ok(false);
            }
            found = true;
        }
    }
    Ok(found && process(survivor)? == identity)
}

fn grpc_frame(message: &impl Message) -> Vec<u8> {
    let mut bytes = vec![0];
    bytes.extend_from_slice(&(message.encoded_len() as u32).to_be_bytes());
    message
        .encode(&mut bytes)
        .expect("Vec encoding cannot fail");
    bytes
}

fn check_prefix(expected: &[u8], actual: &[u8], offset: usize) -> Result<usize> {
    let end = offset + actual.len();
    if actual.is_empty() || end > WINDOW || expected.get(offset..end) != Some(actual) {
        return Err(failure("held read returned an invalid gRPC prefix").into());
    }
    Ok(end)
}

async fn arm_one(record: &Record, port: u16) -> Result<Held> {
    let socket = TcpStream::connect((Ipv4Addr::LOCALHOST, port)).await?;
    let client_port = socket.local_addr()?.port();
    let (sender, connection) = h2::client::Builder::new()
        .initial_window_size(WINDOW as u32)
        .handshake(socket)
        .await?;
    let driver = Driver(tokio::spawn(connection));
    let (reply, mut send) = sender.ready().await?.send_request(
        http::Request::post(format!(
            "http://127.0.0.1:{port}/google.bytestream.ByteStream/Read"
        ))
        .header("te", "trailers")
        .header("content-type", "application/grpc")
        .body(())?,
        false,
    )?;
    let request = ReadRequest {
        resource_name: format!("blobs/{}/{}", record.digest.hash, record.digest.size_bytes),
        read_offset: 0,
        read_limit: 0,
    };
    send.send_data(Bytes::from(grpc_frame(&request)), true)?;
    let response = reply.await?;
    if response.status() != 200 || response.headers().contains_key("grpc-status") {
        return Err(failure("held read did not start a successful response body").into());
    }
    let mut body = response.into_body();
    let expected = grpc_frame(&ReadResponse {
        data: Bytes::copy_from_slice(&record.data[..FRAME]),
    });
    let mut offset = 0;
    while offset < WINDOW {
        let actual = body
            .data()
            .await
            .ok_or_else(|| failure("held read ended before its prefix"))??;
        offset = check_prefix(&expected, &actual, offset)?;
        // Withhold all stream credit. The server cannot send the rest of
        // this gRPC frame or its terminal status before the fault.
    }
    Ok(Held {
        body,
        driver,
        client_port,
    })
}

impl Held {
    pub(super) async fn arm(record: &Record, victim: u32, survivor: u32) -> Result<Self> {
        for _ in 0..16 {
            let held = arm_one(record, PORT).await?;
            let socket = listener_inode(&bounded("/proc/net/tcp", TCP_LIMIT)?, held.client_port)?;
            match (
                holds_connection(victim, &socket)?,
                holds_connection(survivor, &socket)?,
            ) {
                (true, false) if listener(victim)? != socket => return Ok(held),
                (false, true) => continue,
                _ => {
                    return Err(
                        failure("held read is not bound to exactly one original worker").into(),
                    );
                }
            }
        }
        Err(failure("held read did not reach the faulted worker in 16 attempts").into())
    }

    pub(super) async fn interrupted(mut self) -> Result<&'static str> {
        let verdict = match self.body.data().await {
            Some(Err(error)) if error.is_io() => Ok("io"),
            Some(Err(error)) if error.is_reset() => Ok("reset"),
            Some(Err(error)) if error.is_go_away() => Ok("goaway"),
            _ => Err(failure("held read did not fail with a transport error").into()),
        };
        drop(self.driver);
        verdict
    }
}

pub(super) fn write_fixture() -> Result<Record> {
    let record = Record::new(WRITE_ID);
    if Placement::new(1)?.group(&record.digest_bytes) != 0 {
        return Err(failure("continuity replay must use the healthy triple").into());
    }
    Ok(record)
}

pub(super) async fn acknowledged(epoch: Instant, record: &Record) -> Result<[u64; 3]> {
    let start = micros(epoch);
    let mut router = Router::connect(PORT).await?;
    router.write_blob(record).await?;
    let ack = micros(epoch);
    // Verify exact CAS bytes, complete upload status and the original
    // ActionResult through a separate channel on the same endpoint.
    Router::connect(PORT).await?.verify(record).await?;
    Ok([start, ack, micros(epoch)])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn connection_proof_uses_established_server_side_tuple_only() {
        let key = "0100007F:4A38 0100007F:C120";
        let row = format!("1: {key} 01 0 0 0 0 0 765");
        let reverse = "1: 0100007F:C120 0100007F:4A38 01 0 0 0 0 0 899";
        assert_eq!(
            listener_inode(&format!("{reverse}\n{row}"), 0xc120).unwrap(),
            PathBuf::from("socket:[765]")
        );
        assert!(listener_inode(reverse, 0xc120).is_err());
        assert!(listener_inode(&row.replace(" 01 ", " 0A "), 0xc120).is_err());
        assert!(listener_inode(&format!("{row}\n{row}"), 0xc120).is_err());
    }

    #[tokio::test]
    async fn real_h2_partial_read_observes_the_transport_fault() {
        use std::time::Duration;
        use tokio::{net::TcpListener, sync::oneshot, time::timeout};

        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let seed = Record::new(255);
        let wire = grpc_frame(&ReadResponse {
            data: Bytes::copy_from_slice(&seed.data[..FRAME]),
        });
        let (cut, closed) = oneshot::channel();
        let server = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let mut h2 = h2::server::handshake(socket).await.unwrap();
            let (request, mut reply) = h2.accept().await.unwrap().unwrap();
            assert_eq!(request.uri().path(), "/google.bytestream.ByteStream/Read");
            let mut stream = reply.send_response(http::Response::new(()), false).unwrap();
            stream.send_data(Bytes::from(wire), false).unwrap();
            tokio::select! {
                _ = closed => {}
                _ = h2.accept() => panic!("connection ended before the fault"),
            }
        });
        let run = async {
            let held = arm_one(&seed, port).await.unwrap();
            cut.send(()).unwrap();
            assert!(matches!(
                held.interrupted().await.unwrap(),
                "io" | "reset" | "goaway"
            ));
            server.await.unwrap();
        };
        timeout(Duration::from_secs(3), run).await.unwrap();
    }

    #[test]
    fn held_prefix_rejects_mismatched_or_over_credit_data() {
        let data = vec![42; WINDOW + 1];
        assert_eq!(check_prefix(&data, &data[..WINDOW], 0).unwrap(), WINDOW);
        assert!(check_prefix(&data, &[0], 0).is_err());
        assert!(check_prefix(&data, &data, 0).is_err());
        assert!(check_prefix(&data, &[], WINDOW).is_err());
    }
}
