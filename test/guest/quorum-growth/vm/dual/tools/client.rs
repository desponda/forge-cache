//! Credit-limited single read, one fresh read retry, and exact direct copies.
#![forbid(unsafe_code)]
#[path = "large/probe.rs"]
mod large;

use bytes::Bytes;
use h2::RecvStream;
use http::{Request, StatusCode};
use std::{
    fs, io,
    net::{Ipv4Addr, SocketAddrV4},
    path::Path,
    time::Duration,
};
use tokio::{
    net::TcpStream,
    task::JoinHandle,
    time::{sleep, timeout},
};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
const BYTES: usize = 131_072;
const WINDOW: usize = 16_384;
const PORT: u16 = 19_000;
const DEADLINE: Duration = Duration::from_secs(10);
const FIXTURES: &str = include_str!("placement.tsv");

fn invalid(text: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, text)
}

fn mix(word: u64) -> u64 {
    let word = (word ^ (word >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
    let word = (word ^ (word >> 27)).wrapping_mul(0x94d049bb133111eb);
    word ^ (word >> 31)
}

fn record(id: u64) -> Result<(&'static str, Vec<u8>)> {
    let sha = FIXTURES
        .lines()
        .find_map(|line| {
            let (number, rest) = line.split_once('\t')?;
            (number.parse() == Ok(id)).then(|| rest.split_once('\t').unwrap().0)
        })
        .ok_or_else(|| invalid("unknown lab fixture"))?;
    let mut data = Vec::with_capacity(BYTES);
    data.extend_from_slice(&id.to_le_bytes());
    let start = mix(id ^ 0x2ba3a77479e9b28d);
    for word in 1..(BYTES as u64 / 8) {
        data.extend_from_slice(
            &mix(start.wrapping_add(word.wrapping_mul(0x9e3779b97f4a7c15))).to_le_bytes(),
        );
    }
    Ok((sha, data))
}

fn varint(mut value: usize, out: &mut Vec<u8>) {
    while value >= 128 {
        out.push((value as u8 & 0x7f) | 0x80);
        value >>= 7;
    }
    out.push(value as u8);
}

fn frame(tag: u8, bytes: &[u8]) -> Vec<u8> {
    let mut message = vec![tag];
    varint(bytes.len(), &mut message);
    message.extend_from_slice(bytes);
    let mut wire = vec![0];
    wire.extend_from_slice(&(message.len() as u32).to_be_bytes());
    wire.extend_from_slice(&message);
    wire
}

fn protobuf_data(wire: &[u8]) -> Result<Vec<u8>> {
    let mut cursor = wire;
    let mut decoded = Vec::with_capacity(BYTES);
    while !cursor.is_empty() {
        if cursor.len() < 5 || cursor[0] != 0 {
            return Err(invalid("bad gRPC frame").into());
        }
        let size = u32::from_be_bytes(cursor[1..5].try_into().unwrap()) as usize;
        if size == 0 || size > BYTES + 4 || cursor.len() - 5 < size {
            return Err(invalid("bad frame length").into());
        }
        let (message, next) = cursor[5..].split_at(size);
        cursor = next;
        let data = data_field(message)?;
        if decoded.len() + data.len() > BYTES {
            return Err(invalid("bad data field length").into());
        }
        decoded.extend_from_slice(data);
    }
    Ok(decoded)
}

fn data_field(message: &[u8]) -> Result<&[u8]> {
    let encoded = message
        .strip_prefix(&[0x52])
        .ok_or_else(|| invalid("not ByteStream data"))?;
    let mut size = 0;
    for (i, &byte) in encoded.iter().take(3).enumerate() {
        size |= ((byte & 0x7f) as usize) << (7 * i);
        if byte < 128 {
            let data = &encoded[i + 1..];
            if size == 0 || size != data.len() || (i > 0 && byte == 0) {
                return Err(invalid("bad data field length").into());
            }
            return Ok(data);
        }
    }
    Err(invalid("bad data field length").into())
}

struct Driver(JoinHandle<std::result::Result<(), h2::Error>>);

impl Drop for Driver {
    fn drop(&mut self) {
        self.0.abort();
    }
}

async fn connect(
    endpoint: SocketAddrV4,
    stream_window: u32,
) -> Result<(h2::client::SendRequest<Bytes>, Driver, u16)> {
    let socket = TcpStream::connect(endpoint).await?;
    let source = socket.local_addr()?.port();
    let (sender, connection) = h2::client::Builder::new()
        .initial_window_size(stream_window)
        .initial_connection_window_size(stream_window.max(65_535))
        .handshake(socket)
        .await?;
    Ok((sender, Driver(tokio::spawn(connection)), source))
}

struct Body {
    stream: RecvStream,
    _driver: Driver,
    source: u16,
}

async fn start(endpoint: SocketAddrV4, sha: &str) -> Result<Body> {
    let (sender, driver, source) = connect(endpoint, WINDOW as u32).await?;
    let (response, mut tx) = sender.ready().await?.send_request(
        Request::post(format!(
            "http://{endpoint}/google.bytestream.ByteStream/Read"
        ))
        .header("content-type", "application/grpc")
        .header("te", "trailers")
        .body(())?,
        false,
    )?;
    tx.send_data(
        Bytes::from(frame(0x0a, format!("blobs/{sha}/{BYTES}").as_bytes())),
        true,
    )?;
    let response = response.await?;
    if response.status() != StatusCode::OK || response.headers().contains_key("grpc-status") {
        return Err(invalid("read did not return a successful body").into());
    }
    Ok(Body {
        stream: response.into_body(),
        _driver: driver,
        source,
    })
}

async fn complete(endpoint: SocketAddrV4, sha: &str, expected: &[u8]) -> Result<u16> {
    timeout(DEADLINE, async {
        let mut body = start(endpoint, sha).await?;
        let mut wire = Vec::with_capacity(BYTES + 64);
        while let Some(block) = body.stream.data().await {
            let block = block?;
            if block.len() + wire.len() > BYTES + 1024 {
                return Err(invalid("response exceeds the fixture bound").into());
            }
            body.stream.flow_control().release_capacity(block.len())?;
            wire.extend_from_slice(&block);
        }
        let trailers = body
            .stream
            .trailers()
            .await?
            .ok_or_else(|| invalid("missing terminal trailers"))?;
        let values = trailers.get_all("grpc-status");
        if !values
            .iter()
            .map(|value| value.as_bytes())
            .eq([b"0".as_slice()])
            || protobuf_data(&wire)? != expected
        {
            return Err(invalid("read status or bytes did not match").into());
        }
        Ok(body.source)
    })
    .await?
}

async fn held(confirmation: &Path) -> Result<()> {
    held_at(
        SocketAddrV4::new(Ipv4Addr::LOCALHOST, PORT),
        confirmation,
        |port| {
            println!("DUAL_PREFIX port={port} wire_bytes={WINDOW}");
        },
    )
    .await
}

async fn held_at(
    endpoint: SocketAddrV4,
    confirmation: &Path,
    on_prefix: impl FnOnce(u16),
) -> Result<()> {
    let (sha, expected) = record(255)?;
    let mut body = timeout(DEADLINE, async {
        let mut body = start(endpoint, sha).await?;
        let wire = frame(0x52, &expected[..65536]);
        let mut offset = 0;
        while offset < WINDOW {
            let block = body
                .stream
                .data()
                .await
                .ok_or_else(|| invalid("short held read"))??;
            let end = offset + block.len();
            if block.is_empty() || end > WINDOW || wire[offset..end] != block[..] {
                return Err(invalid("wrong held prefix").into());
            }
            // No WINDOW_UPDATE until this connection is closed.
            offset = end;
        }
        Ok::<_, Box<dyn std::error::Error>>(body)
    })
    .await??;
    let original = body.source;
    on_prefix(original);
    timeout(Duration::from_secs(20), async {
        loop {
            match fs::symlink_metadata(confirmation) {
                Ok(meta) if meta.is_file() && meta.len() == 0 => return Ok(()),
                Ok(_) => return Err(invalid("invalid forced-stop marker")),
                Err(error) if error.kind() == io::ErrorKind::NotFound => {
                    sleep(Duration::from_millis(20)).await
                }
                Err(error) => return Err(error),
            }
        }
    })
    .await??;
    let failure = match timeout(DEADLINE, body.stream.data()).await? {
        Some(Err(error)) if error.is_io() => "io",
        Some(Err(error)) if error.is_reset() => "reset",
        Some(Err(error)) if error.is_go_away() => "goaway",
        _ => return Err(invalid("held read did not fail at the transport").into()),
    };
    println!("DUAL_INTERRUPTED port={original} kind={failure}");
    // Keep the old TCP socket alive while obtaining a fresh connection.
    let port = complete(endpoint, sha, &expected).await?;
    if original == port {
        return Err(invalid("retry reused original client port").into());
    }
    println!("DUAL_RETRY port={port} bytes={BYTES} id=255 sha256={sha}");
    drop(body);
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().skip(1).take(4).collect();
    match args.as_slice() {
        [verb] if verb == "held" => held(Path::new("/host/router-b-stopped")).await,
        [verb, owner, id] if verb == "direct" => {
            let slot = owner.parse::<u8>()?;
            let id = id.parse::<u64>()?;
            if !(1..=6).contains(&slot) {
                return Err(invalid("invalid owner").into());
            }
            let endpoint = SocketAddrV4::new(
                Ipv4Addr::new(192, 0, 2, 2 + 4 * (slot - 1)),
                19100 + u16::from(slot),
            );
            let (sha, expected) = record(id)?;
            complete(endpoint, sha, &expected).await?;
            println!("DUAL_COPY owner={slot} id={id} bytes={BYTES} sha256={sha}");
            Ok(())
        }
        [verb, bootstrap, route] if verb == "large-live-stream" => {
            large::live_stream(Path::new(bootstrap), Path::new(route)).await
        }
        [verb, bootstrap, route] if verb == "large-live-repair" => {
            large::live_repair(Path::new(bootstrap), Path::new(route)).await
        }
        [verb, bootstrap, route] if verb == "large-bazel-live-repair" => {
            large::bazel_live_repair(Path::new(bootstrap), Path::new(route)).await
        }
        [verb, bootstrap, route] => {
            let phase = large::Phase::parse(verb).ok_or_else(|| invalid("unknown client verb"))?;
            large::run(phase, Path::new(bootstrap), Path::new(route)).await
        }
        _ => Err(invalid("usage: client held | direct OWNER ID | large-{seed,pending,active,cold,disk-loss,disk-candidate,disk-recovered,live-stream,live-repair,bazel-live-repair} BOOTSTRAP ROUTE").into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::net::TcpListener;

    async fn fixture() -> (TcpListener, SocketAddrV4) {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let std::net::SocketAddr::V4(endpoint) = listener.local_addr().unwrap() else {
            unreachable!()
        };
        (listener, endpoint)
    }

    async fn reply(listener: TcpListener, data: Vec<u8>, status: Option<&str>) {
        let (socket, _) = listener.accept().await.unwrap();
        let mut conn = h2::server::handshake(socket).await.unwrap();
        let (_, mut sender) = conn.accept().await.unwrap().unwrap();
        let mut stream = sender
            .send_response(http::Response::new(()), false)
            .unwrap();
        stream
            .send_data(Bytes::from(data), status.is_none())
            .unwrap();
        if let Some(status) = status {
            let mut trailers = http::HeaderMap::new();
            trailers.insert("grpc-status", status.parse().unwrap());
            stream.send_trailers(trailers).unwrap();
        }
        let _ = conn.accept().await;
    }

    #[tokio::test]
    async fn checks_bytes_and_terminal_status() {
        let (digest, expected) = record(255).unwrap();
        let mut wrong = expected.clone();
        wrong[0] ^= 1;
        for (wire, status, accepted) in [
            (frame(0x52, &expected), Some("0"), true),
            (frame(0x52, &wrong), Some("0"), false),
            (frame(0x52, &expected), Some("14"), false),
            (frame(0x52, &expected), None, false),
            (frame(0x52, &vec![0; BYTES + 2048]), Some("0"), false),
            (vec![0, 0, 0, 0, 2, 0x52, 1], Some("0"), false),
        ] {
            let (listener, endpoint) = fixture().await;
            let server = tokio::spawn(reply(listener, wire, status));
            let result = timeout(
                Duration::from_secs(2),
                complete(endpoint, digest, &expected),
            )
            .await;
            assert_eq!(result.expect("test response deadline").is_ok(), accepted);
            server.abort();
        }
    }

    #[tokio::test]
    async fn transport_cut_allows_one_fresh_read_without_a_write() {
        let (listener, endpoint) = fixture().await;
        let tmp =
            std::env::var_os("DUAL_TEST_TMP").expect("set DUAL_TEST_TMP to a private directory");
        let marker = std::path::PathBuf::from(tmp).join("router-b-stopped");
        assert!(!marker.exists());
        let signal = marker.clone();
        let (prefix, reached) = tokio::sync::oneshot::channel();
        let server = async {
            let (socket, first) = listener.accept().await.unwrap();
            let mut conn = h2::server::handshake(socket).await.unwrap();
            let (request, mut sender) = conn.accept().await.unwrap().unwrap();
            assert_eq!(request.uri().path(), "/google.bytestream.ByteStream/Read");
            let mut stream = sender
                .send_response(http::Response::new(()), false)
                .unwrap();
            let (_, bytes) = record(255).unwrap();
            let wire = frame(0x52, &bytes[..65536]);
            stream
                .send_data(Bytes::copy_from_slice(&wire[..WINDOW]), false)
                .unwrap();
            tokio::select! {
                result = reached => assert_eq!(result.unwrap(), first.port()),
                _ = conn.accept() => panic!("held transport ended before prefix"),
            }
            fs::File::create_new(&signal).unwrap();
            drop(conn);
            let (socket, second) = listener.accept().await.unwrap();
            assert_ne!(first, second);
            let mut conn = h2::server::handshake(socket).await.unwrap();
            let (request, mut sender) = conn.accept().await.unwrap().unwrap();
            assert_eq!(request.uri().path(), "/google.bytestream.ByteStream/Read");
            let mut stream = sender
                .send_response(http::Response::new(()), false)
                .unwrap();
            stream
                .send_data(Bytes::from(frame(0x52, &bytes)), false)
                .unwrap();
            let mut trailers = http::HeaderMap::new();
            trailers.insert("grpc-status", "0".parse().unwrap());
            stream.send_trailers(trailers).unwrap();
            let _ = conn.accept().await;
        };
        let result = timeout(Duration::from_secs(3), async {
            let (result, ()) = tokio::join!(
                held_at(endpoint, &marker, |port| prefix.send(port).unwrap()),
                server
            );
            result
        })
        .await;
        fs::remove_file(marker).unwrap();
        result
            .expect("interrupted and fresh fixture deadline")
            .unwrap();
    }
}
