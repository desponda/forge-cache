//! One bounded gRPC exchange on the dual client's HTTP/2 transport.
use super::{
    Result, Target,
    action_response::{Value, Wire},
    connect, invalid,
};
use bytes::{Buf, Bytes, BytesMut};
use h2::{
    RecvStream, SendStream,
    client::{ResponseFuture, SendRequest},
};
use http::{HeaderMap, Request, StatusCode};
use std::future::poll_fn;
use tokio::sync::oneshot;

const MAX_MESSAGE: usize = (64 << 10) + 16;
const MAX_FRAMES: usize = 16_384;
// Leave enough stream and connection credit for sustained large reads.
// This does not affect the legacy held-read client's 16 KiB window.
const LARGE_WINDOW: u32 = 256 << 10;
const CAPABILITIES: &str = "/build.bazel.remote.execution.v2.Capabilities/GetCapabilities";
const STANDARD_PIN: &str = "x-forge-static-replica-v1";
const LARGE_PIN: &str = "x-forge-large-replica-v1";

pub(super) fn envelope(message: &[u8]) -> Bytes {
    let mut wire = Vec::with_capacity(5 + message.len());
    wire.push(0);
    wire.extend_from_slice(&(message.len() as u32).to_be_bytes());
    wire.extend_from_slice(message);
    wire.into()
}

/// One HTTP/2 connection. A lost connection must fail every subsequent
/// request in a held-client probe, without an implicit client retry.
pub(super) struct Session<'a> {
    pub(super) target: Target<'a>,
    pub(super) source_port: u16,
    sender: SendRequest<Bytes>,
    _driver: super::super::Driver,
}

impl<'a> Session<'a> {
    pub(super) async fn open(target: Target<'a>) -> Result<Self> {
        let (sender, driver, source_port) = connect(target.endpoint, LARGE_WINDOW).await?;
        Ok(Self {
            target,
            source_port,
            sender,
            _driver: driver,
        })
    }

    pub(super) async fn call(
        &self,
        path: &str,
        request: impl Iterator<Item = Bytes>,
        code: u8,
        check: impl FnMut(&[u8]) -> Result<()>,
    ) -> Result<usize> {
        exchange(self.sender.clone(), self.target, path, request, code, check).await
    }

    pub(super) async fn held_read(
        &self,
        path: &str,
        request: Bytes,
        hold: Hold,
        check: impl FnMut(&[u8]) -> Result<()>,
    ) -> Result<usize> {
        exchange_with_identity(
            self.sender.clone(),
            self.target,
            path,
            std::iter::once(request),
            ReplyPlan {
                code: 0,
                identity: Identity::Expected(None),
                hold: Some(hold),
            },
            check,
        )
        .await
    }
}

async fn call(
    target: Target<'_>,
    path: &str,
    request: impl Iterator<Item = Bytes>,
    code: u8,
    check: impl FnMut(&[u8]) -> Result<()>,
) -> Result<usize> {
    Session::open(target)
        .await?
        .call(path, request, code, check)
        .await
}

async fn exchange(
    sender: SendRequest<Bytes>,
    target: Target<'_>,
    path: &str,
    request: impl Iterator<Item = Bytes>,
    code: u8,
    check: impl FnMut(&[u8]) -> Result<()>,
) -> Result<usize> {
    let identity = target.pin.filter(|_| path == CAPABILITIES && code == 0);
    exchange_with_identity(
        sender,
        target,
        path,
        request,
        ReplyPlan {
            code,
            identity: Identity::Expected(identity),
            hold: None,
        },
        check,
    )
    .await
}

enum Identity<'a> {
    Expected(Option<&'a str>),
    Discover(&'a mut Option<String>),
}

struct ReplyPlan<'a> {
    code: u8,
    identity: Identity<'a>,
    hold: Option<Hold>,
}

async fn exchange_with_identity(
    sender: SendRequest<Bytes>,
    target: Target<'_>,
    path: &str,
    request: impl Iterator<Item = Bytes>,
    reply: ReplyPlan<'_>,
    check: impl FnMut(&[u8]) -> Result<()>,
) -> Result<usize> {
    let mut builder = Request::post(format!("http://{}{path}", target.endpoint))
        .header("content-type", "application/grpc")
        .header("te", "trailers")
        .header("grpc-timeout", "30S");
    if let Some(pin) = target.pin {
        builder = builder.header(STANDARD_PIN, format!("large-v1.{pin}"));
    }
    let (response, sender) = sender
        .ready()
        .await?
        .send_request(builder.body(())?, false)?;
    let ((), frames) = tokio::try_join!(
        send(sender, request),
        receive_with_hold(response, reply.code, reply.identity, reply.hold, check)
    )?;
    Ok(frames)
}

pub(super) async fn prove_owner(target: Target<'_>) -> Result<()> {
    if target.pin.is_none() {
        return Err(invalid("missing expected owner pin").into());
    }
    let mut seen = false;
    let count = call(
        target,
        CAPABILITIES,
        std::iter::once(envelope(&[])),
        0,
        |message| {
            if std::mem::replace(&mut seen, true) || message.len() > 4096 {
                return Err(invalid("duplicate or oversized owner capability response").into());
            }
            Ok(())
        },
    )
    .await
    .map_err(|error| format!("{} capabilities: {error}", target.label))?;
    if count != 1 {
        return Err(invalid("expected one complete owner capability response").into());
    }
    Ok(())
}

/// Pin discovery is confined to the candidate's Capabilities exchange.
pub(super) async fn candidate_pin(target: Target<'_>) -> Result<String> {
    if target.pin.is_some() {
        return Err(invalid("candidate discovery requires an unpinned request").into());
    }
    let (sender, _driver, _) = connect(target.endpoint, LARGE_WINDOW).await?;
    let mut pin = None;
    let count = exchange_with_identity(
        sender,
        target,
        CAPABILITIES,
        std::iter::once(envelope(&[])),
        ReplyPlan {
            code: 0,
            identity: Identity::Discover(&mut pin),
            hold: None,
        },
        check_large_limit,
    )
    .await?;
    if count != 1 {
        return Err(invalid("expected one complete candidate capability response").into());
    }
    pin.ok_or_else(|| invalid("candidate omitted its typed identity").into())
}

pub(super) async fn reject_retired(target: Target<'_>) -> Result<()> {
    if target.pin.is_none() {
        return Err(invalid("retired owner fence requires its old pin").into());
    }
    let count = call(
        target,
        CAPABILITIES,
        std::iter::once(envelope(&[])),
        14,
        |_| Err(invalid("retired pin unexpectedly returned capabilities").into()),
    )
    .await?;
    if count != 0 {
        return Err(invalid("retired pin returned a response body").into());
    }
    Ok(())
}

fn check_large_limit(message: &[u8]) -> Result<()> {
    if message.len() > 4096 {
        return Err(invalid("candidate capability response too large").into());
    }
    let mut server = Wire(message);
    let mut limit = None;
    while let Some((tag, value)) = server.next()? {
        if tag >> 3 == 1 {
            let Value::Bytes(cache) = value else {
                return Err(invalid("invalid cache capability field").into());
            };
            if limit.is_some() {
                return Err(invalid("duplicate cache capabilities").into());
            }
            let mut cache = Wire(cache);
            let mut found = None;
            while let Some((tag, value)) = cache.next()? {
                if tag >> 3 == 8 {
                    let Value::Integer(size) = value else {
                        return Err(invalid("invalid CAS size limit").into());
                    };
                    if found.replace(size).is_some() {
                        return Err(invalid("duplicate CAS size limit").into());
                    }
                }
            }
            limit = found;
            if limit != Some(128 << 20) {
                return Err(invalid("candidate lacks the large CAS limit").into());
            }
        }
    }
    if limit.is_none() {
        return Err(invalid("candidate omitted its large CAS limit").into());
    }
    Ok(())
}

async fn send(mut stream: SendStream<Bytes>, requests: impl Iterator<Item = Bytes>) -> Result<()> {
    let mut requests = requests.peekable();
    while let Some(mut message) = requests.next() {
        let last = requests.peek().is_none();
        while !message.is_empty() {
            stream.reserve_capacity(message.len());
            let capacity = match stream.capacity() {
                0 => poll_fn(|cx| stream.poll_capacity(cx))
                    .await
                    .ok_or_else(|| invalid("write stream closed before request completion"))??,
                n => n,
            };
            if capacity != 0 {
                let chunk = message.split_to(capacity.min(message.len()));
                stream.send_data(chunk, last && message.is_empty())?;
            }
        }
    }
    Ok(())
}

fn exact(headers: &HeaderMap, key: &'static str, value: &[u8]) -> bool {
    headers
        .get_all(key)
        .iter()
        .map(|v| v.as_bytes())
        .eq([value])
}

fn provenance(headers: &HeaderMap, expected_pin: Option<&str>) -> Result<()> {
    if headers.contains_key(STANDARD_PIN)
        || match expected_pin {
            Some(pin) => !exact(headers, LARGE_PIN, pin.as_bytes()),
            None => headers.contains_key(LARGE_PIN),
        }
    {
        return Err(invalid("missing, wrong or contradictory large-owner identity").into());
    }
    Ok(())
}

fn discover(headers: &HeaderMap) -> Result<String> {
    let mut values = headers.get_all(LARGE_PIN).iter();
    let value = values
        .next()
        .and_then(|value| value.to_str().ok())
        .filter(|pin| {
            pin.len() == 64
                && pin
                    .bytes()
                    .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
                && pin.bytes().any(|byte| byte != b'0')
        })
        .ok_or_else(|| invalid("candidate has no canonical large pin"))?;
    if values.next().is_some() || headers.contains_key(STANDARD_PIN) {
        return Err(invalid("duplicate or conflicting candidate pins").into());
    }
    Ok(value.to_owned())
}

fn initial_refusal(headers: &HeaderMap, code: u8, status: &[u8], end_stream: bool) -> bool {
    end_stream
        && exact(headers, "grpc-status", status)
        && match code {
            5 => true,
            14 => exact(headers, "grpc-message", b"wrong%20storage%20member"),
            _ => false,
        }
}

async fn receive_with_hold(
    response: ResponseFuture,
    code: u8,
    identity: Identity<'_>,
    hold: Option<Hold>,
    mut check: impl FnMut(&[u8]) -> Result<()>,
) -> Result<usize> {
    let response = response.await?;
    let expected = code.to_string();
    let expected = expected.as_bytes();
    let headers = response.headers();
    if response.status() != StatusCode::OK
        || !(exact(headers, "content-type", b"application/grpc")
            || exact(headers, "content-type", b"application/grpc+proto"))
    {
        return Err(invalid("unexpected gRPC HTTP headers").into());
    }
    match identity {
        Identity::Expected(pin) => provenance(headers, pin)?,
        Identity::Discover(output) => *output = Some(discover(headers)?),
    }
    if headers.contains_key("grpc-status") {
        if initial_refusal(headers, code, expected, response.body().is_end_stream()) {
            return Ok(0);
        }
        return Err(format!(
            "invalid or unexpected initial gRPC status: {:?}",
            headers.get("grpc-status")
        )
        .into());
    }
    if code == 14 {
        return Err(invalid("expected an immediate retired-pin refusal").into());
    }
    let mut body = response.into_body();
    let count = frames(&mut body, code == 0, hold, &mut check).await?;
    let trailers = body
        .trailers()
        .await?
        .ok_or_else(|| invalid("missing terminal gRPC status"))?;
    provenance(&trailers, None)?;
    if !exact(&trailers, "grpc-status", expected) {
        return Err(format!(
            "unexpected terminal gRPC status: {:?}",
            trailers.get("grpc-status")
        )
        .into());
    }
    Ok(count)
}

pub(super) struct Hold {
    pub(super) ready: oneshot::Sender<()>,
    pub(super) release: oneshot::Receiver<()>,
}

async fn frames(
    stream: &mut RecvStream,
    allow_data: bool,
    mut hold: Option<Hold>,
    check: &mut impl FnMut(&[u8]) -> Result<()>,
) -> Result<usize> {
    let mut frames = Frames::default();
    while let Some(block) = stream.data().await {
        let block = block?;
        frames.feed(&block, allow_data, &mut *check)?;
        if frames.count > 0
            && let Some(Hold { ready, release }) = hold.take()
        {
            ready
                .send(())
                .map_err(|_| invalid("held observer left before prefix"))?;
            // Hold flow credit on the real stream. The 256 KiB receive
            // window cannot buffer a complete 16 MiB fixture response.
            release
                .await
                .map_err(|_| invalid("held read was not released"))?;
        }
        stream.flow_control().release_capacity(block.len())?;
    }
    frames.finish()
}

#[derive(Default)]
struct Frames {
    wire: BytesMut,
    count: usize,
}

impl Frames {
    fn feed(
        &mut self,
        block: &[u8],
        allow_data: bool,
        mut check: impl FnMut(&[u8]) -> Result<()>,
    ) -> Result<()> {
        if (!allow_data && !block.is_empty()) || self.wire.len() + block.len() > 2 * MAX_MESSAGE {
            return Err(invalid("unexpected or oversized gRPC body").into());
        }
        self.wire.extend_from_slice(block);
        while self.wire.len() >= 5 {
            let size = u32::from_be_bytes(self.wire[1..5].try_into().unwrap()) as usize;
            if self.wire[0] != 0 || size == 0 || size > MAX_MESSAGE {
                return Err(invalid("invalid gRPC message envelope").into());
            }
            if self.wire.len() < 5 + size {
                break;
            }
            self.count += 1;
            if self.count > MAX_FRAMES {
                return Err(invalid("too many gRPC frames").into());
            }
            check(&self.wire[5..5 + size])?;
            self.wire.advance(5 + size);
        }
        Ok(())
    }

    fn finish(self) -> Result<usize> {
        if !self.wire.is_empty() {
            return Err(invalid("incomplete final gRPC frame").into());
        }
        Ok(self.count)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        net::{Ipv4Addr, SocketAddrV4},
        time::Duration,
    };
    use tokio::{io::duplex, time::timeout};

    #[test]
    fn split_and_coalesced_frames_deliver_only_complete_messages() {
        let wire = [envelope(&[1, 2, 3]), envelope(&[4, 5])].concat();
        for split in 0..=wire.len() {
            let mut frames = Frames::default();
            let mut messages = Vec::new();
            for part in [&wire[..split], &wire[split..]] {
                frames
                    .feed(part, true, |message| {
                        messages.push(message.to_vec());
                        Ok(())
                    })
                    .unwrap();
            }
            assert_eq!(frames.finish().unwrap(), 2);
            assert_eq!(messages, [vec![1, 2, 3], vec![4, 5]]);
        }
        let mut short = Frames::default();
        short
            .feed(&wire[..wire.len() - 1], true, |_| Ok(()))
            .unwrap();
        assert!(short.finish().is_err());

        for invalid in [
            vec![1, 0, 0, 0, 1, 7],
            vec![0, 0, 0, 0, 0],
            vec![0, 0x7f, 0, 0, 0],
        ] {
            assert!(
                Frames::default()
                    .feed(&invalid, true, |_| unreachable!())
                    .is_err()
            );
        }
        assert!(
            Frames::default()
                .feed(&wire, false, |_| unreachable!())
                .is_err()
        );
    }

    #[test]
    fn exact_owner_proof_rejects_malformed_or_conflicting_identity() {
        let pin = "ef".repeat(32);
        let mut headers = HeaderMap::new();
        assert!(provenance(&headers, Some(&pin)).is_err());
        headers.insert(LARGE_PIN, pin.parse().unwrap());
        assert!(provenance(&headers, Some(&pin)).is_ok());
        assert!(provenance(&headers, None).is_err());
        assert!(provenance(&headers, Some(&"ab".repeat(32))).is_err());
        headers.append(LARGE_PIN, pin.parse().unwrap());
        assert!(provenance(&headers, Some(&pin)).is_err());
        headers.remove(LARGE_PIN);
        headers.insert(LARGE_PIN, pin.parse().unwrap());
        headers.insert(STANDARD_PIN, pin.parse().unwrap());
        assert!(provenance(&headers, Some(&pin)).is_err());
        headers.clear();
        headers.append("grpc-status", "0".parse().unwrap());
        assert!(exact(&headers, "grpc-status", b"0"));
        headers.append("grpc-status", "0".parse().unwrap());
        assert!(!exact(&headers, "grpc-status", b"0"));
    }

    #[test]
    fn candidate_pin_requires_one_large_capability_and_one_typed_header() {
        // ServerCapabilities.cache_capabilities(1).max_cas_blob_size_bytes(8).
        let large = [0x0a, 0x05, 0x40, 0x80, 0x80, 0x80, 0x40];
        assert!(check_large_limit(&large).is_ok());
        assert!(check_large_limit(&[large, large].concat()).is_err());
        assert!(check_large_limit(&large[..6]).is_err());
        let mut wrong = large;
        wrong[6] = 8;
        assert!(check_large_limit(&wrong).is_err());

        let mut headers = HeaderMap::new();
        headers.insert(LARGE_PIN, "31".repeat(32).parse().unwrap());
        assert_eq!(discover(&headers).unwrap(), "31".repeat(32));
        headers.append(LARGE_PIN, "32".repeat(32).parse().unwrap());
        assert!(discover(&headers).is_err());
        headers.insert(LARGE_PIN, "00".repeat(32).parse().unwrap());
        assert!(discover(&headers).is_err());
        headers.insert(LARGE_PIN, "31".repeat(32).parse().unwrap());
        headers.insert(STANDARD_PIN, "31".repeat(32).parse().unwrap());
        assert!(discover(&headers).is_err());
    }

    #[test]
    fn retired_pin_refusal_requires_the_exact_immediate_owner_fence() {
        let mut headers = HeaderMap::new();
        headers.insert("grpc-status", "14".parse().unwrap());
        headers.insert("grpc-message", "wrong%20storage%20member".parse().unwrap());
        assert!(initial_refusal(&headers, 14, b"14", true));
        assert!(!initial_refusal(&headers, 14, b"14", false));
        headers.insert("grpc-message", "other%20unavailability".parse().unwrap());
        assert!(!initial_refusal(&headers, 14, b"14", true));
        headers.insert("grpc-message", "wrong%20storage%20member".parse().unwrap());
        headers.append("grpc-status", "14".parse().unwrap());
        assert!(!initial_refusal(&headers, 14, b"14", true));
    }

    #[tokio::test]
    async fn pinned_exchange_checks_flow_control_full_request_and_terminal_status() {
        for status in ["0", "15"] {
            let (client, server) = duplex(16 << 10);
            let (sender, connection) = h2::client::handshake(client).await.unwrap();
            let driver = tokio::spawn(connection);
            let requests = [envelope(&vec![7; 65536]), envelope(&[9])];
            let expected = requests.concat();
            let owner = async {
                let mut connection = h2::server::handshake(server).await.unwrap();
                let (request, mut respond) = connection.accept().await.unwrap().unwrap();
                assert_eq!(
                    request.headers()["x-forge-static-replica-v1"],
                    "large-v1.test"
                );
                let mut request = request.into_body();
                let reply = async {
                    let mut received = Vec::new();
                    while let Some(block) = request.data().await {
                        let block = block.unwrap();
                        request
                            .flow_control()
                            .release_capacity(block.len())
                            .unwrap();
                        received.extend_from_slice(&block);
                    }
                    assert_eq!(received, expected);
                    let headers = http::Response::builder()
                        .header("content-type", "application/grpc")
                        .body(())
                        .unwrap();
                    let mut body = respond.send_response(headers, false).unwrap();
                    let wire = envelope(&[8, 127, 1]);
                    body.send_data(wire.slice(..3), false).unwrap();
                    body.send_data(wire.slice(3..), false).unwrap();
                    let mut trailers = HeaderMap::new();
                    trailers.insert("grpc-status", status.parse().unwrap());
                    body.send_trailers(trailers).unwrap();
                };
                tokio::select! {
                    () = reply => {},
                    _ = connection.accept() => panic!("client disconnected before its request ended"),
                }
                let _ = connection.accept().await;
            };
            let target = Target {
                label: "owner1",
                endpoint: SocketAddrV4::new(Ipv4Addr::LOCALHOST, 19000),
                pin: Some("test"),
            };
            let client = exchange(
                sender,
                target,
                "/test",
                requests.into_iter(),
                0,
                |message| {
                    assert_eq!(message, [8, 127, 1]);
                    Ok(())
                },
            );
            let result = timeout(Duration::from_secs(3), async {
                tokio::pin!(owner);
                tokio::select! {
                    result = client => result,
                    () = &mut owner => panic!("server exited before response verification"),
                }
            })
            .await
            .expect("exchange deadline");
            driver.abort();
            if status == "0" {
                assert_eq!(result.unwrap(), 1);
            } else {
                assert!(
                    result
                        .unwrap_err()
                        .to_string()
                        .contains("terminal gRPC status")
                );
            }
        }
    }
}
