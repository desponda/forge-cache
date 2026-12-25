use http_body_util::{BodyExt, Empty, Limited};
use hyper::{HeaderMap, Method, Request, body::Bytes, client::conn::http1};
use hyper_util::rt::TokioIo;
use std::{io, net::SocketAddrV4, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    time::timeout,
};

const LIMIT: usize = 16 << 10;
pub(super) const MEDIA: &str = "text/plain; version=0.0.4; charset=utf-8";

pub(super) struct Reply {
    pub status: u16,
    pub headers: HeaderMap,
    pub body: String,
}

pub(super) async fn request(
    address: SocketAddrV4,
    method: Method,
    path: &str,
    headers: &[(&str, &str)],
) -> Reply {
    timeout(Duration::from_secs(5), async {
        let socket = TcpStream::connect(address).await.unwrap();
        let (mut sender, conn) = http1::handshake(TokioIo::new(socket)).await.unwrap();
        let receive = async {
            let mut request = Request::builder()
                .method(method)
                .uri(path)
                .header("connection", "close");
            if !headers.iter().any(|(name, _)| *name == "host") {
                request = request.header("host", address.to_string());
            }
            for &(name, value) in headers {
                request = request.header(name, value);
            }
            let response = sender
                .send_request(request.body(Empty::<Bytes>::new()).unwrap())
                .await
                .unwrap();
            let (parts, body) = response.into_parts();
            let bytes = Limited::new(body, LIMIT)
                .collect()
                .await
                .expect("bounded metrics body")
                .to_bytes();
            Reply {
                status: parts.status.as_u16(),
                headers: parts.headers,
                body: String::from_utf8(bytes.to_vec()).unwrap(),
            }
        };
        let (conn, reply) = tokio::join!(conn, receive);
        conn.expect("metrics connection did not close cleanly");
        reply
    })
    .await
    .expect("metrics HTTP deadline")
}

fn exposition(reply: Reply) -> String {
    assert_eq!(reply.status, 200);
    assert_eq!(reply.headers["content-type"], MEDIA);
    assert_eq!(reply.headers["cache-control"], "no-store");
    reply.body
}

pub(super) async fn scrape(address: SocketAddrV4) -> String {
    exposition(request(address, Method::GET, "/metrics", &[]).await)
}

pub(super) async fn scrape_while_busy(address: SocketAddrV4) -> String {
    timeout(Duration::from_secs(5), async {
        loop {
            let reply = request(address, Method::GET, "/metrics", &[]).await;
            if reply.status != 503 {
                return exposition(reply);
            }
            assert!(
                reply.body.is_empty(),
                "busy scrape exposed a partial report"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("metrics remained busy")
}

pub(super) async fn rejects(address: SocketAddrV4, unknown_path: &str) {
    for (method, path, headers, code) in [
        (Method::POST, "/metrics", &[][..], 405),
        (Method::GET, unknown_path, &[], 404),
        (
            Method::GET,
            "/metrics",
            &[("host", "untrusted.example")],
            403,
        ),
        (
            Method::GET,
            "/metrics",
            &[("origin", "http://untrusted.example")],
            403,
        ),
    ] {
        let reply = request(address, method, path, headers).await;
        assert_eq!(reply.status, code, "{path} {headers:?}");
        assert!(reply.body.is_empty(), "{path}: {}", reply.body);
    }
}

pub(super) async fn connection_budget(address: SocketAddrV4, expiry: Duration) {
    let mut held = Vec::new();
    let began = tokio::time::Instant::now();
    timeout(Duration::from_secs(3), async {
        for _ in 0..4 {
            let mut socket = TcpStream::connect(address).await.unwrap();
            socket
                .write_all(b"GET /metrics HTTP/1.1\r\n")
                .await
                .unwrap();
            held.push(socket);
        }
        let mut fifth = TcpStream::connect(address).await.unwrap();
        let check = |error: &io::Error| {
            assert!(
                matches!(
                    error.kind(),
                    io::ErrorKind::ConnectionReset | io::ErrorKind::BrokenPipe
                ),
                "{error}"
            );
        };
        let request = format!("GET /metrics HTTP/1.1\r\nHost: {address}\r\n\r\n");
        match fifth.write_all(request.as_bytes()).await {
            Ok(()) => match fifth.read(&mut [0]).await {
                Ok(count) => assert_eq!(count, 0, "fifth connection received data"),
                Err(error) => check(&error),
            },
            Err(error) => check(&error),
        }
        for socket in &held {
            assert_eq!(
                socket.try_read(&mut [0]).unwrap_err().kind(),
                io::ErrorKind::WouldBlock
            );
        }
    })
    .await
    .expect("fifth metrics connection was not refused");
    timeout(expiry.saturating_sub(began.elapsed()), async {
        for socket in &mut held {
            // The metrics listener intentionally closes partial requests
            // before dispatch and never responds to them.
            assert_eq!(socket.read(&mut [0]).await.unwrap(), 0);
        }
    })
    .await
    .expect("held metrics connections did not expire");
}
