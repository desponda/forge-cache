//! Bounded HTTP client for the inventory and metrics listeners.
use crate::evidence::Result;
use hyper::http::{HeaderName, HeaderValue, StatusCode, uri::PathAndQuery};
use std::{
    io::{self, Read, Write},
    net::{SocketAddrV4, TcpStream},
    time::{Duration, Instant},
};

const HEADERS: usize = 8 << 10;
const BODY: usize = 64 << 10;
const PATH: usize = 4096;

pub(crate) fn get(addr: SocketAddrV4, path: &str, timeout: Duration) -> Result<(u16, Vec<u8>)> {
    if !addr.ip().is_loopback() || addr.port() == 0 {
        return Err("expected an IPv4 loopback dashboard and nonzero port".into());
    }
    if path.len() > PATH
        || !path.starts_with('/')
        || path.starts_with("//")
        || path.contains(['#', '\\'])
        || path.parse::<PathAndQuery>().is_err()
    {
        return Err("expected a bounded absolute dashboard path".into());
    }
    let deadline = Instant::now()
        .checked_add(timeout)
        .ok_or("invalid dashboard timeout")?;
    let host = if addr.port() == 80 {
        addr.ip().to_string()
    } else {
        addr.to_string()
    };
    let mut peer = Peer {
        socket: TcpStream::connect_timeout(&addr.into(), remaining(deadline).map_err(io_error)?)
            .map_err(io_error)?,
        deadline,
    };
    peer.write_all(
        format!("GET {path} HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\n\r\n").as_bytes(),
    )
    .map_err(io_error)?;

    let mut prefix = [0u8; HEADERS];
    let mut buffered = 0;
    let end = loop {
        if buffered == prefix.len() {
            return Err("dashboard HTTP headers exceed 8 KiB".into());
        }
        let count = peer.read(&mut prefix[buffered..]).map_err(io_error)?;
        if count == 0 {
            return Err("truncated dashboard HTTP headers".into());
        }
        let start = buffered.saturating_sub(3);
        buffered += count;
        if let Some(found) = prefix[start..buffered]
            .windows(4)
            .position(|b| b == b"\r\n\r\n")
        {
            break start + found + 4;
        }
    };
    let (status, size) = response_head(&prefix[..end - 4])?;
    let received = &prefix[end..buffered];
    if received.len() > size {
        return Err("extra bytes after dashboard HTTP body".into());
    }
    let mut body = vec![0; size];
    body[..received.len()].copy_from_slice(received);
    peer.read_exact(&mut body[received.len()..]).map_err(|e| {
        if e.kind() == io::ErrorKind::UnexpectedEof {
            "truncated dashboard HTTP body".into()
        } else {
            io_error(e)
        }
    })?;
    // Both Forge dashboards disable keep-alive. Require exactly one
    // length-delimited reply, even when trailing bytes arrive separately.
    if peer.read(&mut [0]).map_err(io_error)? != 0 {
        return Err("extra bytes after dashboard HTTP body".into());
    }
    remaining(deadline).map_err(io_error)?;
    Ok((status, body))
}

fn response_head(bytes: &[u8]) -> Result<(u16, usize)> {
    let text = std::str::from_utf8(bytes).map_err(|_| "non-UTF-8 dashboard HTTP headers")?;
    let mut lines = text.split("\r\n");
    let mut status_line = lines.next().unwrap_or_default().splitn(3, ' ');
    if !matches!(status_line.next(), Some("HTTP/1.1" | "HTTP/1.0")) {
        return Err("invalid dashboard HTTP version".into());
    }
    let status = status_line
        .next()
        .and_then(|code| StatusCode::from_bytes(code.as_bytes()).ok())
        .filter(|code| (200..=599).contains(&code.as_u16()))
        .ok_or("invalid dashboard HTTP status")?
        .as_u16();
    if !status_line.next().is_some_and(|reason| {
        reason
            .bytes()
            .all(|b| b == b'\t' || (b' '..=b'~').contains(&b))
    }) {
        return Err("invalid dashboard HTTP status line".into());
    }
    let mut size = None;
    for line in lines {
        let (name, value) = line
            .split_once(':')
            .ok_or("invalid dashboard HTTP header")?;
        let name = HeaderName::from_bytes(name.as_bytes())
            .map_err(|_| "invalid dashboard HTTP header name")?;
        HeaderValue::from_str(value).map_err(|_| "invalid dashboard HTTP header value")?;
        if name == hyper::http::header::TRANSFER_ENCODING {
            return Err("dashboard HTTP transfer encoding is unsupported".into());
        }
        if name == hyper::http::header::CONTENT_LENGTH {
            if size.is_some() {
                return Err("duplicate dashboard HTTP Content-Length".into());
            }
            let value = value.trim_matches([' ', '\t']);
            let length = value
                .parse::<usize>()
                .ok()
                .filter(|_| value.bytes().all(|byte| byte.is_ascii_digit()))
                .ok_or("invalid dashboard HTTP Content-Length")?;
            if length > BODY {
                return Err("dashboard HTTP body exceeds 64 KiB".into());
            }
            size = Some(length);
        }
    }
    let size = size.ok_or("missing dashboard HTTP Content-Length")?;
    if matches!(status, 204 | 304) && size != 0 {
        return Err("unexpected dashboard HTTP body for status".into());
    }
    Ok((status, size))
}

fn remaining(deadline: Instant) -> io::Result<Duration> {
    deadline
        .checked_duration_since(Instant::now())
        .filter(|duration| !duration.is_zero())
        .ok_or_else(|| io::ErrorKind::TimedOut.into())
}

fn io_error(error: io::Error) -> String {
    match error.kind() {
        io::ErrorKind::TimedOut | io::ErrorKind::WouldBlock => {
            "dashboard HTTP deadline exceeded".into()
        }
        _ => format!("dashboard HTTP I/O: {error}"),
    }
}

struct Peer {
    socket: TcpStream,
    deadline: Instant,
}

impl Read for Peer {
    fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
        self.socket
            .set_read_timeout(Some(remaining(self.deadline)?))?;
        self.socket.read(bytes)
    }
}

impl Write for Peer {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.socket
            .set_write_timeout(Some(remaining(self.deadline)?))?;
        self.socket.write(bytes)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.socket.flush()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        net::{Ipv4Addr, TcpListener},
        thread,
    };

    const TIME: Duration = Duration::from_secs(2);
    const TARGET: &str = "/api/inventory?cursor=a%2Fb";

    fn exchange(
        timeout: Duration,
        reply: impl FnOnce(TcpStream) + Send + 'static,
    ) -> Result<(u16, Vec<u8>)> {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        listener.set_nonblocking(true).unwrap();
        let std::net::SocketAddr::V4(addr) = listener.local_addr().unwrap() else {
            unreachable!("IPv4 fixture");
        };
        let server = thread::spawn(move || {
            let deadline = Instant::now() + TIME;
            let mut stream = loop {
                match listener.accept() {
                    Ok((stream, _)) => break stream,
                    Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                        assert!(Instant::now() < deadline, "fixture accept deadline");
                        thread::sleep(Duration::from_millis(1));
                    }
                    Err(error) => panic!("fixture accept: {error}"),
                }
            };
            stream.set_read_timeout(Some(TIME)).unwrap();
            stream.set_write_timeout(Some(TIME)).unwrap();
            let expected =
                format!("GET {TARGET} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n");
            let mut got = vec![0; expected.len()];
            stream.read_exact(&mut got).unwrap();
            assert_eq!(got, expected.as_bytes());
            reply(stream);
        });
        let response = get(addr, TARGET, timeout);
        server.join().unwrap();
        response
    }

    fn raw(reply: &'static [u8]) -> Result<(u16, Vec<u8>)> {
        exchange(TIME, |mut stream| stream.write_all(reply).unwrap())
    }

    #[test]
    fn accepts_forge_length_delimited_success_and_retry_statuses() {
        let (code, bytes) = raw(b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\ncOnTeNt-LeNgTh: 2\r\nConnection: close\r\n\r\n{}").unwrap();
        assert_eq!(code, 200);
        assert_eq!(bytes, b"{}");
        for (response, code) in [
            (
                b"HTTP/1.1 503 Service Unavailable\r\ncontent-length: 0\r\n\r\n".as_slice(),
                503,
            ),
            (b"HTTP/1.1 410 Gone\r\ncontent-length: 0\r\n\r\n", 410),
        ] {
            assert_eq!(raw(response).unwrap(), (code, Vec::new()));
        }
    }

    #[test]
    fn rejects_ambiguous_excessive_and_truncated_replies() {
        for (reply, error) in [
            (
                b"HTTP/1.1 200 OK\r\nContent-Length: 1".as_slice(),
                "truncated dashboard HTTP headers",
            ),
            (
                b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nx",
                "truncated dashboard HTTP body",
            ),
            (
                b"HTTP/1.1 200 OK\r\nContent-Length: 1\r\n\r\nxy",
                "extra bytes after dashboard HTTP body",
            ),
            (
                b"HTTP/1.1 200 OK\r\n\r\n",
                "missing dashboard HTTP Content-Length",
            ),
            (
                b"HTTP/1.1 200 OK\r\nContent-Length: 1\r\nContent-Length: 1\r\n\r\nx",
                "duplicate dashboard HTTP Content-Length",
            ),
            (
                b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nTransfer-Encoding: chunked\r\n\r\n",
                "dashboard HTTP transfer encoding is unsupported",
            ),
            (
                b"HTTP/1.1 200 OK\r\nContent-Length: 65537\r\n\r\n",
                "dashboard HTTP body exceeds 64 KiB",
            ),
        ] {
            assert_eq!(raw(reply).unwrap_err(), error);
        }
        let large_header = exchange(TIME, |mut stream| {
            let _ = stream.write_all(&[b'x'; HEADERS]);
        });
        assert_eq!(
            large_header.unwrap_err(),
            "dashboard HTTP headers exceed 8 KiB"
        );
    }

    #[test]
    fn slow_progress_does_not_restart_the_deadline() {
        let result = exchange(Duration::from_millis(240), |mut stream| {
            stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 40\r\n\r\n")
                .unwrap();
            for _ in 0..40 {
                thread::sleep(Duration::from_millis(20));
                if stream.write_all(b"x").is_err() {
                    break;
                }
            }
        });
        assert_eq!(result.unwrap_err(), "dashboard HTTP deadline exceeded");
    }

    #[test]
    fn rejects_targets_and_addresses_before_connecting() {
        let addr = SocketAddrV4::new(Ipv4Addr::LOCALHOST, 1);
        for path in [
            "metrics",
            "//remote/metrics",
            "/metrics#fragment",
            "/metrics\r\nextra: x",
            "/metrics\\bad",
        ] {
            assert_eq!(
                get(addr, path, TIME).unwrap_err(),
                "expected a bounded absolute dashboard path"
            );
        }
        for ip in [Ipv4Addr::UNSPECIFIED, Ipv4Addr::new(192, 0, 2, 1)] {
            assert_eq!(
                get(SocketAddrV4::new(ip, 1), "/metrics", TIME).unwrap_err(),
                "expected an IPv4 loopback dashboard and nonzero port"
            );
        }
    }
}
