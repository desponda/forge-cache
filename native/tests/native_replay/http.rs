#![forbid(unsafe_code)]

use std::{
    io::{self, ErrorKind, Read, Write},
    net::{SocketAddr, SocketAddrV4, TcpStream},
    time::{Duration, Instant},
};

const MAX_REPLY: usize = (512 << 10) + 4096;

pub(super) struct Exchange {
    wire: TcpStream,
    deadline: Instant,
}

pub(super) struct Response {
    pub status: u16,
    pub bytes: Vec<u8>,
}

impl Exchange {
    pub(super) fn start(
        address: SocketAddrV4,
        method: &str,
        key: &str,
        length: usize,
        duration: Duration,
    ) -> io::Result<Self> {
        let deadline = Instant::now() + duration;
        let wire = TcpStream::connect_timeout(&SocketAddr::V4(address), duration)?;
        let mut exchange = Self { wire, deadline };
        exchange.send(format!(
            "{method} /cas/{key} HTTP/1.1\r\nHost: {address}\r\nContent-Length: {length}\r\nConnection: close\r\n\r\n"
        ).as_bytes())?;
        Ok(exchange)
    }

    pub(super) fn send(&mut self, mut bytes: &[u8]) -> io::Result<()> {
        while !bytes.is_empty() {
            self.wire.set_write_timeout(Some(self.left()?))?;
            let sent = self.wire.write(bytes)?;
            if sent == 0 {
                return Err(ErrorKind::WriteZero.into());
            }
            bytes = &bytes[sent..];
        }
        Ok(())
    }

    pub(super) fn response(mut self) -> io::Result<Response> {
        let mut bytes = Vec::new();
        let mut buf = [0; 4096];
        loop {
            self.wire.set_read_timeout(Some(self.left()?))?;
            let n = self.wire.read(&mut buf)?;
            if n == 0 {
                break;
            }
            if bytes.len() + n > MAX_REPLY {
                return Err(io::Error::other("response exceeds fixture size limit"));
            }
            bytes.extend_from_slice(&buf[..n]);
        }
        decode(&bytes)
    }

    fn left(&self) -> io::Result<Duration> {
        let left = self.deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            Err(io::Error::new(
                ErrorKind::TimedOut,
                "native replay HTTP deadline",
            ))
        } else {
            Ok(left)
        }
    }
}

fn decode(bytes: &[u8]) -> io::Result<Response> {
    let invalid = || io::Error::new(ErrorKind::InvalidData, "invalid forge-cas HTTP response");
    let mut headers = [httparse::EMPTY_HEADER; 16];
    let mut reply = httparse::Response::new(&mut headers);
    let httparse::Status::Complete(header) = reply.parse(bytes).map_err(io::Error::other)? else {
        return Err(invalid());
    };
    if reply.version != Some(1)
        || reply
            .headers
            .iter()
            .any(|header| header.name.eq_ignore_ascii_case("transfer-encoding"))
    {
        return Err(invalid());
    }
    let mut lengths = reply
        .headers
        .iter()
        .filter(|header| header.name.eq_ignore_ascii_case("content-length"));
    let length = std::str::from_utf8(lengths.next().ok_or_else(invalid)?.value)
        .map_err(io::Error::other)?
        .parse::<usize>()
        .map_err(io::Error::other)?;
    let body = &bytes[header..];
    if lengths.next().is_some() || length != body.len() {
        return Err(invalid());
    }
    Ok(Response {
        status: reply.code.ok_or_else(invalid)?,
        bytes: body.to_vec(),
    })
}

pub(super) fn request(
    address: SocketAddrV4,
    key: &str,
    body: Option<&[u8]>,
    duration: Duration,
) -> io::Result<Response> {
    let mut exchange = Exchange::start(
        address,
        if body.is_some() { "PUT" } else { "GET" },
        key,
        body.map_or(0, <[u8]>::len),
        duration,
    )?;
    if let Some(body) = body {
        exchange.send(body)?;
    }
    exchange.response()
}
