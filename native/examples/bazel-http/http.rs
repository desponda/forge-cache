use super::action;
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    io::{self, Read, Write},
    net::{Shutdown, TcpStream},
    time::{Duration, Instant},
};

const HEADER_LIMIT: usize = 8192;
const CAS_LIMIT: usize = 8 * 1024 * 1024;
const AC_LIMIT: usize = 1024 * 1024;
const CACHE_LIMIT: usize = 64 * 1024 * 1024;
const ENTRY_LIMIT: usize = 1024;
const REQUEST_LIMIT: Duration = Duration::from_secs(10);
const EMPTY: &str = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

#[derive(Clone, Copy, Eq, Hash, PartialEq)]
enum Kind {
    Cas,
    Ac,
}

#[derive(Clone, Copy, PartialEq)]
enum Method {
    Get,
    Head,
    Put,
}

#[derive(Clone, Copy)]
enum Status {
    Ok,
    BadRequest,
    Forbidden,
    Missing,
    Method,
    TooLarge,
    Expectation,
    HeadersTooLarge,
    Full,
}

impl Status {
    fn line(self) -> &'static str {
        match self {
            Self::Ok => "200 OK",
            Self::BadRequest => "400 Bad Request",
            Self::Forbidden => "403 Forbidden",
            Self::Missing => "404 Not Found",
            Self::Method => "405 Method Not Allowed",
            Self::TooLarge => "413 Content Too Large",
            Self::Expectation => "417 Expectation Failed",
            Self::HeadersTooLarge => "431 Request Header Fields Too Large",
            Self::Full => "507 Insufficient Storage",
        }
    }
}

struct Request {
    method: Method,
    kind: Kind,
    key: String,
    length: usize,
    expect_continue: bool,
}

type Key = (Kind, String);

#[derive(Default)]
pub(super) struct Cache {
    objects: HashMap<Key, Vec<u8>>,
    bytes: usize,
    action_read: bool,
}

impl Cache {
    pub(super) fn action_round_trip(&self) -> bool {
        self.action_read
    }

    fn data(&self, kind: Kind, key: &str) -> Option<&[u8]> {
        if kind == Kind::Cas && key == EMPTY {
            return Some(&[]);
        }
        self.objects.get(&(kind, key.to_owned())).map(Vec::as_slice)
    }

    fn get(&self, kind: Kind, key: &str) -> Option<&[u8]> {
        let bytes = self.data(kind, key)?;
        if kind == Kind::Ac
            && !action::available(bytes, |hash, size| {
                self.data(Kind::Cas, hash)
                    .is_some_and(|data| data.len() as u64 == size)
            })
        {
            return None;
        }
        Some(bytes)
    }

    fn put(&mut self, kind: Kind, key: String, bytes: Vec<u8>) -> Status {
        if kind == Kind::Cas && format!("{:x}", Sha256::digest(&bytes)) != key {
            return Status::BadRequest;
        }
        let id = (kind, key);
        let previous = self.objects.get(&id);
        let next_bytes = self.bytes - previous.map_or(0, Vec::len) + bytes.len();
        if next_bytes > CACHE_LIMIT || (previous.is_none() && self.objects.len() >= ENTRY_LIMIT) {
            return Status::Full;
        }
        self.objects.insert(id, bytes);
        self.bytes = next_bytes;
        Status::Ok
    }
}

fn valid_host(host: &[u8], port: u16) -> bool {
    let Ok(host) = std::str::from_utf8(host) else {
        return false;
    };
    let (name, suffix) = host.split_once(':').unwrap_or((host, ""));
    (name == "127.0.0.1" || name.eq_ignore_ascii_case("localhost"))
        && (!host.contains(':') || suffix.parse::<u16>() == Ok(port))
}

fn parse(req: &httparse::Request<'_, '_>, port: u16) -> Result<Request, Status> {
    let method = match req.method {
        Some("GET") => Method::Get,
        Some("HEAD") => Method::Head,
        Some("PUT") => Method::Put,
        _ => return Err(Status::Method),
    };
    let mut host = None;
    let mut length = None;
    let mut expect_continue = false;
    for header in req.headers.iter() {
        let name = header.name;
        let value = header.value;
        if name.eq_ignore_ascii_case("host") {
            if host.replace(value).is_some() {
                return Err(Status::BadRequest);
            }
        } else if name.eq_ignore_ascii_case("content-length") {
            if value.is_empty() || !value.iter().all(u8::is_ascii_digit) || length.is_some() {
                return Err(Status::BadRequest);
            }
            length = Some(
                std::str::from_utf8(value)
                    .map_err(|_| Status::BadRequest)?
                    .parse::<usize>()
                    .map_err(|_| Status::TooLarge)?,
            );
        } else if name.eq_ignore_ascii_case("transfer-encoding") {
            return Err(Status::BadRequest);
        } else if name.eq_ignore_ascii_case("expect") {
            if method != Method::Put
                || expect_continue
                || !value.eq_ignore_ascii_case(b"100-continue")
            {
                return Err(Status::Expectation);
            }
            expect_continue = true;
        }
    }
    if !host.is_some_and(|value| valid_host(value, port)) {
        return Err(Status::Forbidden);
    }
    let path = req.path.ok_or(Status::BadRequest)?;
    let (kind, key, limit) = if let Some(key) = path.strip_prefix("/cas/") {
        (Kind::Cas, key, CAS_LIMIT)
    } else if let Some(key) = path.strip_prefix("/ac/") {
        (Kind::Ac, key, AC_LIMIT)
    } else {
        return Err(Status::Missing);
    };
    if key.len() != 64
        || !key
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        return Err(Status::Missing);
    }
    let length = match (method, length) {
        (Method::Put, Some(length)) if length <= limit => length,
        (Method::Put, Some(_)) => return Err(Status::TooLarge),
        (Method::Put, None) | (_, Some(1..)) => return Err(Status::BadRequest),
        _ => 0,
    };
    Ok(Request {
        method,
        kind,
        key: key.to_owned(),
        length,
        expect_continue,
    })
}

// Recompute the timeout on every I/O call. A client cannot extend its
// connection lifetime by feeding in small pieces just before a timeout.
struct Connection {
    stream: TcpStream,
    deadline: Instant,
}

impl Connection {
    fn remaining(&self) -> io::Result<Duration> {
        let remaining = self.deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "fixture request deadline",
            ))
        } else {
            Ok(remaining)
        }
    }

    fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
        loop {
            self.stream.set_read_timeout(Some(self.remaining()?))?;
            match self.stream.read(bytes) {
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                result => return result,
            }
        }
    }

    fn write_all(&mut self, mut bytes: &[u8]) -> io::Result<()> {
        while !bytes.is_empty() {
            self.stream.set_write_timeout(Some(self.remaining()?))?;
            match self.stream.write(bytes) {
                Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
                Ok(n) => bytes = &bytes[n..],
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }

    fn send(&mut self, status: Status, body: &[u8], head: bool) -> io::Result<()> {
        let allow = if matches!(status, Status::Method) {
            "Allow: GET, HEAD, PUT\r\n"
        } else {
            ""
        };
        self.write_all(
            format!(
                "HTTP/1.1 {}\r\nConnection: close\r\nContent-Length: {}\r\nContent-Type: application/octet-stream\r\n{allow}\r\n",
                status.line(), body.len()
            ).as_bytes(),
        )?;
        if !head {
            self.write_all(body)?;
        }
        Ok(())
    }

    fn reject(&mut self, status: Status) -> io::Result<()> {
        self.send(status, &[], false)?;
        // A close with unread request bytes can turn the sent response
        // into a reset. Deliver EOF first, then discard a bounded prefix of
        // any upload already in flight. Never parse a second request here.
        self.stream.shutdown(Shutdown::Write)?;
        self.deadline = self
            .deadline
            .min(Instant::now() + Duration::from_millis(250));
        let mut discard = [0; 4096];
        let mut remaining: usize = 64 * 1024;
        while remaining != 0 {
            let len = discard.len().min(remaining);
            match self.read(&mut discard[..len]) {
                Ok(0) | Err(_) => break,
                Ok(n) => remaining -= n,
            }
        }
        Ok(())
    }

    fn request(&mut self, port: u16, cache: &mut Cache) -> io::Result<()> {
        let mut buf = [0; HEADER_LIMIT];
        let mut used = 0;
        let (request, end) = loop {
            let mut headers = [httparse::EMPTY_HEADER; 32];
            let mut parsed = httparse::Request::new(&mut headers);
            match parsed.parse(&buf[..used]) {
                Ok(httparse::Status::Complete(end)) => match parse(&parsed, port) {
                    Ok(request) => break (request, end),
                    Err(status) => return self.reject(status),
                },
                Err(httparse::Error::TooManyHeaders) => {
                    return self.reject(Status::HeadersTooLarge);
                }
                Err(_) => return self.reject(Status::BadRequest),
                Ok(httparse::Status::Partial) if used == buf.len() => {
                    return self.reject(Status::HeadersTooLarge);
                }
                Ok(httparse::Status::Partial) => {}
            }
            let n = self.read(&mut buf[used..])?;
            if n == 0 {
                return Ok(());
            }
            used += n;
        };

        let prefix = &buf[end..used];
        if prefix.len() > request.length {
            return self.reject(Status::BadRequest);
        }
        let head = request.method == Method::Head;
        if request.method != Method::Put {
            let result = cache.get(request.kind, &request.key);
            if let Some(body) = result {
                self.send(Status::Ok, body, head)?;
                if request.kind == Kind::Ac && !head {
                    cache.action_read = true;
                }
                return Ok(());
            }
            return self.send(Status::Missing, &[], head);
        }

        if request.expect_continue && prefix.len() < request.length {
            self.write_all(b"HTTP/1.1 100 Continue\r\n\r\n")?;
        }
        let mut body = vec![0; request.length];
        body[..prefix.len()].copy_from_slice(prefix);
        let mut used = prefix.len();
        while used != body.len() {
            let n = self.read(&mut body[used..])?;
            if n == 0 {
                return self.send(Status::BadRequest, &[], false);
            }
            used += n;
        }
        self.send(cache.put(request.kind, request.key, body), &[], false)
    }
}

pub(super) fn handle(stream: TcpStream, port: u16, cache: &mut Cache, deadline: Option<Instant>) {
    let local_deadline = Instant::now() + REQUEST_LIMIT;
    // A disconnected caller or bad request does not terminate the fixture.
    let _ = Connection {
        stream,
        deadline: deadline.map_or(local_deadline, |end| end.min(local_deadline)),
    }
    .request(port, cache);
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        net::{Ipv4Addr, TcpListener},
        thread,
    };

    const ABC: &str = "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad";

    fn exchange(
        cache: &mut Cache,
        method: &str,
        path: &str,
        headers: &str,
        body: &[u8],
    ) -> Vec<u8> {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let address = listener.local_addr().unwrap();
        let mut client = TcpStream::connect_timeout(&address, Duration::from_secs(2)).unwrap();
        client
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        client
            .set_write_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        let (server, _) = listener.accept().unwrap();
        thread::scope(|scope| {
            scope.spawn(|| handle(server, address.port(), cache, None));
            write!(
                client,
                "{method} {path} HTTP/1.1\r\nHost: {address}\r\n{headers}\r\n"
            )
            .unwrap();
            client.write_all(body).unwrap();
            client.shutdown(Shutdown::Write).unwrap();
            let mut reply = Vec::new();
            client.take(16384).read_to_end(&mut reply).unwrap();
            reply
        })
    }

    #[test]
    fn wire_checks_digest_head_empty_and_action_dependencies() {
        let mut cache = Cache::default();
        let cas = format!("/cas/{ABC}");
        let ac = format!("/ac/{}", "a".repeat(64));
        // ActionResult.output_files[0].digest = {hash: ABC, size: 3}.
        let action = [
            b"\x12\x46\x12\x44\x0a\x40".as_slice(),
            ABC.as_bytes(),
            b"\x10\x03",
        ]
        .concat();
        let length = format!("Content-Length: {}\r\n", action.len());
        assert!(exchange(&mut cache, "PUT", &ac, &length, &action).starts_with(b"HTTP/1.1 200 "));
        assert!(exchange(&mut cache, "GET", &ac, "", &[]).starts_with(b"HTTP/1.1 404 "));
        assert!(
            exchange(&mut cache, "PUT", &cas, "Content-Length: 3\r\n", b"bad")
                .starts_with(b"HTTP/1.1 400 ")
        );
        assert!(exchange(&mut cache, "GET", &cas, "", &[]).starts_with(b"HTTP/1.1 404 "));
        assert!(
            exchange(&mut cache, "PUT", &cas, "Content-Length: 3\r\n", b"abc")
                .starts_with(b"HTTP/1.1 200 ")
        );
        let head = exchange(&mut cache, "HEAD", &ac, "", &[]);
        assert!(head.starts_with(b"HTTP/1.1 200 "));
        assert!(head.ends_with(b"\r\n\r\n"));
        assert!(String::from_utf8(head).unwrap().contains(&length));
        assert!(!cache.action_round_trip());
        assert!(exchange(&mut cache, "GET", &ac, "", &[]).ends_with(&action));
        assert!(cache.action_round_trip());
        assert!(exchange(&mut cache, "GET", &cas, "", &[]).ends_with(b"\r\n\r\nabc"));
        let empty = exchange(&mut cache, "GET", &format!("/cas/{EMPTY}"), "", &[]);
        assert!(empty.starts_with(b"HTTP/1.1 200 "));
        assert!(empty.ends_with(b"\r\n\r\n"));
    }

    #[test]
    fn rejects_ambiguous_oversized_and_short_uploads_without_publication() {
        let mut cache = Cache::default();
        let cas = format!("/cas/{ABC}");
        for (headers, body, status) in [
            (
                "Content-Length: 3\r\nContent-Length: 3\r\n",
                b"abc".as_slice(),
                b"HTTP/1.1 400 ".as_slice(),
            ),
            (
                "Content-Length: 3\r\nTransfer-Encoding: chunked\r\n",
                b"abc",
                b"HTTP/1.1 400 ",
            ),
            ("Content-Length: 3\r\n", b"ab", b"HTTP/1.1 400 "),
            ("Content-Length: 8388609\r\n", b"", b"HTTP/1.1 413 "),
        ] {
            assert!(exchange(&mut cache, "PUT", &cas, headers, body).starts_with(status));
        }
        assert!(cache.objects.is_empty());
    }

    #[test]
    fn early_rejection_delivers_complete_reply_with_an_in_flight_body() {
        // More than one header buffer is already on the way when the
        // duplicate length is rejected. Closing with unread bytes can
        // reset the connection before the client receives the status.
        let mut cache = Cache::default();
        let path = format!("/cas/{ABC}");
        let body = [7; HEADER_LIMIT * 2];
        let headers = format!("Content-Length: {0}\r\nContent-Length: {0}\r\n", body.len());
        let reply = exchange(&mut cache, "PUT", &path, &headers, &body);
        assert_eq!(reply, b"HTTP/1.1 400 Bad Request\r\nConnection: close\r\nContent-Length: 0\r\nContent-Type: application/octet-stream\r\n\r\n");
        assert!(cache.objects.is_empty());
        assert_eq!(cache.bytes, 0);
    }

    #[test]
    fn entry_limit_counts_empty_actions_and_allows_replacement() {
        let mut cache = Cache::default();
        for i in 0..ENTRY_LIMIT {
            assert!(matches!(
                cache.put(Kind::Ac, format!("{i:064x}"), vec![]),
                Status::Ok
            ));
        }
        assert!(matches!(
            cache.put(Kind::Ac, format!("{ENTRY_LIMIT:064x}"), vec![]),
            Status::Full
        ));
        let key = format!("{:064x}", 0);
        assert!(matches!(
            cache.put(Kind::Ac, key.clone(), vec![0x20, 0]),
            Status::Ok
        ));
        assert_eq!(cache.data(Kind::Ac, &key), Some(&[0x20, 0][..]));
        assert_eq!(cache.objects.len(), ENTRY_LIMIT);
        assert_eq!(cache.bytes, 2);
    }

    #[test]
    fn expect_continue_allows_bounded_body() {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let address = listener.local_addr().unwrap();
        let mut client = TcpStream::connect_timeout(&address, Duration::from_secs(2)).unwrap();
        client
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        client
            .set_write_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        let (server, _) = listener.accept().unwrap();
        let mut cache = Cache::default();
        thread::scope(|scope| {
            scope.spawn(|| handle(server, address.port(), &mut cache, None));
            write!(client, "PUT /cas/{ABC} HTTP/1.1\r\nHost: {address}\r\nContent-Length: 3\r\nExpect: 100-continue\r\n\r\n").unwrap();
            let expected = b"HTTP/1.1 100 Continue\r\n\r\n";
            let mut reply = vec![0; expected.len()];
            client.read_exact(&mut reply).unwrap();
            assert_eq!(&reply, expected);
            client.write_all(b"abc").unwrap();
            reply.clear();
            client.take(16384).read_to_end(&mut reply).unwrap();
            assert!(reply.starts_with(b"HTTP/1.1 200 "));
        });
    }
}
