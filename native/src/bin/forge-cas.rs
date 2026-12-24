// Local integration fixture. One request per connection and one writer.
#![forbid(unsafe_code)]

#[cfg(not(target_os = "linux"))]
fn main() -> std::io::Result<()> {
    Err(std::io::Error::other("forge-cas requires Linux"))
}

#[cfg(target_os = "linux")]
fn main() -> std::io::Result<()> {
    local::run()
}

#[cfg(target_os = "linux")]
mod local {
    use forge_storage::cas::Cas;
    use std::io::{self, ErrorKind, Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::path::Path;
    use std::time::{Duration, Instant};

    fn key(path: &str) -> Option<[u8; 32]> {
        let hex = path.strip_prefix("/cas/")?;
        if hex.len() != 64
            || !hex
                .bytes()
                .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase())
        {
            return None;
        }
        let mut digest = [0; 32];
        for (i, byte) in digest.iter_mut().enumerate() {
            *byte = u8::from_str_radix(&hex[i * 2..i * 2 + 2], 16).ok()?;
        }
        Some(digest)
    }

    fn request(stream: &mut TcpStream, store: &mut Cas) -> Result<Vec<u8>, &'static str> {
        let deadline = Instant::now() + Duration::from_secs(10);
        let mut read = |buf: &mut [u8]| {
            stream
                .set_read_timeout(Some(deadline.saturating_duration_since(Instant::now())))
                .and_then(|()| stream.read(buf))
                .map_err(|_| "408 Request Timeout")
        };
        let mut buf = [0; 8192];
        let mut used = 0;
        let mut headers = [httparse::EMPTY_HEADER; 32];
        let mut req = httparse::Request::new(&mut headers);
        let bad = "400 Bad Request";
        let end = loop {
            if used == buf.len() {
                return Err("431 Request Header Fields Too Large");
            }
            let n = read(&mut buf[used..])?;
            if n == 0 {
                return Err(bad);
            }
            used += n;
            if buf[..used].windows(4).any(|w| w == b"\r\n\r\n") {
                break match req.parse(&buf[..used]).map_err(|_| bad)? {
                    httparse::Status::Complete(end) => end,
                    _ => return Err(bad),
                };
            }
        };
        let digest = key(req.path.ok_or(bad)?).ok_or(bad)?;
        let mut length = None;
        for header in req.headers.iter() {
            if header.name.eq_ignore_ascii_case("transfer-encoding") {
                return Err(bad);
            }
            if header.name.eq_ignore_ascii_case("expect") {
                return Err("417 Expectation Failed");
            }
            if header.name.eq_ignore_ascii_case("content-length") {
                if length.is_some() || !header.value.iter().all(u8::is_ascii_digit) {
                    return Err(bad);
                }
                length = Some(
                    std::str::from_utf8(header.value)
                        .map_err(|_| bad)?
                        .parse::<usize>()
                        .map_err(|_| bad)?,
                );
            }
        }
        let internal = "500 Storage Error";
        match req.method {
            Some("GET") if length.unwrap_or(0) == 0 && used == end => store
                .get(digest)
                .map_err(|_| internal)?
                .ok_or("404 Not Found"),
            Some("PUT") => {
                let len = length.ok_or("411 Length Required")?;
                if len > 16 * 1024 * 1024 {
                    return Err("413 Content Too Large");
                }
                if used - end > len {
                    return Err(bad);
                }
                let mut data = vec![0; len];
                let mut filled = used - end;
                data[..filled].copy_from_slice(&buf[end..used]);
                while filled < len {
                    let n = read(&mut data[filled..])?;
                    if n == 0 {
                        return Err(bad);
                    }
                    filled += n;
                }
                store.put(digest, &data).map_err(|err| match err.kind() {
                    ErrorKind::InvalidInput => bad,
                    ErrorKind::StorageFull => "507 Insufficient Storage",
                    _ => internal,
                })?;
                Ok(Vec::new())
            }
            _ => Err(bad),
        }
    }

    fn respond(client: &mut TcpStream, status: &str, body: &[u8]) -> io::Result<()> {
        let deadline = Instant::now() + Duration::from_secs(10);
        let header = format!(
            "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            body.len()
        );
        for mut remaining in [header.as_bytes(), body] {
            while !remaining.is_empty() {
                client
                    .set_write_timeout(Some(deadline.saturating_duration_since(Instant::now())))?;
                let n = client.write(remaining)?;
                if n == 0 {
                    return Err(ErrorKind::WriteZero.into());
                }
                remaining = &remaining[n..];
            }
        }
        Ok(())
    }

    pub fn run() -> io::Result<()> {
        let args: Vec<_> = std::env::args().collect();
        if args.len() != 3 {
            return Err(io::Error::other("usage: forge-cas DIR PORT|reclaim-tail"));
        }
        let dir = Path::new(&args[1]);
        let open = || Cas::open(dir, 64 * 1024 * 1024, 65536, 262144);
        if args[2] == "reclaim-tail" {
            if !dir.join("index.db").is_file() {
                return Err(io::Error::other("expected an existing cache"));
            }
            let freed = open()?.reclaim_tail()?;
            println!("reclaimed_bytes={freed}");
            return Ok(());
        }
        let port: u16 = args[2].parse().map_err(io::Error::other)?;
        let mut store = open()?;
        let socket = TcpListener::bind(("127.0.0.1", port))?;
        println!("{}", socket.local_addr()?);
        for client in socket.incoming() {
            let mut client = client?;
            let (status, body) = match request(&mut client, &mut store) {
                Ok(data) => ("200 OK", data),
                Err(status) => (status, Vec::new()),
            };
            let _ = respond(&mut client, status, &body);
        }
        Ok(())
    }
}
