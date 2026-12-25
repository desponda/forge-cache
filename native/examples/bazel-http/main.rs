//! Bounded, in-memory HTTP cache for the portable Bazel smoke fixture.
#![forbid(unsafe_code)]

mod action;
mod http;

use std::{
    env,
    ffi::OsStr,
    io::{self, Write},
};

const PAYLOAD_BYTES: usize = 5 * 1024 * 1024;
const USAGE: &str = "usage: bazel-http [--payload grpc|http | --bazel BAZEL]";

fn payload(transport: &OsStr, mut out: impl Write) -> io::Result<()> {
    let mut state: u32 = match transport.to_str() {
        Some("grpc") => 42,
        Some("http") => 43,
        _ => return Err(io::Error::new(io::ErrorKind::InvalidInput, USAGE)),
    };
    let mut block = [0; 8192];
    let mut remaining = PAYLOAD_BYTES;
    while remaining != 0 {
        let len = remaining.min(block.len());
        for byte in &mut block[..len] {
            state = state.wrapping_mul(1664525).wrapping_add(1013904223);
            *byte = (state >> 24) as u8;
        }
        out.write_all(&block[..len])?;
        remaining -= len;
    }
    out.flush()
}

fn serve(bazel: Option<&OsStr>) -> io::Result<()> {
    use std::{
        net::{Ipv4Addr, TcpListener},
        path::Path,
        process::{Child, Command, Stdio},
        thread,
        time::{Duration, Instant},
    };

    // The fixture owns this direct child. On Windows the script joins a
    // kill-on-close Job Object before launching any build process.
    struct Script(Child);
    impl Drop for Script {
        fn drop(&mut self) {
            if !matches!(self.0.try_wait(), Ok(Some(_))) {
                let _ = self.0.kill();
                let deadline = Instant::now() + Duration::from_secs(2);
                while Instant::now() < deadline {
                    if matches!(self.0.try_wait(), Ok(Some(_))) {
                        return;
                    }
                    thread::sleep(Duration::from_millis(20));
                }
                eprintln!("could not confirm the smoke launcher exited within two seconds");
            }
        }
    }

    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    listener.set_nonblocking(true)?;
    let address = listener.local_addr()?;
    {
        let mut out = io::stdout().lock();
        writeln!(out, "{address}")?;
        out.flush()?;
    }

    let mut script = if let Some(bazel) = bazel {
        let root = Path::new(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .ok_or_else(|| io::Error::other("missing repository root"))?;
        let mut command = Command::new("pwsh");
        command
            .current_dir(root)
            .args(["-NoProfile", "-NonInteractive", "-File"])
            .arg(root.join("scripts/bazel-smoke.ps1"))
            .arg("-Url")
            .arg(format!("http://{address}"))
            .arg("-Bazel")
            .arg(bazel)
            .stdin(Stdio::null());
        #[cfg(windows)]
        command.arg("-ContainProcessTree");
        let script = command.spawn()?;
        Some((Script(script), Instant::now() + Duration::from_secs(300)))
    } else {
        None
    };

    let mut cache = http::Cache::default();
    loop {
        if let Some((script, deadline)) = &mut script {
            if let Some(status) = script.0.try_wait()? {
                return if status.success() && cache.action_round_trip() {
                    Ok(())
                } else {
                    Err(io::Error::other(format!(
                        "Bazel smoke failed ({status}, action PUT/GET observed: {})",
                        cache.action_round_trip()
                    )))
                };
            }
            if Instant::now() >= *deadline {
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "Bazel smoke deadline",
                ));
            }
        }
        match listener.accept() {
            Ok((stream, peer)) if peer.ip().is_loopback() => {
                // Explicitly set mode because inheritance differs by platform.
                stream.set_nonblocking(false)?;
                let deadline = script.as_ref().map(|(_, deadline)| *deadline);
                http::handle(stream, address.port(), &mut cache, deadline);
            }
            Ok(_) => {}
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                thread::sleep(Duration::from_millis(5));
            }
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(error) => return Err(error),
        }
    }
}

fn main() -> io::Result<()> {
    let args: Vec<_> = env::args_os().skip(1).take(3).collect();
    match args.as_slice() {
        [] => serve(None),
        [flag, transport] if flag == "--payload" => payload(transport, io::stdout().lock()),
        [flag, bazel] if flag == "--bazel" && !bazel.is_empty() => serve(Some(bazel)),
        _ => Err(io::Error::new(io::ErrorKind::InvalidInput, USAGE)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sha2::{Digest, Sha256};

    #[test]
    fn payload_matches_both_linux_smoke_inputs() {
        for (transport, expected) in [
            (
                "grpc",
                "af14f21974d3a8cca2c19fdd240679bb113e0fe2c23bd7e0703c468d928497bc",
            ),
            (
                "http",
                "f03068a9f28fb3423fb4db52ddd28deb562f9e626bac4334717735f336f72e20",
            ),
        ] {
            let mut bytes = Vec::new();
            payload(OsStr::new(transport), &mut bytes).unwrap();
            assert_eq!(bytes.len(), PAYLOAD_BYTES);
            assert_eq!(format!("{:x}", Sha256::digest(bytes)), expected);
        }
        let mut out = Vec::new();
        assert!(payload(OsStr::new("https"), &mut out).is_err());
        assert!(out.is_empty());
    }
}
