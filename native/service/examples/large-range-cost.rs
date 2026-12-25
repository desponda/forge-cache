//! Measure direct-owner first-byte and completion costs for one fixed 128 MiB
//! object. Run each shape and load separately in a disposable Linux guest.
//!
//! cargo build --release --locked --offline --manifest-path native/service/Cargo.toml \
//!   --example large-range-cost --bin forge-service
//! native/service/target/release/examples/large-range-cost \
//!   native/service/target/release/forge-service 19341 tail idle
//!
//! Use the same measurement binary, unused loopback port and isolated TMPDIR
//! for alternating control and candidate owners. Repeat for head, tail,
//! whole and historical, with idle and pair load. Add --duplicate-before-read
//! to match the historical upload prelude. With pair, both independent RPCs
//! must overlap at the client. The shared process counters cover both calls.
//! Completion includes frame verification in the driver. Paired reads
//! exercise CPU and read-path contention without a competing store writer.
//!
//! store/large_read.rs resolves all extents and authenticates the whole object
//! before response headers at either offset. LargeRead::next_chunk then
//! walks extent metadata to the requested offset and rereads each intersecting
//! chunk, which can differ in length and count by offset. ByteStream schedules
//! each delivery step on the blocking pool. store/large_put.rs and
//! native/src/segment/append.rs change append/writeback cadence. Both arms
//! use the same whole-object read path.
//! Compare head/tail headers, first DATA, and process rchar/syscr/read_bytes to
//! distinguish changed read work from offset-specific replay and cache or
//! scheduling effects. Procfs counters include all activity in one owner.
//!
//! Strict reopen after process kill resets owner state and leaves OS page
//! cache uncontrolled. A small read_bytes delta is consistent with cached
//! I/O. Guest device and physical media costs remain outside the measurement.

#![forbid(unsafe_code)]

#[cfg(target_os = "linux")]
#[allow(dead_code)]
#[path = "ram-load/local.rs"]
mod local;
#[cfg(target_os = "linux")]
#[path = "streamed-owner-cost/sample.rs"]
mod sample;
#[cfg(target_os = "linux")]
#[allow(dead_code)]
#[path = "streamed-owner-cost/workload.rs"]
mod workload;

#[cfg(target_os = "linux")]
mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

#[cfg(target_os = "linux")]
#[allow(dead_code, clippy::doc_lazy_continuation)]
mod wire {
    tonic::include_proto!("api");
}

#[cfg(target_os = "linux")]
type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

#[cfg(target_os = "linux")]
mod trial {
    use super::{
        Result,
        local::{self, Server, TrialDir},
        sample::{self, Sample},
        wire::{
            build::bazel::remote::execution::v2::{
                GetCapabilitiesRequest, capabilities_client::CapabilitiesClient,
            },
            google::bytestream::ReadRequest,
        },
        workload::{self, Blob, Client},
    };
    use serde_json::{Value, json};
    use sha2::{Digest, Sha256};
    use std::{
        ffi::OsString,
        fs,
        net::{Ipv4Addr, SocketAddrV4},
        ops::Range,
        os::unix::fs::PermissionsExt,
        path::{Path, PathBuf},
        sync::Arc,
        time::Instant,
    };
    use tokio::time::timeout;
    use tonic::transport::{Channel, Endpoint};

    const USAGE: &str = "large-range-cost FORGE_SERVICE PORT head|tail|whole|historical idle|pair [--duplicate-before-read]";
    const SIZE: usize = 128 << 20;
    const SLICE: usize = 128 << 10;

    #[derive(Clone, Copy)]
    enum Shape {
        Head,
        Tail,
        Whole,
        Historical,
    }

    impl Shape {
        fn parse(value: &str) -> Result<Self> {
            match value {
                "head" => Ok(Self::Head),
                "tail" => Ok(Self::Tail),
                "whole" => Ok(Self::Whole),
                "historical" => Ok(Self::Historical),
                _ => Err(USAGE.into()),
            }
        }

        fn name(self) -> &'static str {
            match self {
                Self::Head => "head",
                Self::Tail => "tail",
                Self::Whole => "whole",
                Self::Historical => "historical",
            }
        }

        fn range(self, blob: &Blob) -> Range<usize> {
            match self {
                Self::Head => 0..SLICE,
                Self::Tail => SIZE - SLICE..SIZE,
                Self::Whole => 0..SIZE,
                Self::Historical => blob.range(),
            }
        }
    }

    struct Options {
        binary: PathBuf,
        address: SocketAddrV4,
        shape: Shape,
        paired: bool,
        duplicate: bool,
    }

    impl Options {
        fn parse(args: &[OsString]) -> Result<Self> {
            let [binary, port, shape, load, extras @ ..] = args else {
                return Err(USAGE.into());
            };
            let port = port.to_str().ok_or(USAGE)?.parse::<u16>()?;
            if port == 0 {
                return Err(
                    "supply a nonzero unused loopback port for both owner lifetimes".into(),
                );
            }
            let shape = Shape::parse(shape.to_str().ok_or(USAGE)?)?;
            let paired = match load.to_str() {
                Some("idle") => false,
                Some("pair") => true,
                _ => return Err(USAGE.into()),
            };
            let duplicate = match extras {
                [] => false,
                [flag] if flag == "--duplicate-before-read" => true,
                _ => return Err(USAGE.into()),
            };
            let binary = Path::new(binary).canonicalize()?;
            let metadata = binary.metadata()?;
            if !metadata.is_file() || metadata.permissions().mode() & 0o111 == 0 {
                return Err(
                    "FORGE_SERVICE must name a trusted local executable regular file".into(),
                );
            }
            Ok(Self {
                binary,
                address: SocketAddrV4::new(Ipv4Addr::LOCALHOST, port),
                shape,
                paired,
                duplicate,
            })
        }
    }

    fn elapsed_ns(start: Instant) -> u64 {
        u64::try_from(start.elapsed().as_nanos()).expect("bounded trial")
    }

    // Regenerate the streamed-owner-cost v1 corpus at any offset without
    // scanning earlier frames. The upload implementation supplies the digest.
    fn check_bytes(offset: usize, bytes: &[u8]) -> bool {
        let mut at = offset;
        let mut left = bytes;
        while !left.is_empty() {
            let mut word = (workload::SEED ^ (SIZE as u64).rotate_left(32))
                .wrapping_add((at as u64 / 8 + 1).wrapping_mul(0x9e37_79b9_7f4a_7c15));
            word = (word ^ (word >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            word = (word ^ (word >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            let expected = (word ^ (word >> 31)).to_le_bytes();
            let start = at % 8;
            let count = (8 - start).min(left.len());
            if left[..count] != expected[start..start + count] {
                return false;
            }
            at += count;
            left = &left[count..];
        }
        true
    }

    struct ReadCost {
        start_ns: u64,
        headers_ns: u64,
        first_data_ns: u64,
        complete_ns: u64,
        verified_bytes: usize,
    }

    impl ReadCost {
        fn json(&self) -> Value {
            json!({
                "start_from_phase_ns": self.start_ns,
                "response_headers_ns": self.headers_ns - self.start_ns,
                "first_data_ns": self.first_data_ns - self.start_ns,
                "complete_ns": self.complete_ns - self.start_ns,
                "verified_bytes": self.verified_bytes,
            })
        }
    }

    async fn read(
        client: &mut Client,
        blob: &Blob,
        range: Range<usize>,
        phase: Instant,
    ) -> Result<ReadCost> {
        let full = range == (0..SIZE);
        let request = workload::request(ReadRequest {
            resource_name: format!("blobs/{}/{}", blob.hash, SIZE),
            read_offset: range.start as i64,
            read_limit: if full { 0 } else { range.len() as i64 },
        });
        let start_ns = elapsed_ns(phase);
        let mut body = client.read(request).await?.into_inner();
        let headers_ns = elapsed_ns(phase);
        let mut first_data_ns = None;
        let mut at = range.start;
        let mut hash = full.then(Sha256::new);
        while let Some(frame) = body.message().await? {
            first_data_ns.get_or_insert_with(|| elapsed_ns(phase));
            let len = frame.data.len();
            if len == 0
                || len > workload::MAX_READ_FRAME
                || len > range.end - at
                || !check_bytes(at, &frame.data)
            {
                return Err(format!("unexpected payload at logical offset {at}").into());
            }
            if let Some(hash) = &mut hash {
                hash.update(&frame.data);
            }
            at += len;
        }
        if at != range.end || hash.is_some_and(|hash| format!("{:x}", hash.finalize()) != blob.hash)
        {
            return Err(format!("invalid read length or digest for {range:?}").into());
        }
        Ok(ReadCost {
            start_ns,
            headers_ns,
            first_data_ns: first_data_ns.ok_or("read returned no payload")?,
            complete_ns: elapsed_ns(phase),
            verified_bytes: at - range.start,
        })
    }

    async fn connection(address: SocketAddrV4) -> Result<Channel> {
        Ok(timeout(
            local::CALL_TIMEOUT,
            Endpoint::from_shared(format!("http://{address}"))?
                .connect_timeout(local::CALL_TIMEOUT)
                .connect(),
        )
        .await??)
    }

    fn client(channel: Channel) -> Client {
        Client::new(channel)
            .max_decoding_message_size(workload::MAX_READ_FRAME + 16)
            .max_encoding_message_size(workload::MAX_READ_FRAME + 256)
    }

    async fn owner(
        options: &Options,
        root: &Arc<TrialDir>,
        store: &Path,
        strict: bool,
    ) -> Result<(Server, Client, Option<Client>)> {
        let mut command = Server::command(&options.binary, &root.0);
        command
            .arg(store)
            .arg(options.address.port().to_string())
            .env("FORGE_LARGE_BLOBS", "1")
            .env("FORGE_MAX_BYTES", (2 * SIZE).to_string())
            .env("FORGE_MAX_OBJECTS", "8")
            .env("FORGE_MAX_PARTS", "16384")
            .env(
                "FORGE_REQUIRE_EXISTING_STORE",
                if strict { "1" } else { "0" },
            );
        let (server, ready, _) = Server::start(command, root, None).await?;
        if ready != options.address {
            return Err(format!("unexpected owner address {ready}").into());
        }
        let channel = connection(ready).await?;
        let capabilities = timeout(
            local::CALL_TIMEOUT,
            CapabilitiesClient::new(channel.clone())
                .max_decoding_message_size(4096)
                .get_capabilities(workload::request(GetCapabilitiesRequest::default())),
        )
        .await??
        .into_inner();
        if capabilities
            .cache_capabilities
            .is_none_or(|caps| caps.max_cas_blob_size_bytes != SIZE as i64)
        {
            return Err("expected a direct 128 MiB owner".into());
        }
        let competing = if options.paired {
            Some(client(connection(ready).await?))
        } else {
            None
        };
        Ok((server, client(channel), competing))
    }

    async fn measure(
        server: &mut Server,
        store: &Path,
        blob: &Blob,
        range: Range<usize>,
        probe: &mut Client,
        peer: Option<&mut Client>,
        phase: &str,
    ) -> Result<Value> {
        server.running()?;
        let pid = server.pid();
        let before = Sample::capture(pid, store)?;
        let started = Instant::now();
        let (probe, peer) = timeout(workload::RPC_LIMIT, async {
            let target = read(probe, blob, range.clone(), started);
            if let Some(peer) = peer {
                let (target, peer) =
                    tokio::try_join!(target, read(peer, blob, range.clone(), started))?;
                if target.start_ns >= peer.complete_ns || peer.start_ns >= target.complete_ns {
                    return Err("paired RPC intervals did not overlap".into());
                }
                Ok::<_, Box<dyn std::error::Error>>((target, Some(peer)))
            } else {
                Ok((target.await?, None))
            }
        })
        .await??;
        let after = Sample::capture(pid, store)?;
        server.running()?;
        if before.segment != SIZE as u64 || after.segment != before.segment {
            return Err("read phase did not preserve the expected segment length".into());
        }
        let owner = after.since(&before)?;
        if owner["proc_io_delta"].is_null() {
            return Err("owner /proc/PID/io accounting is unavailable".into());
        }
        Ok(json!({
            "phase": phase, "owner_pid": pid, "probe": probe.json(),
            "competing_read": peer.as_ref().map(ReadCost::json),
            "owner_process_counters": owner,
        }))
    }

    async fn execute(options: Options) -> Result<()> {
        let blob = Blob::new(SIZE);
        let range = options.shape.range(&blob);
        let binary_hash = local::binary_hash(&options.binary)?;
        let kernel = sample::bounded("/proc/sys/kernel/osrelease")?;
        let root = Arc::new(TrialDir::new()?);
        let store = root.0.join("owner");
        fs::create_dir(&store)?;
        let filesystem = rustix::fs::statfs(&store)?.f_type;
        let (mut server, mut probe, mut peer) = owner(&options, &root, &store, false).await?;
        timeout(workload::RPC_LIMIT, blob.query(&mut probe, "seed", false)).await??;
        timeout(workload::RPC_LIMIT, blob.upload(&mut probe, "seed")).await??;
        timeout(workload::RPC_LIMIT, blob.query(&mut probe, "seed", true)).await??;
        if options.duplicate {
            timeout(workload::RPC_LIMIT, blob.upload(&mut probe, "duplicate")).await??;
        }

        let mut phases = Vec::with_capacity(4);
        for phase in ["after_upload_first", "after_upload_repeat"] {
            phases.push(
                measure(
                    &mut server,
                    &store,
                    &blob,
                    range.clone(),
                    &mut probe,
                    peer.as_mut(),
                    phase,
                )
                .await?,
            );
        }
        drop((probe, peer));
        server.stop().await?;

        let (mut server, mut probe, mut peer) = owner(&options, &root, &store, true).await?;
        for phase in ["strict_reopen_first", "strict_reopen_repeat"] {
            phases.push(
                measure(
                    &mut server,
                    &store,
                    &blob,
                    range.clone(),
                    &mut probe,
                    peer.as_mut(),
                    phase,
                )
                .await?,
            );
        }
        drop((probe, peer));
        server.stop().await?;
        println!(
            "{}",
            json!({
                "schema": "forge-large-range-cost-v1",
                "service_sha256": binary_hash, "kernel": kernel.trim(), "arch": std::env::consts::ARCH,
                "filesystem_type": filesystem, "endpoint": options.address.to_string(),
                "workload": "streamed-owner-cost-v1", "object_sha256": blob.hash,
                "object_bytes": SIZE, "shape": options.shape.name(),
                "read_offset_bytes": range.start, "requested_range_bytes": range.len(),
                "foreground_reads": if options.paired { 2 } else { 1 },
                "duplicate_before_read": options.duplicate,
                "os_page_cache": "uncontrolled",
                "reopen": "strict after owner process kill and reap",
                "phases": phases,
            })
        );
        Ok(())
    }

    pub(super) async fn run() -> Result<()> {
        let args: Vec<_> = std::env::args_os().skip(1).take(6).collect();
        if matches!(args.as_slice(), [help] if help == "--help") {
            println!("{USAGE}");
            return Ok(());
        }
        let mut interrupt =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())?;
        let mut terminate =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
        tokio::select! {
            result = execute(Options::parse(&args)?) => result,
            _ = interrupt.recv() => Err("interrupted by SIGINT".into()),
            _ = terminate.recv() => Err("interrupted by SIGTERM".into()),
        }
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        #[test]
        fn offset_oracle_matches_known_unaligned_slices_and_detects_changes() {
            let blob = Blob::new(128 << 10);
            let mut head = [35, 230, 127, 165, 112, 234, 195, 97, 13, 232, 233];
            let tail = [176, 40, 99, 169, 202, 34, 253, 39, 160, 62, 107];
            assert!(check_bytes(5, &head));
            assert!(check_bytes(SIZE - tail.len(), &tail));
            head[9] ^= 1;
            assert!(!check_bytes(5, &head));
            assert_eq!(Shape::Head.range(&blob), 0..SLICE);
            assert_eq!(Shape::Tail.range(&blob), SIZE - SLICE..SIZE);
            assert_eq!(Shape::Whole.range(&blob), 0..SIZE);
        }
    }
}

#[cfg(target_os = "linux")]
#[tokio::main(flavor = "current_thread")]
async fn main() -> std::process::ExitCode {
    match trial::run().await {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("large-range-cost: {error}");
            std::process::ExitCode::FAILURE
        }
    }
}

#[cfg(not(target_os = "linux"))]
fn main() -> std::process::ExitCode {
    eprintln!("large-range-cost requires Linux");
    std::process::ExitCode::FAILURE
}
