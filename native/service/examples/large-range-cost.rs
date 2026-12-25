//! Measure direct-owner first-byte and completion costs for one fixed 128 MiB
//! object. Run each shape and load separately in a disposable Linux guest.
//!
//! cargo build --release --locked --offline --manifest-path native/service/Cargo.toml \
//!   --example large-range-cost --bin forge-service
//! native/service/target/release/examples/large-range-cost \
//!   native/service/target/release/forge-service 19341 tail idle
//! native/service/target/release/examples/large-range-cost routing \
//!   native/service/target/release/forge-service head-first
//!
//! For routing, use a private ext4 TMPDIR with at least 1 GiB available and
//! repeat with tail-first. The driver starts one authority and three owners
//! on private loopback ports. Every pair reads through the authority first,
//! then directly from the selected owner. The direct call can inherit cache
//! warmth, so use the pair for read-work attribution.
//!
//! Use the same measurement binary, unused loopback port and isolated TMPDIR
//! for alternating control and candidate owners. Repeat for head, tail,
//! head-over, whole and historical, with idle and pair load. Add --duplicate-before-read
//! to match the historical upload prelude. With pair, both independent RPCs
//! must overlap at the client. The shared process counters cover both calls.
//! Completion includes frame verification in the driver. Paired reads
//! exercise CPU and read-path contention without a competing store writer.
//!
//! store/large_read.rs resolves all extents and authenticates the whole object
//! before response headers at either offset. The streamed path then rereads
//! each intersecting extent. The small-range path captures the slice during
//! authentication. The receipt models both paths from CDC v1 boundaries in
//! the fixed corpus, without the owner index or observed process I/O.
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
#[path = "large-range-cost/routing.rs"]
mod routing;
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

    const USAGE: &str = "large-range-cost FORGE_SERVICE PORT head|tail|head-over|whole|historical idle|pair [--duplicate-before-read]\n+                        large-range-cost routing FORGE_SERVICE head-first|tail-first";
    pub(super) const SIZE: usize = 128 << 20;
    pub(super) const SLICE: usize = 128 << 10;
    const MIN_EXTENT: usize = 16 << 10;
    const MAX_EXTENT: usize = 256 << 10;

    #[derive(Clone, Copy)]
    enum Shape {
        Head,
        Tail,
        HeadOver,
        Whole,
        Historical,
    }

    impl Shape {
        fn parse(value: &str) -> Result<Self> {
            match value {
                "head" => Ok(Self::Head),
                "tail" => Ok(Self::Tail),
                "head-over" => Ok(Self::HeadOver),
                "whole" => Ok(Self::Whole),
                "historical" => Ok(Self::Historical),
                _ => Err(USAGE.into()),
            }
        }

        fn name(self) -> &'static str {
            match self {
                Self::Head => "head",
                Self::Tail => "tail",
                Self::HeadOver => "head-over",
                Self::Whole => "whole",
                Self::Historical => "historical",
            }
        }

        fn range(self, blob: &Blob) -> Range<usize> {
            match self {
                Self::Head => 0..SLICE,
                Self::Tail => SIZE - SLICE..SIZE,
                Self::HeadOver => 0..SLICE + 1,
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

    // Regenerate the streamed-owner-cost v1 corpus with an explicit
    // object size so unit tests can exercise the same oracle on small inputs.
    fn word(size: usize, index: usize) -> [u8; 8] {
        let mut word = (workload::SEED ^ (size as u64).rotate_left(32))
            .wrapping_add((index as u64 + 1).wrapping_mul(0x9e37_79b9_7f4a_7c15));
        word = (word ^ (word >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        word = (word ^ (word >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        (word ^ (word >> 31)).to_le_bytes()
    }

    fn fill(size: usize, mut offset: usize, mut output: &mut [u8]) {
        while !output.is_empty() {
            let expected = word(size, offset / 8);
            let start = offset % 8;
            let count = (8 - start).min(output.len());
            output[..count].copy_from_slice(&expected[start..start + count]);
            offset += count;
            output = &mut output[count..];
        }
    }

    #[derive(Default, Debug, PartialEq, Eq)]
    struct ExtentReads {
        extents: usize,
        bytes: usize,
    }

    impl ExtentReads {
        fn record(&mut self, bytes: usize) {
            self.extents += 1;
            self.bytes += bytes;
        }

        fn json(&self) -> Value {
            json!({"payload_extent_reads": self.extents, "payload_extent_bytes": self.bytes})
        }
    }

    #[derive(Debug, PartialEq, Eq)]
    struct ReadWork {
        authentication: ExtentReads,
        streamed: ExtentReads,
    }

    impl ReadWork {
        fn predict(blob: &Blob, range: Range<usize>) -> Result<Self> {
            if blob.size > SIZE || range.start >= range.end || range.end > blob.size {
                return Err("invalid extent model input".into());
            }
            let mut authentication = ExtentReads::default();
            let mut streamed = ExtentReads::default();
            let mut window = vec![0; MAX_EXTENT];
            let mut seen = std::collections::BTreeSet::new();
            let mut whole = Sha256::new();
            let mut offset = 0;
            let mut carried = 0;
            while offset < blob.size {
                let used = MAX_EXTENT.min(blob.size - offset);
                fill(blob.size, offset + carried, &mut window[carried..used]);
                // A full maximum-size window is enough for one canonical
                // cut. When the window is short it ends at the true EOF.
                let chunk = forge_storage::split(&window[..used])
                    .next()
                    .ok_or("CDC v1 returned no extent")?;
                let len = chunk.len();
                let end = offset + len;
                let digest: [u8; 32] = Sha256::digest(chunk).into();
                if !seen.insert(digest) || seen.len() > blob.size.div_ceil(MIN_EXTENT) {
                    return Err("workload extent model requires unique bounded CDC extents".into());
                }
                whole.update(chunk);
                authentication.record(len);
                if offset < range.end && range.start < end {
                    streamed.record(len);
                }
                window.copy_within(len..used, 0);
                carried = used - len;
                offset = end;
            }
            if format!("{:x}", whole.finalize()) != blob.hash {
                return Err("extent model corpus does not match upload digest".into());
            }
            Ok(Self {
                authentication,
                streamed,
            })
        }

        fn post_authentication(&self, requested: usize) -> &ExtentReads {
            const CAPTURED: ExtentReads = ExtentReads {
                extents: 0,
                bytes: 0,
            };
            if requested <= SLICE {
                &CAPTURED
            } else {
                &self.streamed
            }
        }

        fn json(&self, requested: usize) -> Value {
            json!({
                "authentication_per_read": self.authentication.json(),
                "streamed_delivery_per_read": self.streamed.json(),
                "bounded_range_delivery_per_read": self.post_authentication(requested).json(),
            })
        }
    }

    pub(super) struct ReadCost {
        start_ns: u64,
        headers_ns: u64,
        first_data_ns: u64,
        complete_ns: u64,
        verified_bytes: usize,
        frames: usize,
        first_frame_bytes: usize,
        last_frame_bytes: usize,
    }

    impl ReadCost {
        pub(super) fn json(&self) -> Value {
            json!({
                "start_from_phase_ns": self.start_ns,
                "response_headers_ns": self.headers_ns - self.start_ns,
                "first_data_ns": self.first_data_ns - self.start_ns,
                "complete_ns": self.complete_ns - self.start_ns,
                "verified_bytes": self.verified_bytes,
                "protobuf_frames": self.frames,
                "first_frame_bytes": self.first_frame_bytes,
                "last_frame_bytes": self.last_frame_bytes,
            })
        }
    }

    #[derive(Clone, Copy)]
    pub(super) enum ReadRoute<'a> {
        Direct,
        Pinned(&'a tonic::metadata::MetadataValue<tonic::metadata::Ascii>),
        Authority,
    }

    pub(super) fn spool_frame_bytes(at: usize, end: usize) -> usize {
        (workload::MAX_READ_FRAME - at % workload::MAX_READ_FRAME).min(end - at)
    }

    pub(super) async fn read(
        client: &mut Client,
        blob: &Blob,
        range: Range<usize>,
        phase: Instant,
        route: ReadRoute<'_>,
    ) -> Result<ReadCost> {
        let full = range == (0..SIZE);
        let mut request = workload::request(ReadRequest {
            resource_name: format!("blobs/{}/{}", blob.hash, SIZE),
            read_offset: range.start as i64,
            read_limit: if full { 0 } else { range.len() as i64 },
        });
        if let ReadRoute::Pinned(pin) = route {
            request
                .metadata_mut()
                .insert("x-forge-static-replica-v1", pin.clone());
        }
        let start_ns = elapsed_ns(phase);
        let response = client.read(request).await?;
        let headers_ns = elapsed_ns(phase);
        if response.metadata().contains_key("grpc-status") {
            return Err("unexpected terminal status in read headers".into());
        }
        let mut body = response.into_inner();
        let mut first_data_ns = None;
        let mut first_frame_bytes = 0;
        let mut last_frame_bytes = 0;
        let mut frames = 0;
        let mut at = range.start;
        let mut expected = [0; workload::MAX_READ_FRAME];
        let mut hash = full.then(Sha256::new);
        while let Some(frame) = body.message().await? {
            first_data_ns.get_or_insert_with(|| elapsed_ns(phase));
            let len = frame.data.len();
            if len == 0 || len > expected.len() || len > range.end - at {
                return Err(format!("unexpected payload at logical offset {at}").into());
            }
            if matches!(route, ReadRoute::Authority) && len != spool_frame_bytes(at, range.end) {
                return Err(format!("unexpected authority frame length {len} at {at}").into());
            }
            if frames == 0 {
                first_frame_bytes = len;
            }
            last_frame_bytes = len;
            frames += 1;
            fill(SIZE, at, &mut expected[..len]);
            if frame.data.as_ref() != &expected[..len] {
                return Err(format!("incorrect bytes at logical offset {at}").into());
            }
            if let Some(hash) = &mut hash {
                hash.update(&frame.data);
            }
            at += len;
        }
        let trailers = body.trailers().await?.ok_or("missing read trailers")?;
        let statuses = trailers.get_all("grpc-status");
        let mut statuses = statuses.iter();
        if statuses.next().map(|status| status.as_encoded_bytes()) != Some(b"0".as_slice())
            || statuses.next().is_some()
        {
            return Err("invalid read terminal status".into());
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
            frames,
            first_frame_bytes,
            last_frame_bytes,
        })
    }

    pub(super) async fn connection(address: SocketAddrV4) -> Result<Channel> {
        Ok(timeout(
            local::CALL_TIMEOUT,
            Endpoint::from_shared(format!("http://{address}"))?
                .connect_timeout(local::CALL_TIMEOUT)
                .connect(),
        )
        .await??)
    }

    pub(super) fn client(channel: Channel) -> Client {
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
            let target = read(probe, blob, range.clone(), started, ReadRoute::Direct);
            if let Some(peer) = peer {
                let (target, peer) = tokio::try_join!(
                    target,
                    read(peer, blob, range.clone(), started, ReadRoute::Direct)
                )?;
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
        let model = ReadWork::predict(&blob, range.clone())?;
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
                "predicted_direct_owner_work": model.json(range.len()),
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
        let work = async {
            if matches!(args.first(), Some(mode) if mode == "routing") {
                return super::routing::run(&args[1..]).await;
            }
            execute(Options::parse(&args)?).await
        };
        tokio::select! {
            result = work => result,
            _ = interrupt.recv() => Err("interrupted by SIGINT".into()),
            _ = terminate.recv() => Err("interrupted by SIGTERM".into()),
        }
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        #[test]
        fn offset_oracle_matches_known_unaligned_slices() {
            let blob = Blob::new(128 << 10);
            let mut actual = [0; 11];
            fill(SIZE, 5, &mut actual);
            assert_eq!(actual, [35, 230, 127, 165, 112, 234, 195, 97, 13, 232, 233]);
            fill(SIZE, SIZE - actual.len(), &mut actual);
            assert_eq!(actual, [176, 40, 99, 169, 202, 34, 253, 39, 160, 62, 107]);
            assert_eq!(Shape::Head.range(&blob), 0..SLICE);
            assert_eq!(Shape::Tail.range(&blob), SIZE - SLICE..SIZE);
            assert_eq!(Shape::HeadOver.range(&blob), 0..SLICE + 1);
            assert_eq!(Shape::Whole.range(&blob), 0..SIZE);
        }

        #[test]
        fn extent_model_distinguishes_head_tail_and_the_first_streamed_size() {
            // Independently derived CDC v1 lengths for this smaller corpus:
            // 173748, 53025, 37407, 50208, 73069, 100730, 36138.
            let blob = Blob::new(524_325);
            for (range, count, bytes) in [
                (0..131_072, 1, 173_748),
                (393_253..524_325, 2, 136_868),
                (0..131_073, 1, 173_748),
                (0..524_325, 7, 524_325),
            ] {
                let requested = range.len();
                let work = ReadWork::predict(&blob, range).unwrap();
                assert_eq!(
                    work.authentication,
                    ExtentReads {
                        extents: 7,
                        bytes: 524_325
                    }
                );
                assert_eq!(
                    work.streamed,
                    ExtentReads {
                        extents: count,
                        bytes
                    }
                );
                let delivery = if requested <= SLICE {
                    ExtentReads::default()
                } else {
                    ExtentReads {
                        extents: count,
                        bytes,
                    }
                };
                assert_eq!(work.post_authentication(requested), &delivery);
            }
            assert!(ReadWork::predict(&blob, 0..524_326).is_err());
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
