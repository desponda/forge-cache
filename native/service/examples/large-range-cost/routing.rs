//! Compare one authority hop with a direct read through the same selected owner.

use crate::{
    Result,
    local::{self, Server, TrialDir},
    sample,
    trial::{ReadRoute, SIZE, SLICE, client, connection, read},
    wire::build::bazel::remote::execution::v2::{
        GetCapabilitiesRequest, capabilities_client::CapabilitiesClient,
    },
    workload::{self, Blob, Client, MAX_READ_FRAME},
};
use serde_json::{Value, json};
use std::{
    ffi::OsString,
    fs,
    net::SocketAddrV4,
    ops::Range,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::time::timeout;
use tonic::metadata::{Ascii, MetadataValue};

const USAGE: &str = "large-range-cost routing FORGE_SERVICE head-first|tail-first";
const OWNERS: usize = 3;
const SKEW: usize = 17;
const RUN_LIMIT: Duration = Duration::from_secs(270);
type Pin = MetadataValue<Ascii>;

fn shapes(tail_first: bool) -> [(&'static str, Range<usize>); 3] {
    let mut shapes = [
        ("head", SKEW..SKEW + SLICE),
        ("tail", SIZE - SLICE - SKEW..SIZE - SKEW),
        ("whole", 0..SIZE),
    ];
    if tail_first {
        shapes.swap(0, 1);
    }
    shapes
}

fn aligned_spool_bytes(range: &Range<usize>) -> usize {
    (range.end.div_ceil(MAX_READ_FRAME) - range.start / MAX_READ_FRAME) * MAX_READ_FRAME
}

struct Child {
    server: Server,
    directory: PathBuf,
    role: String,
    address: SocketAddrV4,
    segment_bytes: u64,
}

impl Child {
    fn sample(&mut self) -> Result<[u64; sample::IO.len()]> {
        self.server.running()?;
        let pid = self.server.pid();
        if self.directory.join("payload.v1.seg").metadata()?.len() != self.segment_bytes {
            return Err(format!("unexpected segment length for {}", self.role).into());
        }
        sample::counters(&sample::bounded(&format!("/proc/{pid}/io"))?)
    }
}

struct Owner {
    client: Client,
    pin: Pin,
    identity: String,
}

async fn owner(binary: &Path, root: &Arc<TrialDir>, member: usize) -> Result<(Child, Owner)> {
    let role = format!("owner-{member}");
    let directory = root.0.join(&role);
    fs::create_dir(&directory)?;
    let mut command = Server::command(binary, &root.0);
    command
        .arg(&directory)
        .arg("0")
        .env("FORGE_LARGE_BLOBS", "1")
        .env("FORGE_MAX_BYTES", (2 * SIZE).to_string())
        .env("FORGE_MAX_OBJECTS", "8")
        .env("FORGE_MAX_PARTS", "16384");
    let (server, address, _) = Server::start(command, root, None).await?;
    let channel = connection(address).await?;
    let response = timeout(
        local::CALL_TIMEOUT,
        CapabilitiesClient::new(channel.clone())
            .max_decoding_message_size(4096)
            .get_capabilities(workload::request(GetCapabilitiesRequest::default())),
    )
    .await??;
    let identities = response.metadata().get_all("x-forge-large-replica-v1");
    let mut ids = identities.iter();
    let identity = ids.next().ok_or("missing large owner identity")?.to_str()?;
    if identity.len() != 64
        || !identity
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        || ids.next().is_some()
        || response
            .metadata()
            .contains_key("x-forge-static-replica-v1")
        || response
            .get_ref()
            .cache_capabilities
            .as_ref()
            .is_none_or(|caps| caps.max_cas_blob_size_bytes != SIZE as i64)
    {
        return Err("invalid dedicated owner capability or ambiguous identity".into());
    }
    let pin = format!("large-v1.{identity}").parse()?;
    Ok((
        Child {
            server,
            directory,
            role,
            address,
            segment_bytes: SIZE as u64,
        },
        Owner {
            client: client(channel),
            pin,
            identity: identity.to_owned(),
        },
    ))
}

async fn authority(
    binary: &Path,
    root: &Arc<TrialDir>,
    ports: [u16; OWNERS],
) -> Result<(Child, SocketAddrV4, Client)> {
    let directory = root.0.join("authority");
    let scratch = root.0.join("scratch");
    fs::create_dir(&directory)?;
    fs::create_dir(&scratch)?;
    let mut command = Server::command(binary, &root.0);
    command
        .arg("cluster")
        .arg(&directory)
        .arg("0")
        .arg(format!("{},{},{}", ports[0], ports[1], ports[2]))
        .env("FORGE_CLUSTER_SPOOL_DIR", scratch)
        .env("FORGE_MIRROR_ACKS", "3")
        .env("FORGE_INVENTORY_PORT", "0");
    let (server, address, diagnostic) = Server::start(command, root, Some(" inventory=")).await?;
    let diagnostic = diagnostic.ok_or("missing authority metrics address")?;
    let client = client(connection(address).await?);
    Ok((
        Child {
            server,
            directory,
            role: "authority".into(),
            address,
            segment_bytes: 0,
        },
        diagnostic,
        client,
    ))
}

#[derive(Clone, Copy)]
struct Mirror {
    attempts: [u64; OWNERS],
    selected: [u64; OWNERS],
}

impl Mirror {
    async fn scrape(address: SocketAddrV4) -> Result<Self> {
        let body = local::metrics(address, true).await?;
        Self::parse(&body)
    }

    fn parse(body: &str) -> Result<Self> {
        let mut attempts = [0; OWNERS];
        let mut selected = [0; OWNERS];
        for peer in 0..OWNERS {
            let labels = format!("{{group=\"0\",peer=\"{peer}\"}} ");
            attempts[peer] =
                local::counter(body, &format!("forge_mirror_read_attempts_total{labels}"))?;
            selected[peer] = local::counter(
                body,
                &format!("forge_mirror_read_selected_items_total{labels}"),
            )?;
        }
        Ok(Self { attempts, selected })
    }

    fn selected_owner(self, before: Self) -> Result<Option<usize>> {
        let mut matched = None;
        for peer in 0..OWNERS {
            match (
                self.attempts[peer].checked_sub(before.attempts[peer]),
                self.selected[peer].checked_sub(before.selected[peer]),
            ) {
                (Some(0), Some(0)) => (),
                (Some(1), Some(1)) if matched.is_none() => matched = Some(peer),
                _ => return Err("unexpected mirror attempts or selected items".into()),
            }
        }
        Ok(matched)
    }
}

async fn measured(
    children: &mut [Child],
    blob: &Blob,
    range: Range<usize>,
    endpoint: &mut Client,
    route: ReadRoute<'_>,
) -> Result<Value> {
    let before = children
        .iter_mut()
        .map(Child::sample)
        .collect::<Result<Vec<_>>>()?;
    let cost = timeout(
        workload::RPC_LIMIT,
        read(endpoint, blob, range, Instant::now(), route),
    )
    .await??;
    let mut processes = Vec::with_capacity(children.len());
    for (child, previous) in children.iter_mut().zip(before) {
        let delta = sample::delta(previous, child.sample()?)?;
        processes.push(json!({
            "role": child.role, "pid": child.server.pid(), "address": child.address.to_string(),
            "proc_io_delta": delta, "checked_segment_bytes": child.segment_bytes,
        }));
    }
    Ok(json!({"client": cost.json(), "processes": processes}))
}

async fn execute(binary: &Path, tail_first: bool) -> Result<()> {
    let root = Arc::new(TrialDir::new()?);
    let blob = Blob::new(SIZE);
    let sha256 = local::binary_hash(binary)?;
    let kernel = sample::bounded("/proc/sys/kernel/osrelease")?;
    let mut children = Vec::with_capacity(OWNERS + 1);
    let mut owners: Vec<Owner> = Vec::with_capacity(OWNERS);
    for member in 0..OWNERS {
        let (child, owner) = owner(binary, &root, member).await?;
        if owners.iter().any(|old| old.identity == owner.identity) {
            return Err("owners must have distinct identities".into());
        }
        children.push(child);
        owners.push(owner);
    }
    let ports = std::array::from_fn(|member| children[member].address.port());
    let (authority, diagnostic, mut routed) = authority(binary, &root, ports).await?;
    let filesystem = rustix::fs::statfs(&root.0)?.f_type;
    children.push(authority);

    timeout(
        workload::RPC_LIMIT,
        blob.query(&mut routed, "route-seed", false),
    )
    .await??;
    let seeded = timeout(workload::RPC_LIMIT, blob.upload(&mut routed, "route-seed")).await??;
    timeout(
        workload::RPC_LIMIT,
        blob.query(&mut routed, "route-seed", true),
    )
    .await??;

    let mut phases = Vec::with_capacity(3);
    for (shape, range) in shapes(tail_first) {
        let before = Mirror::scrape(diagnostic).await?;
        let routed_read = measured(
            &mut children,
            &blob,
            range.clone(),
            &mut routed,
            ReadRoute::Authority,
        )
        .await?;
        let selected = Mirror::scrape(diagnostic).await?;
        let peer = selected
            .selected_owner(before)?
            .ok_or("authority read selected no owner")?;
        let direct = &mut owners[peer];
        let direct_read = measured(
            &mut children,
            &blob,
            range.clone(),
            &mut direct.client,
            ReadRoute::Pinned(&direct.pin),
        )
        .await?;
        if Mirror::scrape(diagnostic)
            .await?
            .selected_owner(selected)?
            .is_some()
        {
            return Err("direct pinned read changed authority counters".into());
        }
        phases.push(json!({
            "shape": shape, "read_offset_bytes": range.start, "requested_range_bytes": range.len(),
            "authority": routed_read, "direct_pinned_owner": direct_read,
            "selected_peer": peer, "selected_owner_pid": children[peer].server.pid(),
            "mirror_read_attempts": 1, "mirror_read_selected_items": 1,
            "owner_to_authority_payload_bytes": SIZE,
            "authority_spool_logical_write_bytes": SIZE,
            "authority_spool_verified_replay_bytes": aligned_spool_bytes(&range),
        }));
    }

    drop((routed, owners));
    // Stop the authority before the stores it references.
    while let Some(child) = children.pop() {
        child.server.stop().await?;
    }
    println!(
        "{}",
        json!({
            "schema": "forge-large-range-routing-v1",
            "service_sha256": sha256, "kernel": kernel.trim(), "arch": std::env::consts::ARCH,
            "filesystem_type": filesystem, "object_sha256": blob.hash, "acknowledged_bytes": seeded,
            "offset_order": if tail_first { "tail-first" } else { "head-first" },
            "pair_order": "authority_then_same_pinned_owner",
            "os_page_cache": "uncontrolled",
            "route_bytes_basis": "single successful full owner fetch and aligned spool proof reads",
            "process_io_basis": "Linux procfs counters per PID, metric scrapes outside the windows",
            "phases": phases,
        })
    );
    Ok(())
}

pub(super) async fn run(args: &[OsString]) -> Result<()> {
    let [binary, order] = args else {
        return Err(USAGE.into());
    };
    let tail_first = match order.to_str() {
        Some("head-first") => false,
        Some("tail-first") => true,
        _ => return Err(USAGE.into()),
    };
    let path = Path::new(binary).canonicalize()?;
    let metadata = path.metadata()?;
    if !metadata.is_file() || metadata.permissions().mode() & 0o111 == 0 {
        return Err("FORGE_SERVICE must name a trusted executable regular file".into());
    }
    timeout(RUN_LIMIT, execute(&path, tail_first)).await?
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reversed_offsets_preserve_exact_windows_and_frame_edges() {
        let forward = shapes(false);
        let reversed = shapes(true);
        assert_eq!(
            forward,
            [
                reversed[1].clone(),
                reversed[0].clone(),
                reversed[2].clone()
            ]
        );
        for ((_, range), expected) in forward[..2]
            .iter()
            .zip([[65519, 65536, 17], [17, 65536, 65519]])
        {
            assert_eq!(range.len(), 131072);
            assert_eq!(aligned_spool_bytes(range), 196608);
            let mut at = range.start;
            for length in expected {
                assert_eq!(crate::trial::spool_frame_bytes(at, range.end), length);
                at += length;
            }
            assert_eq!(at, range.end);
        }
        assert_eq!(aligned_spool_bytes(&forward[2].1), SIZE);
    }

    #[test]
    fn selection_witness_rejects_retries_and_missing_or_duplicate_counters() {
        let start = Mirror {
            attempts: [1, 2, 3],
            selected: [1, 2, 3],
        };
        let clean = Mirror {
            attempts: [1, 3, 3],
            selected: [1, 3, 3],
        };
        assert_eq!(clean.selected_owner(start).unwrap(), Some(1));
        assert_eq!(clean.selected_owner(clean).unwrap(), None);
        let fallback = Mirror {
            attempts: [2, 3, 3],
            ..clean
        };
        assert!(fallback.selected_owner(start).is_err());
        assert!(start.selected_owner(clean).is_err());
        assert!(Mirror::parse("").is_err());
        let mut text = String::new();
        use std::fmt::Write as _;
        for peer in 0..OWNERS {
            writeln!(
                text,
                "forge_mirror_read_attempts_total{{group=\"0\",peer=\"{peer}\"}} {peer}"
            )
            .unwrap();
            writeln!(
                text,
                "forge_mirror_read_selected_items_total{{group=\"0\",peer=\"{peer}\"}} {peer}"
            )
            .unwrap();
        }
        assert_eq!(Mirror::parse(&text).unwrap().selected, [0, 1, 2]);
        text.push_str("forge_mirror_read_attempts_total{group=\"0\",peer=\"0\"} 0\n");
        assert!(Mirror::parse(&text).is_err());
    }
}
