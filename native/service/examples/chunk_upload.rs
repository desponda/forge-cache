//! Measure direct-owner upload reuse with two fresh, disposable loopback stores.
//! Run `chunk_upload CONTROL_PORT MAPPING_PORT [interior-insert|sparse-edit|inserted-prefix]`.
//! Enable FORGE_CHUNK_MAPPING=1 only on the mapping owner. Every successful
//! invocation emits one JSON receipt. No request is retried by the workload.
//! Request protobuf and gRPC record sizes count uncompressed application
//! messages. They exclude HTTP/2, transport, response headers and trailers.
//! The record count includes payload, so do not add the payload count to it.
#![forbid(unsafe_code)]

mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}
#[allow(clippy::doc_lazy_continuation)]
pub mod wire {
    tonic::include_proto!("api");
}

#[path = "chunk_upload/rpc.rs"]
mod rpc;

use rpc::{Owner, Traffic};
use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};
use std::{
    collections::BTreeMap,
    env,
    io::{self, Write},
    process::ExitCode,
    time::Duration,
};
use wire::build::bazel::remote::execution::v2::{Digest, digest_function};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;
const SHA256: i32 = digest_function::Value::Sha256 as i32;
const SIZE: usize = 8 << 20;
const INSERT: &[u8] = b"independent-edit-before-the-old-suffix";
const SPARSE: [usize; 4] = [65_537, (1 << 20) + 333, (3 << 20) + 555, (6 << 20) + 777];
const USAGE: &str = "usage: chunk_upload [--verify-only] CONTROL_PORT MAPPING_PORT [interior-insert|sparse-edit|inserted-prefix]";
const OVERALL: Duration = Duration::from_secs(120);

fn require(ok: bool, reason: &'static str) -> Result<()> {
    ok.then_some(()).ok_or_else(|| reason.into())
}

fn digest(data: &[u8]) -> Digest {
    Digest {
        hash: format!("{:x}", Sha256::digest(data)),
        size_bytes: data.len() as i64,
    }
}

#[derive(Clone, Copy)]
enum Variant {
    InteriorInsert,
    SparseEdit,
    InsertedPrefix,
}

impl Variant {
    fn parse(name: &str) -> Result<Self> {
        match name {
            "interior-insert" => Ok(Self::InteriorInsert),
            "sparse-edit" => Ok(Self::SparseEdit),
            "inserted-prefix" => Ok(Self::InsertedPrefix),
            _ => Err(USAGE.into()),
        }
    }

    fn name(self) -> &'static str {
        match self {
            Self::InteriorInsert => "interior-insert",
            Self::SparseEdit => "sparse-edit",
            Self::InsertedPrefix => "inserted-prefix",
        }
    }

    // Match the existing chunk-reuse example's input byte-for-byte.
    fn corpus(self) -> (Vec<u8>, Vec<u8>) {
        let mut state: u64 = match self {
            Self::InteriorInsert => 0x6f42_6344_e24d_9371,
            Self::SparseEdit => 0x9fd9_7264_b655_2e1d,
            Self::InsertedPrefix => 0x7284_4c75_3fda_901b,
        };
        let mut base = Vec::with_capacity(SIZE);
        for _ in 0..SIZE / 8 {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            base.extend(state.to_le_bytes());
        }
        let edit = match self {
            Self::SparseEdit => {
                let mut edit = base.clone();
                for offset in SPARSE {
                    edit[offset] ^= 0xff;
                }
                edit
            }
            Self::InteriorInsert | Self::InsertedPrefix => {
                let at = if matches!(self, Self::InteriorInsert) {
                    4093
                } else {
                    0
                };
                let mut edit = Vec::with_capacity(SIZE + INSERT.len());
                edit.extend_from_slice(&base[..at]);
                edit.extend_from_slice(INSERT);
                edit.extend_from_slice(&base[at..]);
                edit
            }
        };
        (base, edit)
    }
}

fn options(mut args: impl Iterator<Item = String>) -> Result<(u16, u16, Variant)> {
    let control = args.next().ok_or(USAGE)?.parse()?;
    let mapping = args.next().ok_or(USAGE)?.parse()?;
    let variant = Variant::parse(args.next().as_deref().unwrap_or("interior-insert"))?;
    require(
        control != 0 && mapping != 0 && control != mapping && args.next().is_none(),
        USAGE,
    )?;
    Ok((control, mapping, variant))
}

struct Chunk<'a> {
    id: Digest,
    bytes: &'a [u8],
}

fn cut(bytes: &[u8]) -> Vec<Chunk<'_>> {
    forge_storage::split(bytes)
        .map(|bytes| Chunk {
            id: digest(bytes),
            bytes,
        })
        .collect()
}

fn by_hash<'a>(chunks: &'a [Chunk<'_>]) -> BTreeMap<&'a str, &'a Chunk<'a>> {
    chunks
        .iter()
        .map(|chunk| (chunk.id.hash.as_str(), chunk))
        .collect()
}

// After losing both processes, perform only capability checks and reads.
// A second upload could conceal a failed or partially recovered registration.
async fn verify_only(control: u16, mapping: u16, variant: Variant) -> Result<Value> {
    let (base, edit) = variant.corpus();
    let base_id = digest(&base);
    let edit_id = digest(&edit);
    for (port, enabled) in [(control, false), (mapping, true)] {
        let owner = Owner::new(port)?;
        let mut traffic = Traffic::default();
        owner.capabilities(enabled, &mut traffic).await?;
        owner.check_read(&base_id, &base, &mut traffic).await?;
        owner.check_read(&edit_id, &edit, &mut traffic).await?;
        require(
            traffic.payload_sent == 0 && traffic.payload_received == base.len() + edit.len(),
            "reopen read totals differ",
        )?;
    }
    Ok(
        json!({"workload":"chunk-upload-reopen-v1","variant":variant.name(),"base":base_id.hash,"edit":edit_id.hash,"verified_parent_copies":4}),
    )
}

async fn run(control: u16, mapping: u16, variant: Variant) -> Result<Value> {
    let (base, edit) = variant.corpus();
    let base_id = digest(&base);
    let edit_id = digest(&edit);
    let base_chunks = cut(&base);
    let edit_chunks = cut(&edit);
    let base_distinct = by_hash(&base_chunks);
    let edit_distinct = by_hash(&edit_chunks);
    require(
        base_id != edit_id
            && base_distinct.len() == base_chunks.len()
            && edit_distinct.len() == edit_chunks.len(),
        "v1 fixture must have distinct parents and no repeated chunks",
    )?;

    let control = Owner::new(control)?;
    let mapping = Owner::new(mapping)?;
    let mut control_preflight = Traffic::default();
    let mut mapping_preflight = Traffic::default();
    control.capabilities(false, &mut control_preflight).await?;
    mapping.capabilities(true, &mut mapping_preflight).await?;
    let parents = [&base_id, &edit_id];
    let mut cold = base_distinct.clone();
    cold.extend(edit_distinct.iter().map(|(&hash, &chunk)| (hash, chunk)));
    control
        .expect_missing(&parents, &parents, &mut control_preflight)
        .await?;
    mapping
        .expect_missing(&parents, &parents, &mut mapping_preflight)
        .await?;
    let cold_keys: Vec<_> = cold.values().map(|chunk| &chunk.id).collect();
    mapping
        .expect_missing(&cold_keys, &cold_keys, &mut mapping_preflight)
        .await?;

    let mut control_seed = Traffic::default();
    let mut mapping_seed = Traffic::default();
    control.put(&base_id, &base, &mut control_seed).await?;
    mapping.put(&base_id, &base, &mut mapping_seed).await?;
    let mut aliases = Traffic::default();
    mapping
        .map_seed(&base_id, &base_chunks, &mut aliases)
        .await?;

    let mut presence = Traffic::default();
    let missing: Vec<_> = edit_distinct
        .values()
        .copied()
        .filter(|chunk| !base_distinct.contains_key(chunk.id.hash.as_str()))
        .collect();
    let edit_keys: Vec<_> = edit_distinct.values().map(|chunk| &chunk.id).collect();
    let expected: Vec<_> = missing.iter().map(|chunk| &chunk.id).collect();
    mapping
        .expect_missing(&edit_keys, &expected, &mut presence)
        .await?;
    mapping
        .expect_missing(&[&edit_id], &[&edit_id], &mut presence)
        .await?;
    require(
        !missing.is_empty() && missing.len() < edit_chunks.len(),
        "fixture must both miss and reuse chunks",
    )?;

    let mut control_edit = Traffic::default();
    let mut missing_uploads = Traffic::default();
    let mut registration = Traffic::default();
    control.put(&edit_id, &edit, &mut control_edit).await?;
    for chunk in &missing {
        mapping
            .put(&chunk.id, chunk.bytes, &mut missing_uploads)
            .await?;
    }
    mapping
        .register(&edit_id, &edit_chunks, &mut registration)
        .await?;

    let mut control_read = Traffic::default();
    let mut mapping_read = Traffic::default();
    for (id, bytes) in [(&base_id, &base), (&edit_id, &edit)] {
        control.check_read(id, bytes, &mut control_read).await?;
        mapping.check_read(id, bytes, &mut mapping_read).await?;
    }
    let missing_bytes = missing.iter().map(|chunk| chunk.bytes.len()).sum::<usize>();
    require(
        control_edit.payload_sent == edit.len()
            && missing_uploads.payload_sent == missing_bytes
            && registration.payload_sent == 0
            && control_read.payload_received == base.len() + edit.len()
            && mapping_read.payload_received == control_read.payload_received,
        "receipt did not reconcile with the expected payloads",
    )?;
    Ok(json!({
        "workload": "chunk-upload-v1",
        "variant": variant.name(),
        "base": {"sha256": base_id.hash, "logical_bytes": base.len(), "chunks": base_chunks.len()},
        "edit": {"sha256": edit_id.hash, "logical_bytes": edit.len(), "chunks": edit_chunks.len()},
        "missing_edit_chunks": missing.len(),
        "reused_edit_payload_bytes": edit.len() - missing_bytes,
        "control": {
            "preflight": control_preflight.receipt(),
            "seed_upload": control_seed.receipt(),
            "edit_upload": control_edit.receipt(),
            "edit_request_grpc_record_bytes": control_edit.request_record_bytes(),
            "verified_parent_reads": control_read.receipt(),
        },
        "mapping": {
            "preflight": mapping_preflight.receipt(),
            "seed_upload": mapping_seed.receipt(),
            "seed_alias_mapping": aliases.receipt(),
            "edit_find_missing": presence.receipt(),
            "missing_chunk_uploads": missing_uploads.receipt(),
            "register": registration.receipt(),
            "edit_request_grpc_record_bytes": presence.request_record_bytes()
                + missing_uploads.request_record_bytes()
                + registration.request_record_bytes(),
            "verified_parent_reads": mapping_read.receipt(),
        },
    }))
}

async fn command() -> Result<()> {
    let mut args = env::args().skip(1).peekable();
    let verify = args.next_if(|a| a == "--verify-only").is_some();
    let (control, mapping, variant) = options(args)?;
    let receipt = tokio::time::timeout(OVERALL, async move {
        if verify {
            verify_only(control, mapping, variant).await
        } else {
            run(control, mapping, variant).await
        }
    })
    .await??;
    let mut output = io::stdout().lock();
    serde_json::to_writer(&mut output, &receipt)?;
    writeln!(output)?;
    output.flush()?;
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    match command().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("chunk_upload: {error}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn variants_match_existing_reuse_fixture() {
        for (variant, count, misses, bytes) in [
            (Variant::InteriorInsert, 103, 1, 69_703),
            (Variant::SparseEdit, 99, 4, 333_444),
            (Variant::InsertedPrefix, 102, 1, 112_337),
        ] {
            let (base, edit) = variant.corpus();
            let old = cut(&base);
            let new = cut(&edit);
            let distinct = by_hash(&old);
            let missing: Vec<_> = new
                .iter()
                .filter(|part| !distinct.contains_key(part.id.hash.as_str()))
                .collect();
            assert_eq!(
                (old.len(), new.len(), missing.len()),
                (count, count, misses)
            );
            assert_eq!(
                missing.iter().map(|part| part.bytes.len()).sum::<usize>(),
                bytes
            );
        }
    }

    #[test]
    fn requires_two_distinct_nonzero_ports_and_a_known_workload() {
        let parse = |args: &[&str]| options(args.iter().map(|arg| (*arg).to_owned()));
        assert!(parse(&["1234", "1235", "sparse-edit"]).is_ok());
        assert!(parse(&["1234", "1234"]).is_err());
        assert!(parse(&["1234", "0"]).is_err());
        assert!(parse(&["1234", "1235", "other"]).is_err());
        assert!(parse(&["1234", "1235", "sparse-edit", "extra"]).is_err());
    }
}
