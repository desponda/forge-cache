//! Replay the owner restart v1 matrix and emit one JSON line per cell.
#![forbid(unsafe_code)]

#[cfg(target_os = "linux")]
#[path = "restart-replay/live.rs"]
mod live;
#[cfg(target_os = "linux")]
mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}
#[cfg(target_os = "linux")]
#[allow(dead_code, clippy::doc_lazy_continuation)]
mod wire {
    tonic::include_proto!("api");
}

use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};
use std::{
    collections::HashSet,
    env,
    ffi::OsString,
    io::{self, Write},
    path::PathBuf,
};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;
const USAGE: &str = "usage: restart-replay BINARY [--objects N,...] [--object-bytes 4096|16384] [--trials 1..5] [--no-owner-phases]\n       restart-replay --model-only [same options except BINARY]";
const WORKLOAD: &str = "forge-owner-restart-v1";
const PROFILES: [Profile; 4] = [
    Profile::Default,
    Profile::Inventory,
    Profile::Tracked,
    Profile::Fifo,
];
const MAX_OBJECTS: usize = 16_384;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Profile {
    Default,
    Inventory,
    Tracked,
    Fifo,
}

impl Profile {
    fn name(self) -> &'static str {
        match self {
            Self::Default => "default",
            Self::Inventory => "inventory",
            Self::Tracked => "inventory-tracked",
            Self::Fifo => "fifo",
        }
    }

    fn source_work(self, objects: usize, size: usize) -> Value {
        let audited = if matches!(self, Self::Tracked | Self::Fifo) {
            objects
        } else {
            0
        };
        json!({
            "liveObjects": objects, "uniqueChunks": objects, "manifestReferences": objects,
            "actionRows": 0, "repairRows": 0,
            "occupancyChunkRows": if self == Self::Inventory { objects } else { 0 },
            "auditObjectRows": audited, "auditChunkRows": audited, "auditManifestReferences": audited,
            "auditSegmentReadBytes": audited * size, "auditSha256InputBytes": 2 * audited * size,
            "retentionQueueRows": if self == Self::Fifo { objects } else { 0 },
        })
    }
}

struct Options {
    counts: Vec<usize>,
    size: usize,
    trials: usize,
    binary: Option<PathBuf>,
    phases: bool,
}

fn decimal(text: &str, max: usize) -> Result<usize> {
    if text.is_empty() || text.starts_with('0') || !text.bytes().all(|c| c.is_ascii_digit()) {
        return Err(USAGE.into());
    }
    let number = text.parse::<usize>()?;
    if number > max {
        return Err(USAGE.into());
    }
    Ok(number)
}

impl Options {
    fn parse(args: Vec<OsString>) -> Result<Self> {
        let mut options = Self {
            counts: vec![64, 1024],
            size: 4096,
            trials: 1,
            binary: None,
            phases: true,
        };
        let mut args = args.into_iter();
        let mut model_only = false;
        let mut positional = false;
        while let Some(arg) = args.next() {
            if !positional && arg == "--" {
                positional = true;
                continue;
            }
            let flag = arg
                .to_str()
                .filter(|value| !positional && value.starts_with('-'));
            if let Some(flag) = flag {
                let (name, inline) = flag
                    .split_once('=')
                    .map_or((flag, None), |(key, val)| (key, Some(val)));
                match (name, inline) {
                    ("--model-only", None) => model_only = true,
                    ("--no-owner-phases", None) => options.phases = false,
                    ("--objects" | "--object-bytes" | "--trials", _) => {
                        let value = match inline {
                            Some(value) => value.to_owned(),
                            None => args
                                .next()
                                .and_then(|value| value.into_string().ok())
                                .ok_or(USAGE)?,
                        };
                        match name {
                            "--objects" => {
                                let counts = value
                                    .split(',')
                                    .take(5)
                                    .map(|value| decimal(value, MAX_OBJECTS))
                                    .collect::<Result<Vec<_>>>()?;
                                if counts.len() > 4
                                    || counts.iter().collect::<HashSet<_>>().len() != counts.len()
                                {
                                    return Err("expected up to four distinct object counts".into());
                                }
                                options.counts = counts;
                            }
                            "--object-bytes" => {
                                options.size = decimal(&value, 16384)?;
                                if !matches!(options.size, 4096 | 16384) {
                                    return Err("object bytes must be 4096 or 16384".into());
                                }
                            }
                            _ => options.trials = decimal(&value, 5)?,
                        }
                    }
                    _ => return Err(USAGE.into()),
                }
            } else if options.binary.replace(arg.into()).is_some() {
                return Err(USAGE.into());
            }
        }
        if model_only == options.binary.is_some() {
            return Err(USAGE.into());
        }
        let total = options
            .counts
            .iter()
            .map(|&count| count as u64 * options.size as u64)
            .sum::<u64>();
        if options
            .counts
            .iter()
            .any(|&count| count * options.size > 64 << 20)
            || total * options.trials as u64 * 8 > 4u64 << 30
        {
            return Err("each cell is capped at 64 MiB and the matrix at 4 GiB seeded".into());
        }
        Ok(options)
    }
}

struct Corpus {
    ledger: Vec<String>,
    fingerprint: String,
    size: usize,
}

impl Corpus {
    fn new(objects: usize, size: usize) -> Result<Self> {
        let mut fingerprint = Sha256::new();
        let ledger: Vec<String> = (0..objects)
            .map(|i| {
                let hash = Sha256::digest(payload(i, size));
                fingerprint.update(hash);
                format!("{hash:x}")
            })
            .collect();
        if ledger.iter().collect::<HashSet<_>>().len() != objects {
            return Err("fixture digests must all be distinct".into());
        }
        Ok(Self {
            ledger,
            fingerprint: format!("{:x}", fingerprint.finalize()),
            size,
        })
    }
}

fn payload(index: usize, size: usize) -> Vec<u8> {
    let index = index as u32;
    let mut bytes = vec![0; size];
    let (words, _) = bytes.as_chunks_mut::<4>();
    words[0] = index.to_le_bytes();
    let mut state = 0x9e37_79b9u32.wrapping_add(index);
    for word in &mut words[1..] {
        state = state.wrapping_mul(1664525).wrapping_add(1013904223);
        *word = state.to_le_bytes();
    }
    bytes
}

fn emit(output: &mut impl Write, row: &Value) -> Result<()> {
    serde_json::to_writer(&mut *output, row)?;
    writeln!(output)?;
    output.flush()?;
    Ok(())
}

fn model(options: &Options) -> Result<()> {
    let mut output = io::stdout().lock();
    for &count in &options.counts {
        let corpus = Corpus::new(count, options.size)?;
        for profile in PROFILES {
            emit(
                &mut output,
                &json!({
                    "workload": WORKLOAD, "modelOnly": true, "objects": corpus.ledger.len(),
                    "objectBytes": corpus.size, "corpusSha256": corpus.fingerprint,
                    "profile": profile.name(), "sourceWork": profile.source_work(count, corpus.size),
                }),
            )?;
        }
    }
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let args: Vec<_> = env::args_os().skip(1).take(17).collect();
    if args.len() == 17 {
        return Err(USAGE.into());
    }
    if args == ["--help"] {
        println!("{USAGE}");
        return Ok(());
    }
    let options = Options::parse(args)?;
    if options.binary.is_none() {
        return model(&options);
    }
    #[cfg(target_os = "linux")]
    return live::run(options).await;
    #[cfg(not(target_os = "linux"))]
    Err("live owner benchmark requires Linux".into())
}

#[cfg(test)]
#[path = "restart-replay/tests.rs"]
mod tests;
