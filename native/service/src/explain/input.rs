use serde_json::{Deserializer, Value};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, btree_map::Entry},
    fs::File,
    io::Read,
    path::Path,
};

#[path = "json.rs"]
mod json;

const FILE_LIMIT: u64 = 32 << 20;
const RECORD_BYTES: usize = 1 << 20;
pub(super) const RECORD_LIMIT: usize = 32_768;
const INPUT_LIMIT: usize = 100_000;

type Fingerprint = [u8; 32];
type Inputs = BTreeMap<String, Option<Fingerprint>>;

#[derive(PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct Key {
    pub(super) target: Option<String>,
    pub(super) mnemonic: String,
    pub(super) outputs: Vec<String>,
}

pub(super) struct Action {
    pub(super) inputs: Option<Inputs>,
    pub(super) command: Option<Fingerprint>,
    pub(super) env: Option<Fingerprint>,
    pub(super) runner: Option<&'static str>,
    pub(super) hit: Option<bool>,
    pub(super) cacheable: Option<bool>,
}

#[derive(Clone, Copy)]
pub(super) enum Outcome {
    RemoteHit,
    DiskHit,
    LocalExecution,
    RemoteExecution,
    Unknown,
}

impl Outcome {
    pub(super) const LABELS: [&str; 5] = [
        "remote hits",
        "disk hits",
        "local executions",
        "remote executions",
        "unknown outcomes",
    ];

    fn from_log(runner: Option<&str>, cache_hit: Option<&Value>) -> Self {
        match (runner, cache_hit.map(Value::as_bool)) {
            (Some("remote cache hit"), Some(Some(true))) => Self::RemoteHit,
            (Some("disk cache hit"), Some(Some(true))) => Self::DiskHit,
            (Some("remote"), None | Some(Some(false))) => Self::RemoteExecution,
            (
                Some(
                    "local"
                    | "linux-sandbox"
                    | "darwin-sandbox"
                    | "windows-sandbox"
                    | "processwrapper-sandbox"
                    | "worker"
                    | "sandboxed-worker",
                ),
                None | Some(Some(false)),
            ) => Self::LocalExecution,
            _ => Self::Unknown,
        }
    }
}

#[derive(Default)]
pub(super) struct Log {
    pub(super) records: usize,
    pub(super) unkeyed: usize,
    pub(super) noncacheable: usize,
    pub(super) outcomes: [usize; Outcome::LABELS.len()],
    pub(super) actions: BTreeMap<Key, Option<Action>>,
}

#[cfg(target_os = "linux")]
fn open(path: &Path) -> Result<File, String> {
    use rustix::fs::{Mode, OFlags, open};
    open(
        path,
        OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NONBLOCK | OFlags::NOFOLLOW,
        Mode::empty(),
    )
    .map(File::from)
    .map_err(|e| e.to_string())
}

#[cfg(not(target_os = "linux"))]
fn open(path: &Path) -> Result<File, String> {
    if !path
        .symlink_metadata()
        .map_err(|e| e.to_string())?
        .is_file()
    {
        return Err("expected a regular execution log file".into());
    }
    File::open(path).map_err(|e| e.to_string())
}

pub(super) fn read(path: &Path) -> Result<Log, String> {
    let file = open(path)?;
    let metadata = file.metadata().map_err(|e| e.to_string())?;
    if !metadata.is_file() {
        return Err("expected a regular execution log file".into());
    }
    if metadata.len() > FILE_LIMIT {
        return Err("execution log exceeds 32 MiB".into());
    }
    let mut text = String::new();
    file.take(FILE_LIMIT + 1)
        .read_to_string(&mut text)
        .map_err(|e| e.to_string())?;
    if text.len() as u64 > FILE_LIMIT {
        return Err("execution log exceeds 32 MiB".into());
    }
    parse(&text)
}

fn key(row: &Value) -> Option<Key> {
    let mnemonic = row["mnemonic"].as_str().filter(|s| !s.is_empty())?;
    let target = row.get("targetLabel").map_or(Some(None), |value| {
        value
            .as_str()
            .map(|label| (!label.is_empty()).then(|| label.to_owned()))
    })?;
    let mut outputs = row["listedOutputs"]
        .as_array()?
        .iter()
        .map(|value| {
            value
                .as_str()
                .filter(|path| !path.is_empty())
                .map(str::to_owned)
        })
        .collect::<Option<Vec<_>>>()?;
    outputs.sort_unstable();
    if outputs.is_empty() || outputs.windows(2).any(|pair| pair[0] == pair[1]) {
        return None;
    }
    Some(Key {
        target,
        mnemonic: mnemonic.to_owned(),
        outputs,
    })
}

fn command(row: &Value) -> Option<Fingerprint> {
    let args = row["commandArgs"].as_array()?;
    args.iter().all(Value::is_string).then_some(())?;
    Some(Sha256::digest(serde_json::to_vec(args).ok()?).into())
}

fn environment(row: &Value) -> Option<Fingerprint> {
    let mut env = BTreeMap::new();
    for item in row["environmentVariables"].as_array()? {
        let name = item["name"].as_str().filter(|s| !s.is_empty())?;
        let value = item["value"].as_str()?;
        if env.insert(name, value).is_some() {
            return None;
        }
    }
    Some(Sha256::digest(serde_json::to_vec(&env).ok()?).into())
}

fn input_digest(item: &Value) -> Option<Fingerprint> {
    let link = match item.get("symlinkTargetPath") {
        Some(value) => value.as_str()?,
        None => "",
    };
    let Some(digest) = item.get("digest").filter(|value| !value.is_null()) else {
        if link.is_empty() {
            return None;
        }
        return Some(Sha256::digest(serde_json::to_vec(link).ok()?).into());
    };
    let hash = digest["hash"].as_str().filter(|hash| {
        !hash.is_empty() && hash.len() <= 128 && hash.bytes().all(|b| b.is_ascii_hexdigit())
    })?;
    let raw_size = &digest["sizeBytes"];
    let size: u64 = raw_size
        .as_u64()
        .or_else(|| raw_size.as_str()?.parse().ok())?;
    let algorithm = match digest.get("hashFunctionName") {
        Some(value) => value.as_str()?,
        None => "",
    };
    let metadata = (algorithm, hash.to_ascii_lowercase(), size, link);
    Some(Sha256::digest(serde_json::to_vec(&metadata).ok()?).into())
}

fn inputs(rows: &[Value]) -> Option<Inputs> {
    let mut all = BTreeMap::new();
    for item in rows {
        let path = item["path"].as_str().filter(|s| !s.is_empty())?;
        if all.insert(path.to_owned(), input_digest(item)).is_some() {
            return None;
        }
    }
    Some(all)
}

fn runner(row: &Value) -> Option<&'static str> {
    [
        "remote cache hit",
        "disk cache hit",
        "remote",
        "local",
        "linux-sandbox",
        "darwin-sandbox",
        "windows-sandbox",
        "processwrapper-sandbox",
        "worker",
        "sandboxed-worker",
    ]
    .into_iter()
    .find(|name| row["runner"].as_str() == Some(*name))
}

pub(super) fn parse(mut text: &str) -> Result<Log, String> {
    let mut log = Log::default();
    let mut entries = 0;
    loop {
        text = text.trim_start_matches([' ', '\t', '\r', '\n']);
        if text.is_empty() {
            break;
        }
        if log.records == RECORD_LIMIT {
            return Err("execution log exceeds 32768 records".into());
        }
        log.records += 1;
        if !text.starts_with('{') {
            return Err(format!("record {} is not a spawn object", log.records));
        }
        let mut end = text.len().min(RECORD_BYTES);
        while !text.is_char_boundary(end) {
            end -= 1;
        }
        let mut stream = Deserializer::from_str(&text[..end]).into_iter::<Value>();
        let row = stream.next().ok_or("missing JSON object")?.map_err(|err| {
            if err.is_eof() && end < text.len() {
                format!("record {} exceeds 1 MiB", log.records)
            } else {
                format!("invalid JSON at record {}", log.records)
            }
        })?;
        let (record, rest) = text.split_at(stream.byte_offset());
        json::unique(record).map_err(|err| format!("record {}: {err}", log.records))?;
        text = rest;
        let cacheable = row["cacheable"].as_bool();
        let runner = runner(&row);
        let cache_hit = row.get("cacheHit");
        log.outcomes[Outcome::from_log(runner, cache_hit) as usize] += 1;
        log.noncacheable += usize::from(cacheable == Some(false));
        let Some(key) = key(&row) else {
            log.unkeyed += 1;
            continue;
        };
        let action = match log.actions.entry(key) {
            Entry::Occupied(mut prior) => {
                prior.insert(None);
                continue;
            }
            Entry::Vacant(action) => action,
        };
        let paths = row["inputs"].as_array();
        entries += paths.map_or(0, Vec::len);
        if entries > INPUT_LIMIT {
            return Err("execution log exceeds 100000 indexed input entries".into());
        }
        action.insert(Some(Action {
            inputs: paths.and_then(|rows| inputs(rows)),
            command: command(&row),
            env: environment(&row),
            runner,
            hit: cache_hit.and_then(Value::as_bool),
            cacheable,
        }));
    }
    Ok(log)
}
