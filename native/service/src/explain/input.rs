use serde_json::{Deserializer, Value};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, btree_map::Entry},
    fs::File,
    io::Read,
    path::Path,
};

use crate::json_fields;

const FILE_LIMIT: u64 = 32 << 20;
const RECORD_BYTES: usize = 1 << 20;
pub(super) const RECORD_LIMIT: usize = 32_768;
const INPUT_LIMIT: usize = 100_000;

type Fingerprint = [u8; 32];
type Inputs = BTreeMap<String, Option<Fingerprint>>;

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct Key {
    pub(super) target: Option<String>,
    pub(super) mnemonic: String,
    pub(super) outputs: Vec<String>,
}

#[derive(PartialEq, Eq)]
pub(super) struct CasDigest<'a> {
    pub(super) hash: &'a str,
    pub(super) size: u64,
}

pub(super) fn sha256(hash: &str) -> bool {
    hash.len() == 64 && hash.bytes().all(|c| matches!(c, b'0'..=b'9' | b'a'..=b'f'))
}

fn cas_digest(row: &Value) -> Option<CasDigest<'_>> {
    if row
        .get("symlinkTargetPath")
        .is_some_and(|target| target != "")
    {
        return None;
    }
    file_digest(row.get("digest")?)
}

fn file_digest(digest: &Value) -> Option<CasDigest<'_>> {
    let hash = digest["hash"].as_str().filter(|hash| sha256(hash))?;
    let size = digest["sizeBytes"].as_u64().or_else(|| {
        let raw = digest["sizeBytes"].as_str()?;
        raw.parse::<u64>()
            .ok()
            .filter(|size| size.to_string() == raw)
    })?;
    (size <= i64::MAX as u64 && digest["hashFunctionName"] == "SHA-256")
        .then_some(CasDigest { hash, size })
}

pub(super) fn decimal(raw: &str) -> Option<u64> {
    if !raw.bytes().all(|byte| byte.is_ascii_digit()) || (raw.len() > 1 && raw.starts_with('0')) {
        return None;
    }
    raw.parse().ok()
}

#[derive(PartialEq, Eq)]
pub(super) struct ActionDigest {
    hash: String,
    size: u64,
}

// At most one fixed-length hash per record, bounded by the scanner's record cap.
#[derive(Default)]
pub(super) struct DigestClaims(BTreeMap<String, bool>);

impl DigestClaims {
    pub(super) fn observe(&mut self, row: &Value) -> Option<ActionDigest> {
        let raw = &row["digest"];
        let spelling = raw["hash"]
            .as_str()
            .filter(|hash| hash.len() == 64 && hash.bytes().all(|byte| byte.is_ascii_hexdigit()))?;
        let hash = spelling.to_ascii_lowercase();
        let canonical = hash == spelling;
        // Even a row that cannot supply an identity can make a hash ambiguous.
        self.0
            .entry(hash)
            .and_modify(|repeated| *repeated = true)
            .or_default();
        if !canonical || raw["hashFunctionName"] != "SHA256" {
            return None;
        }
        let size = raw["sizeBytes"]
            .as_str()
            .and_then(decimal)
            .filter(|&size| size > 0 && size <= i64::MAX as u64)?;
        Some(ActionDigest {
            hash: spelling.to_owned(),
            size,
        })
    }

    pub(super) fn identity<'a>(&self, action: &'a Action) -> Option<(&'a str, u64)> {
        let digest = action.digest.as_ref()?;
        self.is_unique(digest)
            .then_some((&digest.hash, digest.size))
    }

    pub(super) fn is_unique(&self, digest: &ActionDigest) -> bool {
        self.0.get(&digest.hash) == Some(&false)
    }
}

pub(super) enum Selection<'a> {
    All,
    Output(CasDigest<'a>),
    Prior(&'a SelectedOutput),
}

pub(super) struct SelectedOutput {
    pub(super) key: Key,
    pub(super) path: String,
}

pub(super) struct Action {
    pub(super) digest: Option<ActionDigest>,
    pub(super) inputs: Option<Inputs>,
    pub(super) cas_inputs: BTreeMap<String, (String, u64)>,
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

    pub(super) fn from_log(runner: Option<&str>, cache_hit: Option<&Value>) -> Self {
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
    pub(super) digest_claims: DigestClaims,
    pub(super) selected: Option<SelectedOutput>,
    pub(super) prior_output: Option<(String, u64)>,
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

pub(super) fn read(path: &Path, selection: Selection<'_>) -> Result<Log, String> {
    parse_selected(&read_text(path)?, selection)
}

pub(super) fn read_text(path: &Path) -> Result<String, String> {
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
    Ok(text)
}

pub(super) fn key(row: &Value) -> Option<Key> {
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

// Preserve the separate typed fields in the serialized identity. In particular,
// a link target or tool flag cannot alias the digest or path of another input.
type TimingInput<'a> = (bool, &'a str, Option<(&'a str, u64)>);

fn timing_inputs(rows: &[Value]) -> Option<BTreeMap<&str, TimingInput<'_>>> {
    let mut inputs = BTreeMap::new();
    for row in rows {
        let path = row["path"].as_str().filter(|path| !path.is_empty())?;
        let tool = row.get("isTool").map_or(Some(false), Value::as_bool)?;
        let link = row
            .get("symlinkTargetPath")
            .map_or(Some(""), Value::as_str)?;
        let digest = match row.get("digest").filter(|value| !value.is_null()) {
            Some(raw) => {
                let digest = file_digest(raw)?;
                Some((digest.hash, digest.size))
            }
            None if !link.is_empty() => None,
            None => return None,
        };
        if inputs.insert(path, (tool, link, digest)).is_some() {
            return None;
        }
    }
    Some(inputs)
}

// Corroborate the logged action digest with fields shared by both spawn records.
pub(super) fn timing_identity(row: &Value) -> Option<Fingerprint> {
    let executable = row["commandArgs"].as_array()?.first()?.as_str()?;
    if executable.is_empty() {
        return None;
    }
    let args = command(row)?;
    let env = environment(row)?;
    let inputs = timing_inputs(row["inputs"].as_array()?)?;
    let properties = match row.get("platform") {
        None => &[][..],
        Some(platform) => match platform.as_object()?.get("properties") {
            Some(properties) => properties.as_array()?.as_slice(),
            None => &[][..],
        },
    };
    let mut platform = properties
        .iter()
        .map(|item| Some((item["name"].as_str()?, item["value"].as_str()?)))
        .collect::<Option<Vec<_>>>()?;
    platform.sort_unstable();
    let timeout = row.get("timeoutMillis").map_or(Some("0"), Value::as_str)?;
    let timeout = timeout
        .parse::<i64>()
        .ok()
        .filter(|n| *n >= 0 && n.to_string() == timeout)?;
    let evidence = serde_json::to_vec(&(args, env, inputs, platform, timeout)).ok()?;
    Some(Sha256::digest(evidence).into())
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

#[cfg(test)]
pub(super) fn parse(text: &str) -> Result<Log, String> {
    parse_selected(text, Selection::All)
}

pub(super) fn scan(
    mut text: &str,
    mut visit: impl FnMut(Value) -> Result<(), String>,
) -> Result<usize, String> {
    let mut records = 0;
    loop {
        text = text.trim_start_matches([' ', '\t', '\r', '\n']);
        if text.is_empty() {
            break;
        }
        if records == RECORD_LIMIT {
            return Err("execution log exceeds 32768 records".into());
        }
        records += 1;
        if !text.starts_with('{') {
            return Err(format!("record {records} is not a spawn object"));
        }
        let mut end = text.len().min(RECORD_BYTES);
        while !text.is_char_boundary(end) {
            end -= 1;
        }
        let mut stream = Deserializer::from_str(&text[..end]).into_iter::<Value>();
        let row = stream.next().ok_or("missing JSON object")?.map_err(|err| {
            if err.is_eof() && end < text.len() {
                format!("record {records} exceeds 1 MiB")
            } else {
                format!("invalid JSON at record {records}")
            }
        })?;
        let (record, rest) = text.split_at(stream.byte_offset());
        json_fields::unique(record).map_err(|err| format!("record {records}: {err}"))?;
        text = rest;
        visit(row)?;
    }
    Ok(records)
}

pub(super) fn parse_selected(text: &str, selection: Selection<'_>) -> Result<Log, String> {
    let mut log = Log::default();
    let mut entries = 0;
    log.records = scan(text, |row| {
        let cacheable = row["cacheable"].as_bool();
        let runner = runner(&row);
        let cache_hit = row.get("cacheHit");
        log.outcomes[Outcome::from_log(runner, cache_hit) as usize] += 1;
        log.noncacheable += usize::from(cacheable == Some(false));
        // Any row can make the selected producer's hash ambiguous, including
        // unkeyed records and rows before the selected output.
        let digest = log.digest_claims.observe(&row);
        let key = key(&row);
        let selected = match &selection {
            Selection::All => false,
            Selection::Prior(expected) => {
                let matches = key.as_ref() == Some(&expected.key);
                if matches {
                    let mut outputs = row["actualOutputs"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .filter(|output| output["path"] == expected.path.as_str());
                    if let Some(output) = outputs.next() {
                        if outputs.next().is_some() {
                            return Err("ambiguous matching output path in before log".into());
                        }
                        log.prior_output =
                            cas_digest(output).map(|digest| (digest.hash.to_owned(), digest.size));
                    }
                }
                matches
            }
            Selection::Output(expected) => {
                let outputs = row["actualOutputs"].as_array().into_iter().flatten();
                let mut matches = outputs
                    .clone()
                    .filter(|output| cas_digest(output).as_ref() == Some(expected));
                if let Some(output) = matches.next() {
                    let path = output["path"]
                        .as_str()
                        .filter(|path| !path.is_empty())
                        .ok_or("output digest has no recorded path")?;
                    if log.selected.is_some()
                        || matches.next().is_some()
                        || outputs
                            .filter(|output| output["path"] == path)
                            .take(2)
                            .count()
                            != 1
                    {
                        return Err("ambiguous output digest in after log".into());
                    }
                    log.selected = Some(SelectedOutput {
                        key: key
                            .clone()
                            .ok_or("output producer has no action identity")?,
                        path: path.to_owned(),
                    });
                    true
                } else {
                    false
                }
            }
        };
        let Some(key) = key else {
            log.unkeyed += 1;
            return Ok(());
        };
        let action = match log.actions.entry(key) {
            Entry::Occupied(mut prior) => {
                prior.insert(None);
                return Ok(());
            }
            Entry::Vacant(action) => action,
        };
        let paths = row["inputs"].as_array();
        entries += paths.map_or(0, Vec::len);
        if entries > INPUT_LIMIT {
            return Err("execution log exceeds 100000 indexed input entries".into());
        }
        action.insert(Some(Action {
            digest: if selected || matches!(selection, Selection::All) {
                digest
            } else {
                None
            },
            inputs: paths.and_then(|rows| inputs(rows)),
            cas_inputs: if selected {
                paths
                    .into_iter()
                    .flatten()
                    .filter_map(|item| {
                        let path = item["path"].as_str()?;
                        let digest = cas_digest(item)?;
                        Some((path.to_owned(), (digest.hash.to_owned(), digest.size)))
                    })
                    .collect()
            } else {
                BTreeMap::new()
            },
            command: command(&row),
            env: environment(&row),
            runner,
            hit: cache_hit.and_then(Value::as_bool),
            cacheable,
        }));
        Ok(())
    })?;
    Ok(log)
}
