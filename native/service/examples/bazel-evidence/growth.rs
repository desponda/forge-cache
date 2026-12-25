//! Assertions for captured weighted-growth evidence. The caller owns processes and HTTP.
use crate::evidence::{self, Artifact, Report, Result};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write;
use std::net::{Ipv4Addr, SocketAddrV4};
use std::path::Path;
use std::time::{Duration, Instant};

const OUTPUTS: [&str; 6] = [
    "admin.bundle",
    "admin.sources",
    "isolated.bundle",
    "isolated.sources",
    "shop.bundle",
    "shop.sources",
];
const EDITED: [&str; 2] = ["admin.bundle", "admin.sources"];
const MOVED: [&str; 2] = ["admin.bundle", "isolated.bundle"];
const MOVED_BYTES: u64 = 43 + 24;
const OWNER_OBJECT_CAP: u64 = 65_536;
const OWNER_BLOB_LIMIT: u64 = 16 << 20;
const BODY_LIMIT: usize = 64 * 1024;
const INVENTORY_PAGES: usize = 8;
const REPAIR_TIMEOUT: Duration = Duration::from_secs(15);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(5);
const READ_COUNTERS: [&str; 3] = [
    "forge_cache_bytestream_reads_total{role=\"origin\"}",
    "forge_cache_batch_read_blobs_items_total{outcome=\"hit\"}",
    "forge_cache_batch_read_blobs_verified_bytes_total",
];

#[derive(Clone, Copy)]
pub(crate) enum Phase {
    Cold,
    Warm,
    DegradedWarm,
    DegradedEdit,
    DegradedEditedWarm,
    RestartedWarm,
    ReopenedWarm,
}

impl Phase {
    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Cold => "growth-cold",
            Self::Warm => "growth-warm",
            Self::DegradedWarm => "growth-degraded-warm",
            Self::DegradedEdit => "growth-degraded-edit",
            Self::DegradedEditedWarm => "growth-degraded-edited-warm",
            Self::RestartedWarm => "growth-restarted-warm",
            Self::ReopenedWarm => "growth-reopened-warm",
        }
    }

    /// Verify immediately after the build, before Bazel redirects its output symlink.
    pub(crate) fn verify(self, root: &Path) -> Result<Report> {
        let misses: &[&str] = match self {
            Self::Cold => &OUTPUTS,
            Self::DegradedEdit => &EDITED,
            _ => &[],
        };
        let misses: Vec<_> = misses.iter().map(|name| (*name).to_owned()).collect();
        evidence::verify(root, self.name(), true, &misses)
    }
}

pub(crate) struct Layout {
    owners: [u16; 9],
    router: u16,
}

pub(crate) enum LiveSet {
    Initial,
    Stopped,
    Expanded,
    Degraded,
}

impl Layout {
    /// Owner ports are in committed triple order.
    pub(crate) fn new(owners: [u16; 9], router: u16) -> Result<Self> {
        let ports: BTreeSet<_> = owners.into_iter().chain([router]).collect();
        if ports.len() != 10 || ports.contains(&0) {
            return Err("growth ports must be nonzero and distinct".into());
        }
        Ok(Self { owners, router })
    }

    pub(crate) fn verify_growth(&self, grow_stdout: &str, inspect_stdout: &str) -> Result<()> {
        bound(grow_stdout.len(), "growth summary")?;
        let mut moved = grow_stdout
            .split_whitespace()
            .filter_map(|field| field.strip_prefix("moved_objects="));
        if !moved
            .next()
            .and_then(|count| count.parse::<u64>().ok())
            .is_some_and(|count| count >= MOVED.len() as u64)
            || moved.next().is_some()
        {
            return Err("grow must report at least two moved objects exactly once".into());
        }
        self.verify_placement(inspect_stdout)
    }

    pub(crate) fn verify_live_growth(&self, grow_stdout: &str, inspect_stdout: &str) -> Result<()> {
        let LiveSummary {
            generation,
            scanned,
            moved,
            bytes,
            writes,
            actions,
        } = live_summary(grow_stdout)?;
        if generation != 2 || actions != OUTPUTS.len() as u64 {
            return Err("live growth must publish generation 2 and audit six actions".into());
        }
        // The six fixture outputs include two moved bundles and four
        // stationary outputs. Additional CAS rows need not be Bazel outputs.
        let known_moved = MOVED.len() as u64;
        let stationary = OUTPUTS.len() as u64 - known_moved;
        // Each source union has at most three times the per-owner default
        // quota, even if the owners have different entries after a failure.
        if !(known_moved..=OWNER_OBJECT_CAP).contains(&moved)
            || !(moved + stationary..=6 * OWNER_OBJECT_CAP).contains(&scanned)
        {
            return Err("invalid live growth scanned or moved count".into());
        }
        // The destinations start empty and this fixture performs no writes
        // during growth. Every moved digest requires three owner copies.
        if writes != 3 * moved {
            return Err("live growth must write exactly three copies of every moved object".into());
        }
        let extra = moved - known_moved;
        if !(MOVED_BYTES + extra..=MOVED_BYTES + extra * OWNER_BLOB_LIMIT).contains(&bytes) {
            return Err("invalid live growth logical byte total".into());
        }
        self.verify_placement(inspect_stdout)
    }

    fn verify_placement(&self, inspect_stdout: &str) -> Result<()> {
        bound(inspect_stdout.len(), "cluster inspection")?;
        let mut expected = vec!["generation=2".to_owned()];
        for (i, [a, b, c]) in self.owners.as_chunks::<3>().0.iter().enumerate() {
            let weight = if i == 2 { 2 } else { 1 };
            let buckets = 16_384 * weight;
            expected.push(format!(
                "group={i} ports={a},{b},{c} weight={weight} buckets={buckets}"
            ));
        }
        if inspect_stdout.trim().lines().ne(expected.iter()) {
            return Err(
                "generation 2 layout differs from the expected ordered triples and weights".into(),
            );
        }
        Ok(())
    }

    /// The runner refreshes this active registry at each transition. A missing
    /// address means that process exited or failed startup.
    pub(crate) fn verify_running(
        &self,
        live: LiveSet,
        observed: &BTreeMap<String, Option<SocketAddrV4>>,
    ) -> Result<()> {
        let mut expected = BTreeMap::new();
        if !matches!(live, LiveSet::Stopped) {
            expected.insert("actions".to_owned(), self.router);
            for (i, port) in self.owners.into_iter().enumerate() {
                if (matches!(live, LiveSet::Initial) && i >= 6)
                    || (matches!(live, LiveSet::Degraded) && i == 6)
                {
                    continue;
                }
                expected.insert(format!("owner-{i}"), port);
            }
        }
        if expected.keys().ne(observed.keys()) {
            return Err("wrong active services for the growth phase".into());
        }
        for (name, port) in expected {
            let actual = observed[&name]
                .ok_or_else(|| format!("{name} exited or failed to announce its address"))?;
            let expected = SocketAddrV4::new(Ipv4Addr::LOCALHOST, port);
            if actual != expected {
                return Err(format!("{name} announced {actual}, expected {expected}"));
            }
        }
        Ok(())
    }
}

struct LiveSummary {
    generation: u64,
    scanned: u64,
    moved: u64,
    bytes: u64,
    writes: u64,
    actions: u64,
}

fn live_summary(stdout: &str) -> Result<LiveSummary> {
    const FIELDS: [&str; 6] = [
        "generation",
        "scanned",
        "moved",
        "bytes",
        "writes",
        "actions",
    ];
    bound(stdout.len(), "live growth summary")?;
    let line = stdout.trim();
    if line.lines().count() != 1 {
        return Err("expected one live growth summary line".into());
    }
    let mut counts = [None; FIELDS.len()];
    for field in line.split_ascii_whitespace() {
        let (key, value) = field
            .split_once('=')
            .ok_or("malformed live growth summary field")?;
        let slot = FIELDS
            .iter()
            .position(|&name| name == key)
            .ok_or_else(|| format!("unknown live growth field {key}"))?;
        let value = value
            .parse::<u64>()
            .ok()
            .filter(|_| value.bytes().all(|byte| byte.is_ascii_digit()))
            .ok_or_else(|| format!("invalid live growth count {key}"))?;
        if counts[slot].replace(value).is_some() {
            return Err(format!("duplicate live growth field {key}"));
        }
    }
    match counts {
        [
            Some(generation),
            Some(scanned),
            Some(moved),
            Some(bytes),
            Some(writes),
            Some(actions),
        ] => Ok(LiveSummary {
            generation,
            scanned,
            moved,
            bytes,
            writes,
            actions,
        }),
        _ => Err("missing live growth summary field".into()),
    }
}

pub(crate) struct OwnerReads<'a> {
    pub(crate) port: u16,
    pub(crate) before: &'a str,
    pub(crate) after: &'a str,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct ReplayReads {
    pub(crate) origins: u128,
    pub(crate) batch_hits: u128,
    pub(crate) batch_bytes: u128,
}

fn read_deltas(layout: &Layout, owners: [OwnerReads<'_>; 2]) -> Result<[u128; 3]> {
    let observed: BTreeSet<_> = owners.iter().map(|owner| owner.port).collect();
    if observed
        .into_iter()
        .ne(BTreeSet::from([layout.owners[7], layout.owners[8]]))
    {
        return Err("expected scrapes from the two surviving incoming owners".into());
    }
    let mut counts = [0; 3];
    for owner in owners {
        let before = read_counters(owner.before)?;
        let after = read_counters(owner.after)?;
        for (i, (start, end)) in before.into_iter().zip(after).enumerate() {
            let delta = end.checked_sub(start).ok_or_else(|| {
                format!(
                    "read counters regressed on port {}: {}",
                    owner.port, READ_COUNTERS[i]
                )
            })?;
            counts[i] += u128::from(delta);
        }
    }
    Ok(counts)
}

// No other reads or repairs are running during this single direct probe.
pub(crate) fn verify_continuity_read(layout: &Layout, owners: [OwnerReads<'_>; 2]) -> Result<()> {
    let delta = read_deltas(layout, owners)?;
    if delta != [1, 0, 0] {
        return Err(format!(
            "expected one ByteStream read on the new triple, got {delta:?}"
        ));
    }
    Ok(())
}

pub(crate) fn moved_outputs(cold: &Report) -> Result<[&Artifact; 2]> {
    Ok([artifact(cold, MOVED[0])?, artifact(cold, MOVED[1])?])
}

pub(crate) fn verify_replay_reads(
    layout: &Layout,
    cold: &Report,
    owners: [OwnerReads<'_>; 2],
) -> Result<ReplayReads> {
    let [origins, batch_hits, batch_bytes] = read_deltas(layout, owners)?;
    // Action validation reads both moved outputs first. Further attempts or
    // batch hits with verified bytes must support both downloads.
    let mut sizes = [
        artifact(cold, MOVED[0])?.bytes as u128,
        artifact(cold, MOVED[1])?.bytes as u128,
    ];
    sizes.sort_unstable();
    let moved = MOVED.len() as u128;
    let minimum_batch = (2 * moved).saturating_sub(origins);
    let needed: u128 = sizes.iter().take(minimum_batch as usize).sum();
    if origins < moved || batch_hits < minimum_batch || batch_bytes < needed {
        return Err(format!(
            "growth-degraded-warm: {origins} ByteStream origins, {batch_hits} batch hits, {batch_bytes} verified batch bytes"
        ));
    }
    Ok(ReplayReads {
        origins,
        batch_hits,
        batch_bytes,
    })
}

fn read_counters(body: &str) -> Result<[u64; 3]> {
    bound(body.len(), "owner metrics")?;
    let mut values = [0; 3];
    for (counter, slot) in READ_COUNTERS.into_iter().zip(&mut values) {
        let mut samples = body
            .lines()
            .filter_map(|line| line.strip_prefix(counter)?.strip_prefix(' '));
        *slot = samples
            .next()
            .filter(|sample| sample.bytes().all(|byte| byte.is_ascii_digit()))
            .and_then(|sample| sample.parse().ok())
            .ok_or_else(|| format!("missing or invalid {counter}"))?;
        if samples.next().is_some() {
            return Err(format!("duplicate {counter}"));
        }
    }
    Ok(values)
}

fn artifact<'a>(report: &'a Report, name: &str) -> Result<&'a Artifact> {
    report
        .artifacts
        .get(name)
        .ok_or_else(|| format!("verified evidence is missing {name}"))
}

#[derive(Clone, Copy)]
pub(crate) struct EditedOutputs<'a>(pub(crate) [&'a Artifact; 2]);

/// Use the cold and degraded-edit reports returned by Phase::verify.
pub(crate) fn edited_outputs<'a>(cold: &Report, edited: &'a Report) -> Result<EditedOutputs<'a>> {
    let seeded = OUTPUTS
        .into_iter()
        .map(|name| artifact(cold, name).map(|a| a.sha256.as_str()))
        .collect::<Result<BTreeSet<_>>>()?;
    let [bundle, sources] = [artifact(edited, EDITED[0])?, artifact(edited, EDITED[1])?];
    if bundle.sha256 == sources.sha256
        || [bundle, sources]
            .into_iter()
            .any(|a| seeded.contains(a.sha256.as_str()))
    {
        return Err("edited outputs must be new CAS entries".into());
    }
    Ok(EditedOutputs([bundle, sources]))
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum InventoryProgress {
    NextPage,
    Retry,
    Ready,
}

pub(crate) struct RepairInventory<'a> {
    outputs: EditedOutputs<'a>,
    deadline: Instant,
    snapshot: Option<String>,
    cas: BTreeMap<String, u64>,
    cursors: BTreeSet<String>,
    cursor: Option<String>,
    pages: usize,
    missing: Vec<&'static str>,
}

impl<'a> RepairInventory<'a> {
    pub(crate) fn new(outputs: EditedOutputs<'a>, started: Instant) -> Self {
        Self {
            outputs,
            deadline: started + REPAIR_TIMEOUT,
            snapshot: None,
            cas: BTreeMap::new(),
            cursors: BTreeSet::new(),
            cursor: None,
            pages: 0,
            missing: EDITED.to_vec(),
        }
    }

    /// Use the returned path and timeout for a direct request to the
    /// restarted owner. On Retry, start again after a short delay.
    pub(crate) fn request(&self, now: Instant) -> Result<(String, Duration)> {
        if self.missing.is_empty() {
            return Err("repair inventory is already complete".into());
        }
        let remaining = self
            .deadline
            .checked_duration_since(now)
            .filter(|remaining| !remaining.is_zero())
            .ok_or_else(|| {
                format!(
                    "repair inventory deadline: missing edited outputs {:?}",
                    self.missing
                )
            })?;
        Ok((
            inventory_path(self.cursor.as_deref()),
            remaining.min(REQUEST_TIMEOUT),
        ))
    }

    pub(crate) fn observe(
        &mut self,
        requested_path: &str,
        status: u16,
        body: &[u8],
        now: Instant,
    ) -> Result<InventoryProgress> {
        if self.request(now)?.0 != requested_path {
            return Err("inventory response does not match the requested page".into());
        }
        bound(body.len(), "inventory response")?;
        if status == 503 || (status == 410 && self.cursor.is_some()) {
            return Ok(self.retry());
        }
        if status != 200 {
            return Err(format!("inventory {requested_path} returned HTTP {status}"));
        }
        let page: Value =
            serde_json::from_slice(body).map_err(|e| format!("inventory JSON: {e}"))?;
        let snapshot = page["snapshot"]
            .as_str()
            .ok_or("inventory snapshot is missing or invalid")?;
        match &self.snapshot {
            None => self.snapshot = Some(snapshot.into()),
            Some(current) if current == snapshot => {}
            _ => return Err("inventory snapshot changed".into()),
        }
        for item in page["items"]
            .as_array()
            .ok_or("inventory items must be an array")?
        {
            if item["kind"]
                .as_str()
                .ok_or("inventory item kind is missing or invalid")?
                != "cas"
            {
                continue;
            }
            let hash = item["hash"]
                .as_str()
                .ok_or("inventory CAS digest is missing or invalid")?;
            let size = item["sizeBytes"]
                .as_u64()
                .ok_or("inventory CAS size is missing or invalid")?;
            if self.cas.insert(hash.into(), size).is_some() {
                return Err(format!("duplicate inventory digest {hash}"));
            }
        }
        self.pages += 1;
        match page.get("nextCursor") {
            Some(Value::Null) => {}
            Some(Value::String(cursor))
                if !cursor.is_empty() && self.cursors.insert(cursor.clone()) =>
            {
                if self.pages == INVENTORY_PAGES {
                    return Err("inventory exceeded eight pages".into());
                }
                self.cursor = Some(cursor.clone());
                return Ok(InventoryProgress::NextPage);
            }
            _ => return Err("invalid inventory cursor".into()),
        }
        self.missing.clear();
        for (name, artifact) in EDITED.into_iter().zip(self.outputs.0) {
            match self.cas.get(&artifact.sha256) {
                None => self.missing.push(name),
                Some(&size) if size == artifact.bytes as u64 => {}
                Some(size) => {
                    return Err(format!(
                        "repair inventory {name}: wrong size {size}, expected {}",
                        artifact.bytes
                    ));
                }
            }
        }
        if self.missing.is_empty() {
            Ok(InventoryProgress::Ready)
        } else {
            Ok(self.retry())
        }
    }

    fn retry(&mut self) -> InventoryProgress {
        self.snapshot = None;
        self.cas.clear();
        self.cursors.clear();
        self.cursor = None;
        self.pages = 0;
        InventoryProgress::Retry
    }
}

fn inventory_path(cursor: Option<&str>) -> String {
    let mut path = "/api/inventory".to_owned();
    if let Some(cursor) = cursor {
        path.push_str("?cursor=");
        for byte in cursor.bytes() {
            match byte {
                b' ' => path.push('+'),
                b'-' | b'.' | b'_' | b'~' => path.push(char::from(byte)),
                byte if byte.is_ascii_alphanumeric() => path.push(char::from(byte)),
                byte => write!(path, "%{byte:02X}").expect("String writes are infallible"),
            }
        }
    }
    path
}

fn bound(bytes: usize, input: &str) -> Result<()> {
    if bytes > BODY_LIMIT {
        return Err(format!("{input} exceeds 64 KiB"));
    }
    Ok(())
}

#[cfg(all(test, unix))]
#[path = "growth_tests.rs"]
mod tests;
