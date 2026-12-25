use crate::{
    Result,
    rpc::{Blob, Client},
    support::{Service, TestRoot},
};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    env,
    ffi::OsString,
    fs,
    io::{self, Write},
    net::SocketAddrV4,
    os::unix::process::ExitStatusExt,
    path::PathBuf,
    process::Command,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{
    signal::unix::{SignalKind, signal},
    task::spawn_blocking,
    time::{sleep, timeout_at},
};

#[path = "observation.rs"]
mod observation;
#[path = "process.rs"]
mod process;
#[path = "shake.rs"]
mod shake;

use observation::{Readers, Window};
use process::PageChild;

const USAGE: &str = "usage: reconcile-replay FORGE_SERVICE [SEED_KEYS (64–384)]";
const OWNERS: usize = 3;
const MASKS: [u8; 7] = [1, 2, 4, 3, 5, 6, ALL_COPIES];
const ALL_COPIES: u8 = 0b111;
const SIZES: [usize; 3] = [4096, 16384, 65536];
const LATE_PER_SIDE: usize = 4;
const PAGE_ROWS: usize = 32;
const BASELINE_MS: u64 = 750;
const RUN: Duration = Duration::from_secs(60);
const CHILD: Duration = Duration::from_secs(10);
const EXIT: Duration = Duration::from_secs(3);
const WIRE_BATCH: usize = 8;

#[derive(Clone, Copy)]
struct Clock(Instant);

impl Clock {
    fn now(self) -> f64 {
        self.0.elapsed().as_secs_f64() * 1e3
    }

    fn deadline(self) -> Instant {
        self.0 + RUN
    }

    fn remaining(self) -> Duration {
        self.deadline().saturating_duration_since(Instant::now())
    }
}

fn require(condition: bool, reason: &str) -> Result<()> {
    if condition {
        Ok(())
    } else {
        Err(reason.to_owned().into())
    }
}

fn options(args: &[OsString]) -> Result<(PathBuf, usize)> {
    let [binary, rest @ ..] = args else {
        return Err(USAGE.into());
    };
    require(!binary.is_empty() && rest.len() <= 1, USAGE)?;
    let count = if let Some(raw) = rest.first() {
        let raw = raw.to_str().ok_or(USAGE)?;
        require(
            !raw.is_empty() && raw.bytes().all(|byte| byte.is_ascii_digit()),
            USAGE,
        )?;
        raw.parse::<usize>()?
    } else {
        192
    };
    require((64..=384).contains(&count), USAGE)?;
    Ok((binary.into(), count))
}

struct Entry {
    blob: Arc<Blob>,
    mask: u8,
}

impl Entry {
    fn new(label: &str, index: usize, size: usize, mask: u8) -> Self {
        let mut data = vec![0; size];
        shake::shake256(
            format!("forge-reconcile-load-v1/{label}/{index}").as_bytes(),
            &mut data,
        );
        Self {
            blob: Arc::new(Blob::new(data)),
            mask,
        }
    }

    fn key(&self) -> &str {
        &self.blob.digest.hash
    }

    fn missing(&self) -> usize {
        OWNERS - self.mask.count_ones() as usize
    }

    fn present(&self, owner: usize) -> bool {
        self.mask & (1 << owner) != 0
    }
}

type Ledger = BTreeMap<String, Entry>;

fn choose_inserts(boundary: &str) -> Result<(Vec<Entry>, Vec<Entry>)> {
    let mut behind = Vec::new();
    let mut ahead = Vec::new();
    for index in 0..256 {
        let entry = Entry::new(
            "late",
            index,
            SIZES[index % SIZES.len()],
            MASKS[index % (MASKS.len() - 1)],
        );
        require(
            entry.key() != boundary,
            "late fixture digest equals boundary",
        )?;
        let selected = if entry.key() < boundary {
            &mut behind
        } else {
            &mut ahead
        };
        if selected.len() < LATE_PER_SIDE {
            selected.push(entry);
        }
        if behind.len() == LATE_PER_SIDE && ahead.len() == LATE_PER_SIDE {
            return Ok((behind, ahead));
        }
    }
    Err("could not select fixtures on both sides of the first page".into())
}

struct Node {
    address: SocketAddrV4,
    inventory: Option<SocketAddrV4>,
    cas: Client,
}

impl Node {
    fn port(&self) -> u16 {
        self.address.port()
    }
}

struct Harness {
    binary: PathBuf,
    root: Arc<TestRoot>,
    clock: Clock,
    action: PathBuf,
    nodes: [Option<Service>; OWNERS + 1],
    page: Option<PageChild>,
    cleanup_errors: Vec<String>,
}

impl Harness {
    fn command(&self) -> Command {
        let mut command = Command::new(&self.binary);
        command
            .env_clear()
            .env("FORGE_MAX_BYTES", "16777216")
            .env("FORGE_MAX_OBJECTS", "1024");
        if let Some(path) = env::var_os("PATH") {
            command.env("PATH", path);
        }
        command
    }

    async fn serve(&mut self, slot: usize, peers: Option<&str>) -> Result<Node> {
        let mut command = self.command();
        if let Some(peers) = peers {
            command.arg("cluster").arg(&self.action).args(["0", peers]);
        } else {
            let dir = self.root.store(&format!("owner-{slot}"))?.canonicalize()?;
            command
                .arg(dir)
                .arg("0")
                .env("FORGE_PREFILL_SOURCE", "1")
                .env("FORGE_INVENTORY_PORT", "0");
        }
        let ready = self.clock.remaining().min(CHILD);
        require(!ready.is_zero(), "reconcile run exceeded its time budget")?;
        // The readiness wait uses the run budget. Store the live handle
        // without that deadline so a later SIGKILL still gets a reap window.
        let service = match self.root.start(command, ready) {
            Ok(service) => self.nodes[slot].insert(service),
            Err(mut error) => {
                if let Some(cleanup) = error.cleanup_error.take() {
                    self.cleanup_errors
                        .push(format!("node {slot} startup: {cleanup}"));
                }
                return Err(error.into());
            }
        };
        require(
            !self.clock.remaining().is_zero(),
            "reconcile run exceeded its time budget",
        )?;
        require(
            service.ready.inventory.is_some() == peers.is_none(),
            "unexpected inventory listener",
        )?;
        let address = service.ready.address;
        let inventory = service.ready.inventory;
        let cas = Client::connect(service).await?;
        Ok(Node {
            address,
            inventory,
            cas,
        })
    }

    async fn reconcile(&mut self, cursor: &str) -> Result<(Window, Vec<u8>)> {
        let mut command = self.command();
        command
            .arg("reconcile")
            .arg(&self.action)
            .args(["1", "0", &PAGE_ROWS.to_string(), cursor]);
        let issued = self.clock.now();
        let budget = self.clock.remaining().min(CHILD);
        require(!budget.is_zero(), "reconcile page timed out")?;
        require(self.page.is_none(), "reconcile command still tracked")?;
        let page = self
            .page
            .insert(PageChild::start(command, Arc::clone(&self.root))?);
        let output = tokio::time::timeout(budget, page.output())
            .await
            .map_err(|_| "reconcile page timed out")??;
        drop(self.page.take());
        let ended = self.clock.now();
        if !output.status.success() {
            return Err(format!(
                "reconcile exited {}: {}",
                output.status,
                String::from_utf8_lossy(&output.stderr)
            )
            .into());
        }
        Ok((Window { issued, ended }, output.stdout))
    }

    async fn cleanup(&mut self) -> Result<()> {
        let deadline = Instant::now() + EXIT;
        let mut reapers = Vec::new();
        for (slot, service) in self.nodes.iter_mut().enumerate() {
            if let Some(mut service) = service.take() {
                reapers.push((
                    slot,
                    spawn_blocking(move || {
                        let exit =
                            service.crash(deadline.saturating_duration_since(Instant::now()))?;
                        require(
                            exit.status.signal() == Some(9),
                            &format!("expected SIGKILL, got {}: {}", exit.status, exit.stderr),
                        )
                    }),
                ));
            }
        }
        if let Some(mut page) = self.page.take()
            && let Err(error) = page.stop(deadline).await
        {
            self.cleanup_errors.push(format!("reconcile page: {error}"));
        }
        for (slot, reaper) in reapers {
            match reaper.await {
                Ok(Ok(())) => {}
                Ok(Err(error)) => self.cleanup_errors.push(format!("node {slot}: {error}")),
                Err(error) => self
                    .cleanup_errors
                    .push(format!("node {slot} reaper: {error}")),
            }
        }
        if self.cleanup_errors.is_empty() {
            Ok(())
        } else {
            Err(self.cleanup_errors.join("\n").into())
        }
    }
}

async fn put(owners: &[Node; OWNERS], ledger: &mut Ledger, entries: Vec<Entry>) -> Result<()> {
    let mut keys = BTreeSet::new();
    require(
        entries
            .iter()
            .all(|entry| keys.insert(entry.key()) && !ledger.contains_key(entry.key())),
        "duplicate or repeated fixture digest",
    )?;
    for (slot, owner) in owners.iter().enumerate() {
        let rows: Vec<_> = entries
            .iter()
            .filter(|entry| entry.present(slot))
            .map(|entry| entry.blob.as_ref())
            .collect();
        for batch in rows.chunks(WIRE_BATCH) {
            owner.cas.put(batch).await?;
        }
    }
    ledger.extend(
        entries
            .into_iter()
            .map(|entry| (entry.key().to_owned(), entry)),
    );
    Ok(())
}

async fn inventory(
    owners: &[Node; OWNERS],
    ledger: &Ledger,
    clock: Clock,
) -> Result<[usize; OWNERS]> {
    let read = |slot: usize| {
        observation::inventory(
            owners[slot].inventory.expect("checked dashboard"),
            ledger.values().filter(move |entry| entry.present(slot)),
            clock,
        )
    };
    let (a, b, c) = tokio::try_join!(read(0), read(1), read(2))?;
    Ok([a, b, c])
}

async fn final_bytes(owners: &[Node; OWNERS], ledger: &Ledger) -> Result<[usize; OWNERS]> {
    let expected: Vec<_> = ledger.values().map(|entry| entry.blob.as_ref()).collect();
    let read = |slot: usize| {
        let expected = &expected;
        async move {
            for batch in expected.chunks(WIRE_BATCH) {
                owners[slot].cas.read(batch, &[]).await?;
            }
            Ok::<_, Box<dyn std::error::Error + Send + Sync>>(expected.len())
        }
    };
    let (a, b, c) = tokio::try_join!(read(0), read(1), read(2))?;
    Ok([a, b, c])
}

#[derive(Debug, PartialEq, Eq)]
struct Counters {
    counts: [usize; 4],
    next: String,
}

fn parse(output: &[u8]) -> Result<Counters> {
    let mut fields = std::str::from_utf8(output)?.trim_end().split(' ');
    let mut counts = [0; 4];
    for (count, prefix) in
        counts
            .iter_mut()
            .zip(["scanned=", "verified=", "repaired=", "logical_bytes="])
    {
        let digits = fields
            .next()
            .and_then(|field| field.strip_prefix(prefix))
            .ok_or("missing reconcile counter")?;
        require(
            !digits.is_empty() && digits.bytes().all(|byte| byte.is_ascii_digit()),
            "invalid reconcile counter",
        )?;
        *count = digits.parse()?;
    }
    let next = fields
        .next()
        .and_then(|field| field.strip_prefix("next_cursor="))
        .ok_or("missing reconcile cursor")?;
    require(
        !next.is_empty()
            && next.len() <= 200
            && !next.contains(char::is_whitespace)
            && fields.next().is_none(),
        "malformed reconcile continuation",
    )?;
    Ok(Counters {
        counts,
        next: next.to_owned(),
    })
}

struct Plan {
    keys: Vec<String>,
    expected: [usize; 4],
    restored: usize,
    done: bool,
}

impl Plan {
    fn from(ledger: &Ledger, boundary: Option<&str>) -> Result<Self> {
        let mut remaining = ledger
            .values()
            .filter(|row| boundary.is_none_or(|key| row.key() > key));
        let page: Vec<_> = remaining.by_ref().take(PAGE_ROWS).collect();
        require(!page.is_empty(), "unexpected empty reconcile page")?;
        Ok(Self {
            keys: page.iter().map(|row| row.key().to_owned()).collect(),
            expected: [
                page.len(),
                page.len(),
                page.iter().map(|row| row.missing()).sum(),
                page.iter().map(|row| row.blob.bytes.len()).sum(),
            ],
            restored: page
                .iter()
                .map(|row| row.missing() * row.blob.bytes.len())
                .sum(),
            done: remaining.next().is_none(),
        })
    }

    fn accept(&self, counters: &Counters, ledger: &mut Ledger) -> Result<()> {
        require(
            counters.counts == self.expected,
            &format!(
                "wrong reconcile counters: expected {:?}, got {:?}",
                self.expected, counters.counts
            ),
        )?;
        require(
            (counters.next == "done") == self.done,
            "incorrect sweep terminal cursor",
        )?;
        for key in &self.keys {
            ledger.get_mut(key).expect("key in planned page").mask = ALL_COPIES;
        }
        Ok(())
    }
}

fn page_row(window: Window, counters: &Counters, plan: &Plan) -> Value {
    json!({"issuedMs": window.issued, "endedMs": window.ended,
        "scanned": counters.counts[0], "verified": counters.counts[1],
        "repaired": counters.counts[2], "logicalBytes": counters.counts[3], "restoredBytes": plan.restored,
        "done": counters.next == "done", "first": plan.keys[0], "last": plan.keys.last()})
}

async fn sweep(
    harness: &mut Harness,
    owners: &[Node; OWNERS],
    ledger: &mut Ledger,
    report: &mut Value,
    first: bool,
) -> Result<(usize, usize)> {
    let passes = report["passes"].as_array_mut().expect("pass list");
    let index = passes.len();
    passes.push(json!({"name": if first { "first" } else { "second" }, "startedMs": harness.clock.now(), "pages": []}));
    let mut cursor = "start".to_owned();
    let mut seen = BTreeSet::new();
    let mut boundary = None;
    let mut repaired = 0;
    let mut ahead_debt = 0;
    loop {
        require(
            seen.len() < 16 && seen.insert(cursor.clone()),
            "cursor repeated or exceeded 16 pages",
        )?;
        let plan = Plan::from(ledger, boundary.as_deref())?;
        let (window, output) = harness.reconcile(&cursor).await?;
        let counters = parse(&output)?;
        report["passes"][index]["pages"]
            .as_array_mut()
            .expect("page list")
            .push(page_row(window, &counters, &plan));
        // Publish reference progress only after the child exits successfully
        // and every field agrees. Failed output is not a repair receipt.
        plan.accept(&counters, ledger)?;
        repaired += counters.counts[2];
        cursor = counters.next;
        boundary = plan.keys.last().cloned();
        if first && seen.len() == 1 {
            report["inventories"]["firstPage"] =
                json!(inventory(owners, ledger, harness.clock).await?);
            let key = boundary.as_deref().expect("nonempty first page");
            let (behind, ahead) = choose_inserts(key)?;
            ahead_debt = ahead.iter().map(Entry::missing).sum();
            report["inserts"] = json!({"boundary": key,
                "behind": behind.iter().map(Entry::key).collect::<Vec<_>>(),
                "ahead": ahead.iter().map(Entry::key).collect::<Vec<_>>(),
                "behindMissingCopies": behind.iter().map(Entry::missing).sum::<usize>(),
                "aheadMissingCopies": ahead_debt});
            put(owners, ledger, behind.into_iter().chain(ahead).collect()).await?;
        }
        if cursor == "done" {
            break;
        }
    }
    report["passes"][index]["endedMs"] = json!(harness.clock.now());
    Ok((repaired, ahead_debt))
}

async fn execute(
    harness: &mut Harness,
    readers: &mut Readers,
    report: &mut Value,
    count: usize,
) -> Result<()> {
    let owners = [
        harness.serve(0, None).await?,
        harness.serve(1, None).await?,
        harness.serve(2, None).await?,
    ];
    let peers = format!(
        "{},{},{}",
        owners[0].port(),
        owners[1].port(),
        owners[2].port()
    );
    let router = harness.serve(3, Some(&peers)).await?;
    let hot: Vec<_> = (0..2)
        .map(|i| Entry::new("hot", i, 16 << 10, ALL_COPIES))
        .collect();
    let targets: Vec<_> = hot.iter().map(|entry| Arc::clone(&entry.blob)).collect();
    let seed =
        (0..count).map(|i| Entry::new("seed", i, SIZES[i % SIZES.len()], MASKS[i % MASKS.len()]));
    let mut ledger = Ledger::new();
    put(&owners, &mut ledger, seed.chain(hot).collect()).await?;
    let debt = ledger.values().map(Entry::missing).sum::<usize>();
    report["seedMissingCopies"] = json!(debt);
    report["inventories"]["seed"] = json!(inventory(&owners, &ledger, harness.clock).await?);

    for (lane, target) in targets.into_iter().enumerate() {
        readers
            .start(router.address, target, lane, harness.clock)
            .await?;
    }
    report["baseline"] = json!({"issuedMs": harness.clock.now()});
    sleep(Duration::from_millis(BASELINE_MS)).await;
    report["baseline"]["endedMs"] = json!(harness.clock.now());
    let (first, ahead) = sweep(harness, &owners, &mut ledger, report, true).await?;
    let behind: BTreeSet<_> = report["inserts"]["behind"]
        .as_array()
        .expect("behind list")
        .iter()
        .map(|key| key.as_str().expect("fixture key"))
        .collect();
    let behind_debt = report["inserts"]["behindMissingCopies"]
        .as_u64()
        .expect("fixture debt") as usize;
    require(
        ledger
            .values()
            .all(|row| behind.contains(row.key()) || row.missing() == 0),
        "first sweep left seed or ahead copies missing",
    )?;
    let remains = ledger.values().map(Entry::missing).sum::<usize>();
    require(
        remains == behind_debt && first == debt + ahead,
        "first sweep copy debt differs",
    )?;
    report["firstPassMissingCopies"] = json!(remains);
    report["inventories"]["firstPass"] = json!(inventory(&owners, &ledger, harness.clock).await?);

    let (second, _) = sweep(harness, &owners, &mut ledger, report, false).await?;
    require(
        second == behind_debt && ledger.values().all(|row| row.missing() == 0),
        "second sweep did not restore exactly the remaining copies",
    )?;
    readers.finish().await?;
    readers.verify_progress(report)?;
    report["inventories"]["secondPass"] = json!(inventory(&owners, &ledger, harness.clock).await?);
    report["verifiedCopies"] = json!(final_bytes(&owners, &ledger).await?);

    Ok(())
}

fn verdict(report: &mut Value, run: Result<()>, cleanup: Result<()>) -> Result<()> {
    if let Err(error) = &cleanup {
        report["cleanupError"] = json!(error.to_string());
    }
    let result = run.and(cleanup);
    if let Err(error) = &result {
        report["error"] = json!(error.to_string());
    }
    result
}

pub(super) fn run() -> Result<()> {
    let args: Vec<_> = env::args_os().skip(1).take(3).collect();
    let (binary, count) = options(&args)?;
    let program = fs::canonicalize(&binary)?;
    require(
        program.is_file(),
        "service executable is not a regular file",
    )?;
    let root = TestRoot::new()?;
    let clock = Clock(Instant::now());
    let mut harness = Harness {
        binary: program,
        action: root.store("actions")?.canonicalize()?,
        root: Arc::new(root),
        clock,
        nodes: std::array::from_fn(|_| None),
        page: None,
        cleanup_errors: Vec::new(),
    };
    let arch = match env::consts::ARCH {
        "aarch64" => "arm64",
        "x86_64" => "x64",
        other => other,
    };
    let mut report = json!({"workload": "forge-reconcile-load-v1", "binary": binary.file_name().unwrap_or_default().to_string_lossy(),
        "platform": env::consts::OS, "arch": arch, "node": null, "driver": "rust-tonic",
        "config": {"seedCount": count, "pageRows": PAGE_ROWS, "sizes": SIZES, "latePerSide": LATE_PER_SIDE,
            "baselineMs": BASELINE_MS, "readDelayMs": observation::READ_DELAY, "runMs": RUN.as_millis() as u64},
        "inventories": {}, "passes": [], "readers": []});
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let result = runtime.block_on(async {
        let mut interrupt = signal(SignalKind::interrupt())?;
        let mut terminate = signal(SignalKind::terminate())?;
        let mut readers = Readers::new();
        let mut errors = readers.errors();
        let result = tokio::select! {
            biased;
            _ = interrupt.recv() => Err("interrupted by SIGINT".into()),
            _ = terminate.recv() => Err("interrupted by SIGTERM".into()),
            error = observation::reader_error(&mut errors) => Err(error.into()),
            result = timeout_at(clock.deadline().into(), execute(&mut harness, &mut readers, &mut report, count)) =>
                result.unwrap_or_else(|_| Err("reconcile run exceeded its time budget".into())),
        };
        if result.is_err() {
            readers.cancel().await;
        }
        readers.add_report(&mut report);
        result
    });
    let cleanup = runtime.block_on(harness.cleanup());
    let result = verdict(&mut report, result, cleanup);
    drop(harness);
    report["totalMs"] = json!(clock.now());
    let mut stdout = io::stdout().lock();
    writeln!(stdout, "{report}")?;
    stdout.flush()?;
    result
}

#[cfg(test)]
#[path = "tests.rs"]
mod tests;
