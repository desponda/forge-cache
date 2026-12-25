use super::{guest_evidence, invalid, number, oracle, require};
use crate::logs::Event;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::io;

pub(super) const BLOB_BYTES: u64 = 128 << 10;
const BATCH: u64 = 16;
const PORT: u64 = 19000;
const AUDIT_PORT: u64 = 19090;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Profile {
    pub seed: u64,
    pub reads: u64,
    pub writes: u64,
    pub after: u64,
}

impl Profile {
    pub fn before_cutover(self) -> u64 {
        self.seed + self.writes
    }

    pub fn total(self) -> u64 {
        self.before_cutover() + self.after
    }
}

fn mix(word: u64) -> u64 {
    let word = (word ^ (word >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
    let word = (word ^ (word >> 27)).wrapping_mul(0x94d049bb133111eb);
    word ^ (word >> 31)
}

// Independently reconstruct just the digest prefix and placement of the
// documented guest corpus. The audit's own reported bins are claims to check.
pub(super) struct Expected {
    pub profile: Profile,
    bins: Vec<(usize, usize)>,
}

impl Expected {
    pub fn new(profile: Profile) -> io::Result<Self> {
        let placement = oracle::Placement::initial(1)?.append(1)?;
        let mut payload = vec![0; BLOB_BYTES as usize];
        let mut bins = Vec::with_capacity(profile.total() as usize);
        for index in 0..profile.total() {
            payload[..8].copy_from_slice(&index.to_le_bytes());
            let mut state = mix(index ^ 0x2ba3a77479e9b28d);
            for word in payload[8..].as_chunks_mut::<8>().0 {
                state = state.wrapping_add(0x9e3779b97f4a7c15);
                *word = mix(state).to_le_bytes();
            }
            let key: [u8; 32] = Sha256::digest(&payload).into();
            bins.push((placement.route(&key), usize::from(key[0]) % 4));
        }
        Ok(Self { profile, bins })
    }

    fn counts(&self, first: u64, count: u64) -> ([u64; 2], [u64; 4]) {
        let mut final_groups = [0; 2];
        let mut initial_groups = [0; 4];
        for &(final_group, initial_group) in &self.bins[first as usize..(first + count) as usize] {
            final_groups[final_group] += 1;
            initial_groups[initial_group] += 1;
        }
        (final_groups, initial_groups)
    }

    fn scaled(
        &self,
        row: &Value,
        mode: &str,
        first: u64,
        count: u64,
        clients: u64,
    ) -> io::Result<Timing> {
        let timing = timing(row, mode, PORT, first, count, Some(clients))?;
        let [a, b, c, d] = self.counts(first, count).1;
        require(
            row["completedItemsByInitialGroup"]
                == json!({"1":[count], "2":[a+c,b+d], "4":[a,b,c,d]}),
            "scaled load disagrees with the corpus's initial placement projections",
        )?;
        Ok(timing)
    }

    pub fn audit(&self, rows: &[Event], group: usize) -> io::Result<(u64, u64)> {
        let [Event::Load(earlier), Event::Load(later)] = rows else {
            return Err(invalid("expected exactly two direct owner audit reports"));
        };
        let earlier_count = self.profile.before_cutover();
        let after = self.profile.after;
        let (present, absent) = if group == 0 {
            timing(earlier, "verify", AUDIT_PORT, 0, earlier_count, None)?;
            (earlier_count, 0)
        } else {
            self.partial(earlier, 0, earlier_count, group)?
        };
        let (later_present, later_absent) = self.partial(later, earlier_count, after, group)?;
        Ok((present + later_present, absent + later_absent))
    }

    fn partial(&self, row: &Value, first: u64, count: u64, group: usize) -> io::Result<(u64, u64)> {
        timing(row, "audit-append", AUDIT_PORT, first, count, None)?;
        let groups = self.counts(first, count).0;
        let present = groups[group];
        let absent = count - present;
        require(
            row["expectedGroupCounts"] == json!(groups)
                && row["bucketCounts"] == json!([32768, 32768])
                && row["group"] == group
                && row["groups"] == 2
                && row["weight"] == 1
                && row["expectation"] == "selected-final-group-only"
                && row["passed"] == true
                && number(row, "present")? == present
                && number(row, "expectedPresent")? == present
                && number(row, "notFound")? == absent
                && number(row, "expectedAbsent")? == absent
                && number(row, "verifiedBytes")? == present * BLOB_BYTES,
            "direct audit disagrees with independent weighted placement",
        )?;
        Ok((present, absent))
    }
}

#[derive(Clone, Copy)]
pub(super) struct Timing {
    pub elapsed_ms: f64,
    pub p99_ms: f64,
    pub bytes: u64,
    pub rpcs: u64,
}

impl Timing {
    pub fn report(self) -> Value {
        json!({
            "elapsed_ms": self.elapsed_ms, "p99_ms": self.p99_ms,
            "bytes": self.bytes, "successful_rpcs": self.rpcs, "failed_rpcs": 0,
        })
    }
}

fn timing(
    row: &Value,
    mode: &str,
    port: u64,
    first: u64,
    count: u64,
    clients: Option<u64>,
) -> io::Result<Timing> {
    if clients.is_some() && row["workload"] == "guest-load-scale-v1" && row["passed"] == false {
        let failed = number(row, "failedRpcCalls")?;
        return Err(invalid(format!(
            "foreground or seed load failed: mode={mode} first={first} failed_rpcs={failed}"
        )));
    }
    let rpcs = count.div_ceil(BATCH);
    let bytes = count * BLOB_BYTES;
    require(
        count != 0
            && row["mode"] == mode
            && number(row, "port")? == port
            && number(row, "first")? == first
            && number(row, "count")? == count
            && number(row, "totalBytes")? == bytes
            && number(row, "blobBytes")? == BLOB_BYTES
            && number(row, "rpcCalls")? == rpcs
            && number(row, "batchItems")? == BATCH,
        "load does not match the expected workload range or counts",
    )?;
    let (elapsed_ms, p99_ms) = guest_evidence::rpc_timing(row, rpcs, clients.unwrap_or(1))?;
    if let Some(clients) = clients {
        let failed = number(row, "failedRpcCalls")?;
        if row["passed"] != true || failed != 0 {
            return Err(invalid(format!(
                "foreground or seed load failed: mode={mode} first={first} failed_rpcs={failed}"
            )));
        }
        require(
            row["workload"] == "guest-load-scale-v1"
                && row["clients"] == clients
                && number(row, "requestedCount")? == count
                && number(row, "successfulRpcCalls")? == rpcs
                && number(&row["rpcMs"], "samples")? == rpcs
                && row["failures"].as_array().is_some_and(Vec::is_empty),
            "scaled load has incomplete RPC evidence",
        )?;
        for (field, total) in [("itemsPerSecond", count), ("bytesPerSecond", bytes)] {
            let reported = guest_evidence::positive_metric(row, field)?;
            let expected = total as f64 * 1000.0 / elapsed_ms;
            require(
                (reported / expected - 1.0).abs() <= 1e-12,
                "scaled load rate is inconsistent",
            )?;
        }
    } else {
        require(
            row["workload"] == "guest-load-v1"
                && ["failedRpcCalls", "failures", "clients", "requestedCount"]
                    .iter()
                    .all(|field| row.get(field).is_none())
                && row["rpcMs"].get("samples").is_none(),
            "expected a complete serial guest-load record",
        )?;
    }
    Ok(Timing {
        elapsed_ms,
        p99_ms,
        bytes,
        rpcs,
    })
}

fn health(row: &Value, generation: u64) -> io::Result<()> {
    require(
        number(row, "generation")? == generation,
        "incorrect health generation",
    )?;
    let groups = input_groups(row, generation)?;
    for (i, group) in groups.iter().enumerate() {
        let first = 19101 + i as u64 * 3;
        let ports = [first, first + 1, first + 2];
        require(
            group["group"] == i
                && group["weight"] == 1
                && group["buckets"] == 65536 / generation
                && group["responding_members"] == 3
                && group["status"] == "full"
                && group["ports"] == json!(ports)
                && group["owners"].as_array().is_some_and(|owners| {
                    owners.len() == ports.len()
                        && owners.iter().zip(ports).all(|(owner, port)| {
                            owner["port"] == port
                                && owner["status"] == "ok"
                                && owner["elapsed_ms"].is_u64()
                        })
                }),
            "health does not match the complete ordered owner roster",
        )?;
    }
    Ok(())
}

fn input_groups(row: &Value, generation: u64) -> io::Result<&[Value]> {
    row["groups"]
        .as_array()
        .filter(|rows| rows.len() as u64 == generation)
        .map(Vec::as_slice)
        .ok_or_else(|| invalid("incomplete health groups"))
}

pub(super) fn reopened(events: &[Event], profile: Profile) -> io::Result<Timing> {
    let [
        Event::Health(ready),
        Event::Load(load),
        Event::Mark(mark, _),
    ] = events
    else {
        return Err(invalid("expected full health and a verified reopen pass"));
    };
    require(mark == "verified", "missing reopened verified mark")?;
    health(ready, 2)?;
    timing(load, "verify", PORT, 0, profile.total(), None)
}

pub(super) struct Expansion<'a> {
    pub profile: Profile,
    seed: &'a Value,
    verify_seed: &'a Value,
    read: &'a Value,
    write: &'a Value,
    readback: &'a Value,
    after: &'a Value,
    verify: &'a Value,
    pub milestones: [u64; 5],
    pub counters: [u64; 4],
}

impl<'a> Expansion<'a> {
    pub fn read(events: &'a [Event]) -> io::Result<Self> {
        use Event::{Growth, Health, Inspect, Load, Mark};
        let [
            Health(initial),
            Mark(seed_name, seed_ms),
            Load(seed),
            Load(verify_seed),
            Mark(begin_name, begin),
            Mark(witness_name, witness),
            Load(read),
            Load(write),
            Load(readback),
            Mark(fg_name, fg),
            Growth(counters),
            Mark(pub_name, published),
            Inspect(generation),
            Inspect(original),
            Inspect(incoming),
            Health(final_health),
            Load(after),
            Load(verify),
            Mark(end_name, end),
        ] = events
        else {
            return Err(invalid("incomplete or out-of-order expansion events"));
        };
        health(initial, 1)?;
        health(final_health, 2)?;
        require(
            generation == "generation=2"
                && original == "group=0 ports=19101,19102,19103 weight=1 buckets=32768"
                && incoming == "group=1 ports=19104,19105,19106 weight=1 buckets=32768",
            "committed placement inspection differs from the expected append",
        )?;
        require(
            [
                seed_name,
                begin_name,
                witness_name,
                fg_name,
                pub_name,
                end_name,
            ] == [
                "seed",
                "begin-live",
                "observed-target-bytes",
                "foreground-complete",
                "published",
                "verified",
            ] && seed_ms < begin
                && begin <= witness
                && witness < fg
                && fg < published
                && published < end,
            "growth marks do not prove foreground completion before publication",
        )?;
        let profile = Profile {
            seed: number(seed, "count")?,
            reads: number(read, "count")?,
            writes: number(write, "count")?,
            after: number(after, "count")?,
        };
        require(
            matches!((profile.seed, profile.writes), (512, 64) | (2048, 512))
                && (1..=profile.seed).contains(&profile.reads)
                && (1..=512).contains(&profile.after),
            "unsupported or unbounded expansion workload",
        )?;
        Ok(Self {
            profile,
            seed,
            verify_seed,
            read,
            write,
            readback,
            after,
            verify,
            milestones: [*begin, *witness, *fg, *published, *end],
            counters: *counters,
        })
    }

    pub fn validate(&self, expected: &Expected) -> io::Result<(Timing, [Timing; 3], Timing)> {
        let profile = self.profile;
        require(
            expected.profile == profile,
            "trials use different foreground or corpus volumes",
        )?;
        let seed = expected.scaled(self.seed, "seed", 0, profile.seed, 1)?;
        timing(self.verify_seed, "verify", PORT, 0, profile.seed, None)?;
        let read = expected.scaled(self.read, "verify", 0, profile.reads, 2)?;
        let write = expected.scaled(self.write, "seed", profile.seed, profile.writes, 1)?;
        let readback = timing(
            self.readback,
            "verify",
            PORT,
            profile.seed,
            profile.writes,
            None,
        )?;
        timing(
            self.after,
            "seed",
            PORT,
            profile.before_cutover(),
            profile.after,
            None,
        )?;
        let verified = timing(self.verify, "verify", PORT, 0, profile.total(), None)?;
        let [scanned, moved, logical, writes] = self.counters;
        let [seed_stationary, seed_moved] = expected.counts(0, profile.seed).0;
        let [foreground_stationary, foreground_moved] =
            expected.counts(profile.seed, profile.writes).0;
        // The walk sees every seed and may encounter some concurrent
        // inserts. Bound each placement class by its own foreground cohort.
        let stationary = scanned
            .checked_sub(moved)
            .ok_or_else(|| invalid("moved rows exceed scanned rows"))?;
        require(
            (seed_stationary..=seed_stationary + foreground_stationary).contains(&stationary)
                && (seed_moved..=seed_moved + foreground_moved).contains(&moved)
                && logical == moved * BLOB_BYTES,
            "scan counters disagree with the independently placed corpus",
        )?;
        // Destinations start empty. Foreground moving keys reach all three
        // destinations before entering the source inventory, so only the
        // moving seed keys can cause copy writes.
        require(
            writes == seed_moved * 3,
            "copy writes disagree with the three fresh replicas per moving seed",
        )?;
        let window = (self.milestones[2] - self.milestones[1]) as f64;
        // The producer joins both foreground commands before serial readback.
        require(
            read.elapsed_ms.max(write.elapsed_ms) + readback.elapsed_ms <= window + 10.0,
            "client timing does not fit in the held growth window",
        )?;
        Ok((seed, [read, write, readback], verified))
    }
}
