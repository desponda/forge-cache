use super::{Profile, expectation, pass::Measurement, require};
use crate::{
    Result, http, process,
    rpc::{Blob, Client, digest},
    support::{Service, TestRoot},
    wire::build::bazel::remote::execution::v2 as api,
};
use hyper::Method;
use serde_json::{Value, json};
use std::{
    collections::BTreeSet,
    env,
    fs::{self, File},
    io::Read,
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    process::Command,
    time::{Duration, Instant},
};

const CHUNK: usize = 256 << 10;
const PRIVATE: usize = 4096;
const TAIL: usize = 8 * PRIVATE;
const MAX_SEGMENT: usize = 16 << 20;
const DEADLINE: Duration = Duration::from_secs(240);

pub(super) struct Corpus {
    pub(super) profile: Profile,
    pub(super) moved: Vec<Blob>,
    kept: Vec<Blob>,
    action_key: api::Digest,
    action: api::ActionResult,
}

impl Corpus {
    pub(super) fn new(profile: Profile) -> Result<Self> {
        let object = |nonce: u32| {
            let mut bytes = match profile {
                Profile::Small => Vec::new(),
                Profile::Shared => vec![7; 2 * CHUNK],
            };
            bytes.extend_from_slice(&nonce.to_le_bytes());
            bytes.resize(bytes.len() + PRIVATE - 4, 0);
            Blob::new(bytes)
        };
        let (kept, moved): (Vec<_>, Vec<_>) = if profile == Profile::Shared {
            let kept = [
                0, 4, 11, 15, 19, 20, 21, 22, 24, 25, 28, 29, 35, 39, 41, 44, 49, 50, 52, 53, 58,
                61, 65, 66,
            ];
            let moved = [1, 2, 3, 5, 6, 7, 8, 9, 10, 12, 13, 14, 16, 17, 18, 23];
            (
                kept.into_iter().map(object).collect(),
                moved.into_iter().map(object).collect(),
            )
        } else {
            let mut lower = Vec::with_capacity(64);
            let mut upper = Vec::with_capacity(176);
            let mut moved = Vec::with_capacity(16);
            for nonce in 0..4096 {
                let item = object(nonce);
                let [first, second] = hash_prefix(&item.digest.hash)?;
                let rank = rank(u16::from_le_bytes([first, second]));
                if rank <= LAST_RETAINED {
                    if first < 128 && lower.len() < 64 {
                        lower.push(item);
                    } else if first >= 128 && upper.len() < 176 {
                        upper.push(item);
                    }
                } else if first < 128 && moved.len() < 16 {
                    moved.push(item);
                }
                if lower.len() == 64 && upper.len() == 176 && moved.len() == 16 {
                    break;
                }
            }
            require(
                (lower.len(), upper.len(), moved.len()) == (64, 176, 16),
                "small corpus counts changed",
            )?;
            lower.extend(upper);
            (lower, moved)
        };
        for (items, should_move) in [(&kept, false), (&moved, true)] {
            for item in items {
                let bucket = u16::from_le_bytes(hash_prefix(&item.digest.hash)?);
                require(
                    (rank(bucket) > LAST_RETAINED) == should_move,
                    "fixture placement changed",
                )?;
            }
        }
        let label: &[u8] = if profile == Profile::Small {
            b"native-reclaim-small-cost-v1/action"
        } else {
            b"forge-reclaim-cost-v1/action"
        };
        let action = api::ActionResult {
            output_files: [&kept[0], &moved[0], &moved[8]]
                .into_iter()
                .enumerate()
                .map(|(i, blob)| api::OutputFile {
                    path: format!("{i}.o"),
                    digest: Some(blob.digest.clone()),
                    ..Default::default()
                })
                .collect(),
            stdout_digest: Some(moved[1].digest.clone()),
            exit_code: 3,
            ..Default::default()
        };
        Ok(Self {
            profile,
            moved,
            kept,
            action_key: digest(label),
            action,
        })
    }

    pub(super) fn source(&self) -> Vec<&Blob> {
        self.moved[..8]
            .iter()
            .chain(&self.kept)
            .chain(&self.moved[8..])
            .collect()
    }

    pub(super) fn object_bytes(&self) -> usize {
        if self.profile == Profile::Small {
            PRIVATE
        } else {
            2 * CHUNK + PRIVATE
        }
    }

    fn shared_bytes(&self) -> usize {
        if self.profile == Profile::Small {
            0
        } else {
            CHUNK
        }
    }

    fn parts(&self) -> usize {
        if self.profile == Profile::Small { 1 } else { 3 }
    }

    fn batch_count(&self) -> usize {
        if self.profile == Profile::Small {
            32
        } else {
            4
        }
    }

    fn indexed(&self, count: usize) -> usize {
        self.shared_bytes() + count * PRIVATE
    }

    pub(super) fn report(&self) -> Value {
        json!({"weights": [1, 2], "owners": 6, "measuredOwner": 0, "sourceObjects": self.kept.len() + self.moved.len(),
            "objectsKept": self.kept.len(), "historicalObjects": self.moved.len(), "objectBytes": self.object_bytes(),
            "sharedChunkBytes": self.shared_bytes(), "sharedReferencesPerObject": self.parts() - 1, "privateChunkBytes": PRIVATE})
    }

    fn segment(&self) -> Vec<u8> {
        let mut bytes = vec![7; self.shared_bytes()];
        for blob in self.source() {
            bytes.extend_from_slice(&blob.bytes[blob.bytes.len() - PRIVATE..]);
        }
        bytes
    }
}

// The rank of the 21,845th bucket from an independent full weighted sort.
const LAST_RETAINED: u64 = 0x5504_ab3b_9c70_2b1a;

fn rank(bucket: u16) -> u64 {
    let mut word = ((2u64 << 32) | u64::from(bucket)).wrapping_add(0x9e37_79b9_7f4a_7c15);
    word = (word ^ (word >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    word = (word ^ (word >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    word ^ (word >> 31)
}

fn hash_prefix(hash: &str) -> Result<[u8; 2]> {
    Ok([
        u8::from_str_radix(&hash[..2], 16)?,
        u8::from_str_radix(&hash[2..4], 16)?,
    ])
}

pub(super) fn hashes(
    blobs: impl IntoIterator<Item = impl std::borrow::Borrow<Blob>>,
) -> Vec<String> {
    let mut keys: Vec<_> = blobs
        .into_iter()
        .map(|blob| blob.borrow().digest.hash.clone())
        .collect();
    keys.sort_unstable();
    keys
}

pub(super) struct Topology<'a> {
    root: TestRoot,
    binary: &'a Path,
    pub(super) action: PathBuf,
    pub(super) paths: Vec<PathBuf>,
    pub(super) ports: Vec<u16>,
    until: Instant,
    cwd: PathBuf,
}

pub(super) struct Snapshot {
    initial: Vec<Value>,
    metadata: [Vec<u8>; 2],
    segment: Vec<u8>,
}

#[derive(Clone, Copy)]
pub(super) struct Files {
    segment: [u64; 2],
    index: [u64; 2],
}

impl Files {
    pub(super) fn observe(path: &Path) -> Result<Self> {
        let file = |name| -> Result<[u64; 2]> {
            let meta = fs::metadata(path.join(name))?;
            Ok([
                meta.len(),
                meta.blocks()
                    .checked_mul(512)
                    .ok_or("file allocation overflow")?,
            ])
        };
        Ok(Self {
            segment: file("payload.v1.seg")?,
            index: file("index.v1.redb")?,
        })
    }

    fn report(self) -> Value {
        json!({"segment": {"lengthBytes": self.segment[0], "allocatedBytes": self.segment[1]},
            "index": {"lengthBytes": self.index[0], "allocatedBytes": self.index[1]}})
    }
}

pub(super) struct Sample {
    pub(super) output: String,
    pub(super) wall: f64,
}

impl<'a> Topology<'a> {
    pub(super) async fn grow(binary: &'a Path, corpus: &Corpus) -> Result<Self> {
        let root = TestRoot::new()?;
        let action = root.store("actions")?.canonicalize()?;
        let paths = (0..6)
            .map(|i| root.store(&format!("owner-{i}"))?.canonicalize())
            .collect::<std::io::Result<Vec<_>>>()?;
        let mut fixture = Self {
            cwd: root.path().canonicalize()?,
            root,
            binary,
            action,
            paths,
            ports: Vec::new(),
            until: Instant::now() + DEADLINE,
        };
        let mut old = Vec::new();
        let mut scratch = Vec::new();
        for i in 0..3 {
            old.push(fixture.owner(&fixture.paths[i], 0, false)?);
        }
        for i in 0..3 {
            let path = fixture
                .root
                .store(&format!("scratch-{i}"))?
                .canonicalize()?;
            scratch.push(fixture.owner(&path, 0, false)?);
        }
        fixture.ports = old
            .iter()
            .chain(&scratch)
            .map(|service| service.ready.address.port())
            .collect();
        require(
            fixture.ports.iter().copied().collect::<BTreeSet<_>>().len() == 6,
            "owner ports overlap",
        )?;
        for service in scratch {
            fixture.stop(service)?;
        }
        let router = fixture.router(1)?;
        let client = Client::connect(&router).await?;
        let source = corpus.source();
        for chunk in source.chunks(corpus.batch_count()) {
            client.put(chunk).await?;
        }
        require(
            client.update(&corpus.action_key, &corpus.action).await? == corpus.action,
            "action update did not return exact bytes",
        )?;
        drop(client);
        fixture.stop(router)?;
        for service in old {
            fixture.stop(service)?;
        }

        let mut command = fixture.command();
        command
            .arg("grow")
            .arg(&fixture.action)
            .args(["2", &fixture.triple(1)])
            .args(&fixture.paths);
        let observed = fixture.sample(&mut command)?;
        let moved = corpus.moved.len();
        let bytes = moved * corpus.object_bytes();
        let expected = format!(
            "generation=2 scanned_entries={} moved_objects={moved} logical_bytes={bytes} copies=3 caught_up={moved}",
            3 * source.len()
        );
        require(
            observed.output.lines().last() == Some(expected.as_str()),
            "weighted growth report differs",
        )?;
        Ok(fixture)
    }

    fn left(&self, cap: u64) -> Result<Duration> {
        let left = self
            .until
            .saturating_duration_since(Instant::now())
            .min(Duration::from_secs(cap));
        require(!left.is_zero(), "reclaim arm exceeded its deadline")?;
        Ok(left)
    }

    pub(super) fn command(&self) -> Command {
        let mut command = Command::new(self.binary);
        command
            .env_clear()
            .env("FORGE_MAX_BYTES", MAX_SEGMENT.to_string())
            .env("FORGE_MAX_OBJECTS", "1024")
            .env("FORGE_MAX_PARTS", "4096");
        if let Some(path) = env::var_os("PATH") {
            command.env("PATH", path);
        }
        command
    }

    pub(super) fn sample(&self, command: &mut Command) -> Result<Sample> {
        command.current_dir(&self.cwd);
        let budget = self.left(30)?;
        let began = Instant::now();
        let bytes = process::run_with_limit(command, budget, 16 << 10)?;
        let wall = began.elapsed().as_secs_f64() * 1000.0;
        Ok(Sample {
            output: String::from_utf8(bytes)?,
            wall,
        })
    }

    fn triple(&self, group: usize) -> String {
        let ports = &self.ports[group * 3..group * 3 + 3];
        format!("{},{},{}", ports[0], ports[1], ports[2])
    }

    fn owner(&self, dir: &Path, port: u16, inventory: bool) -> Result<Service> {
        let mut command = self.command();
        command.arg(dir).arg(port.to_string());
        if inventory {
            command.env("FORGE_INVENTORY_PORT", "0");
        }
        let service = self.root.start_until(command, self.left(10)?, self.until)?;
        require(
            (port == 0 || service.ready.address.port() == port)
                && service.ready.inventory.is_some() == inventory,
            "owner changed a pinned port or dashboard configuration",
        )?;
        Ok(service)
    }

    fn router(&self, groups: usize) -> Result<Service> {
        let mut command = self.command();
        command
            .arg("cluster")
            .arg(&self.action)
            .arg("0")
            .args((0..groups).map(|i| self.triple(i)));
        Ok(self.root.start_until(command, self.left(10)?, self.until)?)
    }

    fn stop(&self, mut service: Service) -> Result<()> {
        let exit = service.crash(self.left(3)?)?;
        use std::os::unix::process::ExitStatusExt;
        require(
            exit.status.signal() == Some(9),
            "expected bounded SIGKILL of the disposable service",
        )
    }

    fn metadata(&self) -> Result<[Vec<u8>; 2]> {
        Ok([
            bounded(&self.action.join("placement.v1"), 1 << 20)?,
            bounded(&self.action.join("members.v1"), 1 << 20)?,
        ])
    }

    pub(super) async fn before(&self, corpus: &Corpus) -> Result<Snapshot> {
        let metadata = self.metadata()?;
        let segment = bounded(&self.paths[0].join("payload.v1.seg"), MAX_SEGMENT)?;
        require(
            segment == corpus.segment(),
            "initial source segment differs from independent seed order",
        )?;
        let source = corpus.source();
        let moved: Vec<_> = corpus.moved.iter().collect();
        let mut initial = Vec::new();
        for i in 0..6 {
            let expected = if i < 3 { &source } else { &moved };
            let service = self.owner(&self.paths[i], self.ports[i], true)?;
            initial.push(
                inventory(
                    &service,
                    corpus,
                    expected,
                    corpus.indexed(expected.len()),
                    0,
                )
                .await?,
            );
            self.stop(service)?;
        }
        Ok(Snapshot {
            initial,
            metadata,
            segment,
        })
    }

    pub(super) async fn finish(
        &self,
        corpus: &Corpus,
        before: Snapshot,
        measurement: &Measurement,
    ) -> Result<(Value, Value)> {
        let path = &self.paths[0];
        let file = path.join("payload.v1.seg");
        require(
            bounded(&file, MAX_SEGMENT)? == before.segment,
            "apply rewrote source segment",
        )?;
        let kept: Vec<_> = corpus.kept.iter().collect();
        let opened = self.owner(path, self.ports[0], true)?;
        let original_end = before.segment.len();
        require(
            measurement.before.segment[0] == original_end as u64
                && measurement.after.segment[0] == original_end as u64,
            "apply file-length samples disagree with observed segment",
        )?;
        let after_apply = inventory(&opened, corpus, &kept, original_end - TAIL, TAIL).await?;
        self.stop(opened)?;

        let trim = self.sample(self.command().args(["maintenance", "trim"]).arg(path))?;
        require(
            trim.output.trim() == format!("reclaimed_bytes={TAIL}"),
            "unexpected tail trim report",
        )?;
        let after_trim = Files::observe(path)?;
        require(
            after_trim.segment[0] as usize == original_end - TAIL,
            "trim length differs",
        )?;
        require(
            bounded(&file, MAX_SEGMENT)? == before.segment[..original_end - TAIL],
            "trim changed retained prefix",
        )?;

        let compact = self.sample(self.command().args(["maintenance", "compact"]).arg(path))?;
        require(
            compact.output.trim() == format!("moved_bytes={TAIL} reclaimed_bytes={TAIL}"),
            "unexpected compaction report",
        )?;
        let after_compact = Files::observe(path)?;
        require(
            after_compact.segment[0] as usize == original_end - 2 * TAIL,
            "compact length differs",
        )?;

        let source = corpus.source();
        let moved: Vec<_> = corpus.moved.iter().collect();
        let mut owners = Vec::new();
        let mut final_inventory = Vec::new();
        for i in 0..6 {
            let expected = if i == 0 {
                &kept
            } else if i < 3 {
                &source
            } else {
                &moved
            };
            let owner = self.owner(&self.paths[i], self.ports[i], true)?;
            final_inventory.push(
                inventory(&owner, corpus, expected, corpus.indexed(expected.len()), 0).await?,
            );
            let client = Client::connect(&owner).await?;
            for chunk in source.chunks(corpus.batch_count()) {
                let (present, missing): (Vec<_>, Vec<_>) = chunk
                    .iter()
                    .copied()
                    .partition(|item| expected.iter().any(|hit| hit.digest == item.digest));
                client.read(&present, &missing).await?;
            }
            owners.push(owner);
        }
        let router = self.router(2)?;
        let client = Client::connect(&router).await?;
        for chunk in source.chunks(corpus.batch_count()) {
            client.read(chunk, &[]).await?;
        }
        require(
            client.action(&corpus.action_key).await? == corpus.action,
            "routed action changed after reopen",
        )?;
        require(
            self.metadata()? == before.metadata,
            "reclaim changed placement or membership",
        )?;
        drop(client);
        self.stop(router)?;
        for service in owners {
            self.stop(service)?;
        }

        let segment_delta =
            i128::from(after_compact.segment[1]) - i128::from(measurement.before.segment[1]);
        let index_delta =
            i128::from(after_compact.index[1]) - i128::from(measurement.before.index[1]);
        let physical = json!({"before": measurement.before.report(), "afterApply": measurement.after.report(),
            "afterTrim": after_trim.report(), "afterCompact": after_compact.report(),
            "indexedChunkBytesRemoved": corpus.moved.len() * PRIVATE, "segmentLengthBytesRecovered": 2 * TAIL,
            "segmentAllocatedBytesDelta": i64::try_from(segment_delta)?, "indexAllocatedBytesDelta": i64::try_from(index_delta)?,
            "sourceAllocatedBytesDelta": i64::try_from(segment_delta + index_delta)?,
            "trim": {"elapsedMs": trim.wall, "reclaimedBytes": TAIL},
            "compact": {"elapsedMs": compact.wall, "reclaimedBytes": TAIL, "movedBytes": TAIL}});
        let outputs: Vec<_> = corpus
            .action
            .output_files
            .iter()
            .map(|output| {
                json!({
                    "path": output.path, "digest": digest_report(output.digest.as_ref().unwrap())
                })
            })
            .collect();
        let verified = json!({"initialInventories": before.initial, "afterApplyInventory": after_apply,
            "finalInventories": final_inventory, "action": {"outputFiles": outputs,
            "stdoutDigest": digest_report(corpus.action.stdout_digest.as_ref().unwrap()), "exitCode": corpus.action.exit_code}});
        Ok((verified, physical))
    }
}

fn digest_report(digest: &api::Digest) -> Value {
    json!({"hash": digest.hash, "sizeBytes": digest.size_bytes.to_string()})
}

fn bounded(path: &Path, cap: usize) -> Result<Vec<u8>> {
    let mut data = Vec::new();
    File::open(path)?
        .take(cap as u64 + 1)
        .read_to_end(&mut data)?;
    require(data.len() <= cap, "fixture file exceeded its cap")?;
    Ok(data)
}

async fn inventory(
    owner: &Service,
    corpus: &Corpus,
    expected: &[&Blob],
    end: usize,
    tail: usize,
) -> Result<Value> {
    let address = owner.ready.inventory.ok_or("missing inventory listener")?;
    let keys = hashes(expected.iter().copied());
    let indexed = corpus.indexed(expected.len());
    let parts = corpus.parts() * expected.len();
    let totals = json!({"objects": expected.len(), "actions": 0, "chunks": expected.len() + usize::from(corpus.shared_bytes() != 0),
        "segmentBytes": end, "indexedBytes": indexed, "gapBytes": end.checked_sub(indexed).ok_or("invalid inventory geometry")?, "actionBytes": 0});
    let want: Vec<_> = keys
        .iter()
        .map(|hash| {
            json!({"hash": hash, "kind": "cas", "sizeBytes": corpus.object_bytes(),
        "parts": corpus.parts(), "actionSizeBytes": null})
        })
        .collect();
    let mut path = "/api/inventory".to_owned();
    let mut rows = Vec::new();
    let mut snapshot = None;
    let mut cursors = BTreeSet::new();
    for _ in 0..corpus.source().len().div_ceil(32) {
        let reply = http::request(address, Method::GET, &path, &[]).await;
        require(reply.status == 200, "inventory request failed")?;
        let page: Value = serde_json::from_str(&reply.body)?;
        expectation(&page["totals"], &totals, "inventory totals")?;
        let this_snapshot = page
            .get("snapshot")
            .filter(|snap| !snap.is_null())
            .ok_or("missing snapshot id")?;
        expectation(
            snapshot.get_or_insert_with(|| this_snapshot.clone()),
            this_snapshot,
            "inventory snapshot identity",
        )?;
        expectation(
            &page["capacity"]["counts"]["casParts"],
            &json!(parts.to_string()),
            "part count",
        )?;
        expectation(
            &page["capacity"]["charges"]["tailBytes"],
            &json!(tail.to_string()),
            "unpublished tail",
        )?;
        expectation(
            &page["capacity"]["observedFileLengths"]["segmentBytes"],
            &json!((end + tail).to_string()),
            "observed segment length",
        )?;
        rows.extend_from_slice(page["items"].as_array().ok_or("malformed inventory rows")?);
        require(rows.len() <= want.len(), "extra inventory rows")?;
        match page
            .get("nextCursor")
            .ok_or("missing inventory continuation")?
        {
            Value::Null => {
                require(
                    rows == want,
                    "inventory order, digest, size or part count differs",
                )?;
                return Ok(
                    json!({"totals": totals, "parts": parts, "tailBytes": tail, "hashes": keys}),
                );
            }
            Value::String(cursor)
                if !cursor.is_empty()
                    && cursor.len() <= 128
                    && cursor
                        .bytes()
                        .all(|byte| byte.is_ascii_hexdigit() || byte == b'-')
                    && cursors.insert(cursor.clone()) =>
            {
                path = format!("/api/inventory?cursor={cursor}")
            }
            _ => return Err("invalid or repeated inventory cursor".into()),
        }
    }
    Err("inventory exceeded expected page count".into())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn weighted_fixture_pins_rank_and_seed_geometry() {
        let mut ranks: Vec<_> = (0..=u16::MAX).map(rank).collect();
        ranks.sort_unstable();
        assert_eq!(ranks[21_844], LAST_RETAINED);
        for (profile, count, size) in [
            (Profile::Small, 256, 1 << 20),
            (Profile::Shared, 40, 425_984),
        ] {
            let corpus = Corpus::new(profile).unwrap();
            assert_eq!(corpus.source().len(), count);
            assert_eq!(corpus.segment().len(), size);
            assert_eq!(
                hashes(corpus.source())
                    .into_iter()
                    .collect::<BTreeSet<_>>()
                    .len(),
                count
            );
        }
    }
}
