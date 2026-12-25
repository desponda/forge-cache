//! Measure the stopped growth command on matched cold and fully staged clusters.
#![forbid(unsafe_code)]

mod measure;

use forge_service::store::Store;
use serde_json::json;
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    env,
    fs::{self, File},
    io::{self, Write},
    path::{Path, PathBuf},
    process::Command,
    time::{Duration, Instant},
};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
type Key = [u8; 32];
const BASE: [u16; 3] = [9101, 9102, 9103];
const NEW: [u16; 3] = [9201, 9202, 9203];
const LIMIT_BYTES: u64 = 16 << 20;
const LIMIT_ROWS: u64 = 32_768;
const PAYLOAD: usize = 64;
const BATCH: usize = 128;

fn triple([a, b, c]: [u16; 3]) -> String {
    format!("{a},{b},{c}")
}

fn key(bytes: &[u8]) -> Key {
    Sha256::digest(bytes).into()
}

fn mix(mut value: u64) -> u64 {
    value = (value ^ (value >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    value = (value ^ (value >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    value ^ (value >> 31)
}

fn data(id: u32) -> [u8; PAYLOAD] {
    let mut bytes = [0; PAYLOAD];
    for (offset, word) in bytes.chunks_mut(8).enumerate() {
        word.copy_from_slice(&mix((u64::from(id) << 32) | offset as u64).to_le_bytes());
    }
    bytes
}

struct Blob {
    key: Key,
    id: u32,
    moved: bool,
    owners: u8,
}

struct Fixture {
    blobs: Vec<Blob>,
    route: Vec<u8>,
    scanned: usize,
    moved: usize,
    fingerprint: String,
}

impl Fixture {
    fn new(objects: u32) -> Result<Self> {
        // Exact 1:1 split of one old group. Rank all buckets independently
        // of the production placement code and retain the bottom half.
        let mut ranked: Vec<_> = (0..=u16::MAX).collect();
        ranked.sort_unstable_by_key(|&bucket| {
            mix(((2u64 << 32) | u64::from(bucket)).wrapping_add(0x9e37_79b9_7f4a_7c15))
        });
        let mut route = vec![0u8; ranked.len()];
        for &bucket in &ranked[ranked.len() / 2..] {
            route[usize::from(bucket)] = 1;
        }
        let half = objects as usize / 2;
        let mut remaining = [half; 2];
        let mut blobs = Vec::with_capacity(objects as usize);
        for id in 0..objects * 8 {
            let key = key(&data(id));
            let bucket = u16::from_le_bytes([key[0], key[1]]);
            let moved = route[usize::from(bucket)] == 1;
            let left = &mut remaining[usize::from(moved)];
            if *left == 0 {
                continue;
            }
            *left -= 1;
            let owners = match id % 8 {
                0 => 0b110,
                1 => 0b101,
                2 => 0b100,
                _ => 0b111,
            };
            blobs.push(Blob {
                key,
                id,
                moved,
                owners,
            });
            if remaining == [0, 0] {
                break;
            }
        }
        if remaining != [0, 0] {
            return Err("bounded placement search did not fill the fixture".into());
        }
        blobs.sort_unstable_by_key(|blob| blob.key);
        assert!(blobs.windows(2).all(|pair| pair[0].key != pair[1].key));
        let scanned = blobs
            .iter()
            .map(|blob| blob.owners.count_ones() as usize)
            .sum();
        let mut hash = Sha256::new();
        for blob in &blobs {
            hash.update(blob.key);
            hash.update([u8::from(blob.moved), blob.owners]);
        }
        Ok(Self {
            blobs,
            route,
            scanned,
            moved: half,
            fingerprint: format!("{:x}", hash.finalize()),
        })
    }
}

fn check_deadline(deadline: Instant) -> io::Result<()> {
    if Instant::now() >= deadline {
        Err(io::Error::new(
            io::ErrorKind::TimedOut,
            "growth index benchmark deadline",
        ))
    } else {
        Ok(())
    }
}

fn open(path: &Path) -> io::Result<Store> {
    Store::open(path, LIMIT_BYTES, LIMIT_ROWS, LIMIT_ROWS)
}

fn write_fixture_file(dir: &Path, name: &str, bytes: &[u8]) -> io::Result<()> {
    let mut file = File::create(dir.join(name))?;
    file.write_all(bytes)?;
    file.sync_all()?;
    File::open(dir)?.sync_all()
}

fn seed<'a>(
    store: &mut Store,
    blobs: impl Iterator<Item = &'a Blob>,
    deadline: Instant,
) -> io::Result<()> {
    let mut blobs = blobs;
    loop {
        check_deadline(deadline)?;
        let block: Vec<_> = blobs
            .by_ref()
            .take(BATCH)
            .map(|blob| (blob.key, data(blob.id)))
            .collect();
        if block.is_empty() {
            return Ok(());
        }
        let items: Vec<_> = block
            .iter()
            .map(|(key, bytes)| (*key, bytes.as_slice()))
            .collect();
        for item in store.put_batch(&items)? {
            item?;
        }
    }
}

struct Cluster {
    authority: PathBuf,
    stores: [PathBuf; 6],
    source_ids: [Key; 3],
    staged_ids: Option<[Key; 3]>,
    placement: Vec<u8>,
}

impl Cluster {
    fn seed(root: &Path, fixture: &Fixture, staged: bool, deadline: Instant) -> Result<Self> {
        let authority = root.join("authority");
        let stores: [PathBuf; 6] = std::array::from_fn(|i| root.join(format!("owner-{i}")));
        for dir in stores.iter().chain([&authority]) {
            fs::create_dir(dir)?;
        }

        let body = format!("forge-static-v1\n[[{}]]\n", triple(BASE));
        let placement = format!("{body}{:x}\n", Sha256::digest(body.as_bytes())).into_bytes();
        write_fixture_file(&authority, "placement.v1", &placement)?;
        let mut source_ids = [[0; 32]; 3];
        for (slot, id) in source_ids.iter_mut().enumerate() {
            let mut store = open(&stores[slot])?;
            *id = store.ensure_member_id()?;
            seed(
                &mut store,
                fixture
                    .blobs
                    .iter()
                    .filter(|blob| blob.owners & (1 << slot) != 0),
                deadline,
            )?;
        }
        let mut members = b"forge-members-v1\0".to_vec();
        members.extend(1u64.to_le_bytes());
        members.extend(source_ids.into_iter().flatten());
        let seal = Sha256::new()
            .chain_update(&placement)
            .chain_update(&members)
            .finalize();
        members.extend(seal);
        let generation = key(&members);
        write_fixture_file(&authority, "members.v1", &members)?;
        open(&authority)?.accept_placement(1, generation)?;

        // Construct the exact durable image of a complete prefill without
        // timing network transfer or relying on any listening process.
        let staged_ids = if staged {
            let mut ids = [[0; 32]; 3];
            let mut marker = Sha256::new()
                .chain_update(b"forge-prefill-v1\0")
                .chain_update(generation)
                .chain_update(1u16.to_le_bytes());
            for port in NEW {
                marker.update(port.to_le_bytes());
            }
            for (dir, id) in stores[3..].iter().zip(&mut ids) {
                let mut store = open(dir)?;
                *id = store.ensure_member_id()?;
                marker.update(*id);
                seed(
                    &mut store,
                    fixture.blobs.iter().filter(|blob| blob.moved),
                    deadline,
                )?;
            }
            let marker = marker.finalize();
            for dir in &stores[3..] {
                write_fixture_file(dir, "prefill.v1", &marker)?;
            }
            Some(ids)
        } else {
            None
        };
        Ok(Self {
            authority,
            stores,
            source_ids,
            staged_ids,
            placement,
        })
    }

    fn command(&self, service: &Path) -> Command {
        let mut command = Command::new(service);
        command
            .env_clear()
            .env("FORGE_MAX_BYTES", LIMIT_BYTES.to_string())
            .env("FORGE_MAX_OBJECTS", LIMIT_ROWS.to_string())
            .env("FORGE_MAX_PARTS", LIMIT_ROWS.to_string())
            .arg(if self.staged_ids.is_some() {
                "finish-growth"
            } else {
                "grow"
            })
            .arg(&self.authority)
            .arg("1")
            .arg(triple(NEW))
            .args(&self.stores);
        command
    }

    fn verify(&self, fixture: &Fixture, deadline: Instant) -> Result<()> {
        let mut ids = [[0; 32]; 6];
        for (slot, path) in self.stores.iter().enumerate() {
            let store = open(path)?;
            ids[slot] = store.member_id()?.ok_or("missing final member ID")?;
            let mut objects = 0u64;
            for (i, blob) in fixture.blobs.iter().enumerate() {
                if i % BATCH == 0 {
                    check_deadline(deadline)?;
                }
                let expected = if slot < 3 {
                    blob.owners & (1 << slot) != 0
                } else {
                    blob.moved
                };
                let bytes = store.get(blob.key, PAYLOAD as u64)?;
                assert_eq!(
                    bytes.as_deref(),
                    expected
                        .then(|| data(blob.id))
                        .as_ref()
                        .map(<[_; PAYLOAD]>::as_slice),
                    "owner {slot}, fixture blob {}",
                    blob.id
                );
                objects += u64::from(expected);
            }
            let summary = store.inventory_summary()?;
            assert_eq!(
                (summary.objects, summary.actions, summary.tail_bytes),
                (objects, 0, 0)
            );
            let audit = store.audit(None)?;
            assert_eq!(
                (audit.parts, audit.end),
                (objects, objects * PAYLOAD as u64)
            );
        }
        assert_eq!(ids[..3], self.source_ids);
        if let Some(staged) = self.staged_ids {
            assert_eq!(ids[3..], staged);
        }
        assert_eq!(ids.iter().collect::<BTreeSet<_>>().len(), ids.len());
        assert_eq!(
            fs::read(self.authority.join("placement.v1"))?,
            self.placement
        );
        let mut expected = b"forge-members-v2\0".to_vec();
        expected.extend(2u64.to_le_bytes());
        expected.push(1);
        for field in NEW.into_iter().chain([1]) {
            expected.extend(field.to_le_bytes());
        }
        expected.extend(ids.into_iter().flatten());
        let checksum = Sha256::new()
            .chain_update(&self.placement)
            .chain_update(&expected)
            .chain_update(1u16.to_le_bytes())
            .chain_update([0; 65536])
            .chain_update(1u16.to_le_bytes())
            .chain_update(1u16.to_le_bytes())
            .chain_update(&fixture.route)
            .finalize();
        expected.extend(checksum);
        assert_eq!(fs::read(self.authority.join("members.v1"))?, expected);
        assert_eq!(
            open(&self.authority)?.placement_receipt()?,
            Some((2, key(&expected)))
        );
        Ok(())
    }
}

fn verify_report<'a>(
    text: &'a str,
    fixture: &Fixture,
    staged: bool,
) -> Result<BTreeMap<&'a str, u64>> {
    let mut actual = BTreeMap::new();
    for token in text.split_whitespace() {
        let (field, value) = token.split_once('=').ok_or("malformed growth summary")?;
        if actual.insert(field, value.parse()?).is_some() {
            return Err("duplicate growth summary field".into());
        }
    }
    let expected = [
        ("generation", 2),
        ("scanned_entries", fixture.scanned as u64),
        ("moved_objects", fixture.moved as u64),
        ("logical_bytes", (fixture.moved * PAYLOAD) as u64),
        ("copies", 3),
        ("caught_up", if staged { 0 } else { fixture.moved as u64 }),
    ];
    for (field, value) in expected {
        assert_eq!(actual.get(field), Some(&value), "report field {field}");
    }
    Ok(actual)
}

fn main() -> Result<()> {
    let deadline = Instant::now() + Duration::from_secs(120);
    let mut args = env::args_os().skip(1);
    let service = fs::canonicalize(
        args.next()
            .ok_or("usage: growth-index-cost SERVICE [OBJECTS [PAIRS]]")?,
    )?;
    let parse = |raw: Option<std::ffi::OsString>, default| -> Result<u32> {
        match raw {
            Some(raw) => Ok(raw.to_str().ok_or("invalid number")?.parse()?),
            None => Ok(default),
        }
    };
    let objects = parse(args.next(), 4096)?;
    let pairs = parse(args.next(), 1)?;
    if !(256..=32_768).contains(&objects)
        || !objects.is_multiple_of(2)
        || !(1..=5).contains(&pairs)
        || args.next().is_some()
    {
        return Err("expected even OBJECTS in 256..=32768 and PAIRS in 1..=5".into());
    }
    let fixture = Fixture::new(objects)?;
    let mut runs = Vec::new();
    for pair in 1..=pairs {
        for staged in [pair.is_multiple_of(2), !pair.is_multiple_of(2)] {
            check_deadline(deadline)?;
            let scratch = measure::Scratch::new()?;
            let cluster = Cluster::seed(&scratch.path, &fixture, staged, deadline)?;
            let (report, measurement) =
                measure::run(cluster.command(&service), &scratch, deadline)?;
            let report = verify_report(&report, &fixture, staged)?;
            cluster.verify(&fixture, deadline)?;
            runs.push(json!({
                "pair": pair, "profile": if staged { "prefilled" } else { "cold" },
                "growth": report, "process": measurement, "verified": true,
            }));
        }
    }
    println!(
        "{}",
        json!({
            "workload": "growth-index-cost-v1",
            "fixture_sha256": fixture.fingerprint,
            "objects": objects, "payload_bytes_per_object": PAYLOAD, "pairs": pairs, "runs": runs,
        })
    );
    Ok(())
}
