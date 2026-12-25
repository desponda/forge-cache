use super::{Result, api::Digest, require};
use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};
use std::{
    fs::{self, File},
    io::Read,
    path::Path,
    time::Instant,
};

pub(super) const SEED_COUNT: usize = 256;
pub(super) const OBJECT_BYTES: usize = 65_536;
const PARTIAL_COUNT: usize = 48;
const PARTIAL_BYTES: usize = 1024;
pub(super) const PAGE_ROWS: usize = 32;
pub(super) const FAULT_ROWS: usize = 128;
const MASKS: [u8; 6] = [1, 2, 4, 3, 5, 6];
const REPLICATED: u8 = 7;
const FINGERPRINT: &str = "7b2b328f8c820b8942e0f75fb4da4abc259609e91422911c370e61fce7915bb7";

#[path = "../prefill-replay/shake.rs"]
mod shake;

pub(super) struct Blob {
    pub(super) digest: Digest,
    pub(super) bytes: Vec<u8>,
    pub(super) mask: u8,
}

impl Blob {
    fn new(cohort: &str, index: usize, size: usize, mask: u8, fingerprint: &mut Sha256) -> Self {
        let mut bytes = shake::digest(format!("forge-scrub-load-v1/{cohort}/{index}").as_bytes());
        bytes.truncate(size);
        let hash = Sha256::digest(&bytes);
        fingerprint.update(hash);
        Self {
            digest: Digest {
                hash: format!("{hash:x}"),
                size_bytes: size as i64,
            },
            bytes,
            mask,
        }
    }

    pub(super) fn present(&self, owner: usize) -> bool {
        self.mask & (1 << owner) != 0
    }
}

pub(super) struct Fixture {
    pub(super) seed: Vec<Blob>,
    pub(super) partial: Vec<Blob>,
}

impl Fixture {
    pub(super) async fn new() -> Result<Self> {
        let mut fingerprint = Sha256::new();
        let mut seed = Vec::with_capacity(SEED_COUNT);
        for i in 0..SEED_COUNT {
            seed.push(Blob::new(
                "replicated",
                i,
                OBJECT_BYTES,
                REPLICATED,
                &mut fingerprint,
            ));
            tokio::task::yield_now().await;
        }
        let partial = (0..PARTIAL_COUNT)
            .map(|i| {
                Blob::new(
                    "partial",
                    i,
                    PARTIAL_BYTES,
                    MASKS[i % MASKS.len()],
                    &mut fingerprint,
                )
            })
            .collect();
        require(
            format!("{:x}", fingerprint.finalize()) == FINGERPRINT,
            "historical corpus differs",
        )?;
        let fixture = Self { seed, partial };
        let ledger = fixture.ledger();
        require(
            ledger
                .windows(2)
                .all(|pair| pair[0].digest.hash < pair[1].digest.hash),
            "duplicate fixture digest",
        )?;
        require(
            [2, 4]
                .iter()
                .all(|mask| ledger[FAULT_ROWS..].iter().any(|blob| blob.mask == *mask)),
            "missing exclusive post-cursor keys",
        )?;
        Ok(fixture)
    }

    pub(super) fn ledger(&self) -> Vec<&Blob> {
        sorted(self.seed.iter().chain(&self.partial))
    }
}

pub(super) fn sorted<'a>(blobs: impl Iterator<Item = &'a Blob>) -> Vec<&'a Blob> {
    let mut entries: Vec<_> = blobs.collect();
    entries.sort_unstable_by(|a, b| a.digest.hash.cmp(&b.digest.hash));
    entries
}

fn hex_digest(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

pub(super) fn check_page<'a>(
    report: &'a Value,
    entries: &[&Blob],
    ports: [u16; 3],
    done: bool,
    prior: &str,
) -> Result<&'a str> {
    let next = report["next_cursor"]
        .as_str()
        .ok_or("missing scrub cursor")?;
    if done {
        require(next == "done", "expected final scrub cursor")?;
    } else {
        let (scope, hash) = next.split_once(':').ok_or("malformed scrub cursor")?;
        require(
            hex_digest(scope) && entries.last().is_some_and(|blob| blob.digest.hash == hash),
            "scrub cursor lacks the expected last digest",
        )?;
    }
    let replicas: Vec<_> = ports.iter().enumerate().map(|(owner, port)| {
        let verified = entries.iter().filter(|blob| blob.present(owner)).count();
        json!({"port": port, "verified": verified, "missing": entries.len() - verified, "corrupt": 0})
    }).collect();
    let findings: Vec<_> = entries.iter().filter(|blob| blob.mask != REPLICATED).map(|blob| {
        let missing: Vec<_> = ports.iter().enumerate()
            .filter_map(|(i, port)| (!blob.present(i)).then_some(port)).collect();
        json!({"hash": blob.digest.hash, "size": blob.bytes.len(), "missing_ports": missing, "corrupt_ports": []})
    }).collect();
    let logical: usize = entries.iter().map(|blob| blob.bytes.len()).sum();
    let expected = json!({
        "version": 1, "generation": "1", "group": 0, "scanned": entries.len(),
        "checked": entries.len(), "historical": 0, "logical_bytes": logical,
        "replicas": replicas, "findings": findings, "next_cursor": next,
    });
    if report != &expected {
        return Err(
            format!("scrub report differs for {prior}: expected {expected}, got {report}").into(),
        );
    }
    Ok(next)
}

#[derive(Debug, PartialEq, Eq)]
pub(super) struct Capture {
    names: Vec<Vec<std::ffi::OsString>>,
    digests: Vec<[u8; 32]>,
}

pub(super) fn capture(owners: &[&Path], action: &Path, deadline: Instant) -> Result<Capture> {
    let mut names = Vec::new();
    let mut digests = Vec::new();
    let mut buffer = vec![0; 64 << 10];
    for (i, dir) in owners.iter().copied().chain([action]).enumerate() {
        let mut listing = fs::read_dir(dir)?
            .take(33)
            .map(|entry| entry.map(|file| file.file_name()))
            .collect::<std::io::Result<Vec<_>>>()?;
        require(listing.len() <= 32, "too many files in a fixture directory")?;
        listing.sort_unstable();
        names.push(listing);
        let files = if i == owners.len() { 4 } else { 2 };
        for name in [
            "payload.v1.seg",
            "index.v1.redb",
            "placement.v1",
            "members.v1",
        ]
        .into_iter()
        .take(files)
        {
            let mut reader = File::open(dir.join(name))?.take((64 << 20) + 1);
            let mut hash = Sha256::new();
            loop {
                require(
                    Instant::now() < deadline,
                    "scrub fixture deadline during file capture",
                )?;
                let read = reader.read(&mut buffer)?;
                if read == 0 {
                    break;
                }
                require(reader.limit() > 0, "fixture file exceeded 64 MiB")?;
                hash.update(&buffer[..read]);
            }
            digests.push(hash.finalize().into());
        }
    }
    Ok(Capture { names, digests })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn report_binds_findings_and_cursor_to_ledger() {
        let item = Blob::new("partial", 0, PARTIAL_BYTES, 2, &mut Sha256::new());
        let hash = &item.digest.hash;
        let next = format!("{}:{hash}", "a".repeat(64));
        let report = json!({
            "version": 1, "generation": "1", "group": 0, "scanned": 1, "checked": 1,
            "historical": 0, "logical_bytes": 1024, "next_cursor": next,
            "replicas": [
                {"port": 1, "verified": 0, "missing": 1, "corrupt": 0},
                {"port": 2, "verified": 1, "missing": 0, "corrupt": 0},
                {"port": 3, "verified": 0, "missing": 1, "corrupt": 0},
            ],
            "findings": [{"hash": hash, "size": 1024, "missing_ports": [1, 3], "corrupt_ports": []}],
        });
        assert!(check_page(&report, &[&item], [1, 2, 3], false, "start").is_ok());
        assert!(check_page(&report, &[&item], [1, 3, 2], false, "start").is_err());
        let mut wrong = report.clone();
        wrong["next_cursor"] = json!(format!("{}:{}", "a".repeat(64), "b".repeat(64)));
        assert!(check_page(&wrong, &[&item], [1, 2, 3], false, "start").is_err());
        assert!(check_page(&report, &[&item], [1, 2, 3], true, "start").is_err());
    }
}
