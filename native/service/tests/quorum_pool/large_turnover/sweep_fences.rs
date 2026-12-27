//! Real-voter refusal cases. Direct owner uploads model leftover local
//! manifests without spending a protected retirement's 60-second grace.
use super::*;
use forge_service::store::{LARGE_INDEX_FILE, LARGE_OBJECT_LIMIT, STORE_SEGMENT_FILE};
use sha2::Digest as _;
use std::{
    collections::BTreeMap,
    io::{Read as _, Write as _},
    os::unix::fs::MetadataExt as _,
};

#[derive(Debug, PartialEq, Eq)]
struct FileState {
    len: u64,
    blocks: u64,
    sha256: [u8; 32],
}

fn owner_files(dir: &Path) -> Result<BTreeMap<std::ffi::OsString, FileState>> {
    let mut files = BTreeMap::new();
    let mut buffer = [0u8; FRAME];
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        assert!(
            entry.file_type()?.is_file(),
            "unexpected owner file {entry:?}"
        );
        assert!(files.len() < 16, "unexpected owner directory growth");
        let file = fs::File::open(entry.path())?;
        let metadata = file.metadata()?;
        assert!(metadata.len() < 72 << 20, "fixture owner file too large");
        let mut reader = file.take(metadata.len() + 1);
        let mut hash = Sha256::new();
        let mut total = 0;
        loop {
            let count = reader.read(&mut buffer)?;
            if count == 0 {
                break;
            }
            total += count as u64;
            hash.update(&buffer[..count]);
        }
        assert_eq!(total, metadata.len(), "owner file changed during sampling");
        files.insert(
            entry.file_name(),
            FileState {
                len: total,
                blocks: metadata.blocks(),
                sha256: hash.finalize().into(),
            },
        );
    }
    for required in [LARGE_INDEX_FILE, STORE_SEGMENT_FILE] {
        assert!(files.contains_key(std::ffi::OsStr::new(required)));
    }
    Ok(files)
}

fn catalog_rows(voters: &Voters) -> Result<Value> {
    let snapshot: Value = serde_json::from_slice(&voters.snapshot()?)?;
    let rows = snapshot["kvs"].as_array().expect("catalog rows");
    assert_eq!(snapshot["count"], rows.len());
    assert!(!rows.is_empty() && rows.len() < 12);
    Ok(snapshot["kvs"].clone())
}

struct Target<'a> {
    config: &'a Path,
    port: u16,
    dir: &'a Path,
}

impl Target<'_> {
    fn command(&self, revision: i64) -> Command {
        let mut command = operator("quorum-large-sweep");
        command
            .arg(self.config)
            .arg("1")
            .arg(revision.to_string())
            .arg(self.port.to_string())
            .arg(self.dir);
        command
    }

    fn rejects(
        &self,
        voters: &Voters,
        revision: i64,
        args: impl IntoIterator<Item = impl AsRef<std::ffi::OsStr>>,
    ) -> Result<()> {
        let files = owner_files(self.dir)?;
        let rows = catalog_rows(voters)?;
        let mut command = self.command(revision);
        command.args(args);
        let output = process::output(&mut command, START, CAPTURE)?;
        assert_eq!(output.status.code(), Some(1), "{command:?}: {output:?}");
        assert!(output.stdout.is_empty(), "{command:?}: {output:?}");
        assert_eq!(owner_files(self.dir)?, files, "{command:?}");
        assert_eq!(catalog_rows(voters)?, rows, "{command:?}");
        Ok(())
    }
}

fn active(config: &Path, groups: [[u16; 3]; 2], objects: u64) -> Result<Value> {
    let state = report(operator("quorum-status").arg(config))?;
    assert_eq!(state["state"], "active");
    assert_eq!(state["generation"], 1);
    assert_eq!(state["groups"], json!(groups));
    assert_eq!(state["acks"], 2);
    assert_eq!(state["objects"], objects);
    assert_eq!(state["repairs"], 0);
    Ok(state)
}

fn revision(state: &Value) -> i64 {
    state["revision"]
        .as_i64()
        .filter(|&value| value > 0)
        .unwrap()
}

// Initially the two equal groups alternate 16-bit buckets. The low bit
// of the first digest byte decides the group before any append.
fn group(digest: &Digest) -> usize {
    usize::from(u8::from_str_radix(&digest.hash[..2], 16).unwrap() & 1)
}

fn blob_in_group(label: &str, wanted: usize) -> rpc::Blob {
    (0..32)
        .map(|i| rpc::Blob::new(format!("{label}-{i}").into_bytes()))
        .find(|blob| group(&blob.digest) == wanted)
        .expect("fixture digest for the requested group")
}

fn args(digest: &Digest) -> [String; 2] {
    [digest.hash.clone(), digest.size_bytes.to_string()]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires trusted local etcd and etcdctl on Linux with disposable scratch"]
async fn large_sweep_fences_refuse_without_changing_owner_or_catalog() -> Result<()> {
    timeout(Duration::from_secs(120), exercise_sweep_fences()).await?
}

async fn exercise_sweep_fences() -> Result<()> {
    let root = TestRoot::new()?;
    let voters = Voters::start(&root).await?;
    let mut owners = Vec::with_capacity(6);
    let mut dirs = Vec::with_capacity(6);
    for slot in 0..6 {
        let dir = root.store(&format!("sweep-owner-{slot}"))?;
        let mut command = root.owner(&dir, 0);
        command
            .env("TOKIO_WORKER_THREADS", "2")
            .env("FORGE_LARGE_BLOBS", "1")
            .env("FORGE_LARGE_INVENTORY", "1")
            .env("FORGE_MAX_BYTES", (64 << 20).to_string())
            .env("FORGE_MAX_PARTS", "4096");
        owners.push(root.start(command, START)?);
        dirs.push(dir);
    }
    let groups = std::array::from_fn(|g| {
        std::array::from_fn(|slot| owners[g * 3 + slot].ready.address.port())
    });
    let config = root.path().join("large-sweep.conf");
    assert!(
        run(
            operator("quorum-init-large").arg(&config).args([
                voters.ports(),
                triple(groups[0]),
                triple(groups[1])
            ]),
            START,
        )?
        .is_empty()
    );
    let bootstrap = fs::read(&config)?;
    let mut router = root.start(
        {
            let mut command = operator("quorum-router");
            command.arg(&config).arg("0").env(
                "FORGE_CLUSTER_SPOOL_DIR",
                root.store("sweep-router-spool")?.canonicalize()?,
            );
            command
        },
        START,
    )?;

    let orphan = large(19);
    let expected_group = group(&orphan);
    let other_group = 1 - expected_group;
    let target_slot = expected_group * 3;
    let other_slot = other_group * 3;
    for slot in [target_slot, other_slot] {
        let direct = channel(owners[slot].ready.address).await?;
        write(&direct, &orphan, 19, "sweep-orphan").await?;
        read(&direct, &orphan, Some(19)).await?;
    }

    let retained = blob_in_group("sweep-retained", expected_group);
    rpc::Client::connect(&router)
        .await?
        .put(&[&retained])
        .await?;
    let initial = active(&config, groups, 1)?;
    let base_revision = revision(&initial);
    let kept = receipts(&config, base_revision)?;
    assert_eq!(kept.len(), 1);
    let kept_row = receipt(&kept, &retained.digest);

    for slot in [target_slot, other_slot] {
        assert!(owners[slot].terminate(START)?.status.success());
    }
    let owner = Target {
        config: &config,
        port: groups[expected_group][0],
        dir: &dirs[target_slot],
    };
    let other = Target {
        config: &config,
        port: groups[other_group][0],
        dir: &dirs[other_slot],
    };
    let wrong_pin = Target {
        dir: other.dir,
        ..owner
    };

    // Valid local data and a valid absence candidate cannot bypass the v5 gate.
    assert!(initial.get("receipt_serial").is_none());
    owner.rejects(&voters, base_revision, args(&orphan))?;
    assert_eq!(
        run(&mut mutation(&config, "protect", base_revision), START)?,
        b"protected grace_seconds=60\n"
    );
    let protected = active(&config, groups, 1)?;
    let enabled = revision(&protected);
    assert!(enabled > base_revision);
    assert_eq!(protected["receipt_serial"], 1);
    owner.rejects(&voters, base_revision, args(&orphan))?;
    other.rejects(&voters, enabled, args(&orphan))?;
    // Even a locally absent digest in another group invalidates the whole
    // cohort. The valid local orphan must survive alongside an unchanged CONFIG.
    let foreign = blob_in_group("other-group-missing", other_group);
    owner.rejects(
        &voters,
        enabled,
        args(&orphan).into_iter().chain(args(&foreign.digest)),
    )?;
    // Normal large-store recovery could trim these unpublished bytes.
    // A foreign identity must be refused before any recovery cut.
    {
        let mut segment = fs::OpenOptions::new()
            .append(true)
            .open(other.dir.join(STORE_SEGMENT_FILE))?;
        segment.write_all(b"abandoned foreign upload")?;
        segment.sync_data()?;
    }
    wrong_pin.rejects(&voters, enabled, args(&orphan))?;

    owner.rejects(
        &voters,
        enabled,
        args(&orphan).into_iter().chain(args(&retained.digest)),
    )?;
    let too_large = (LARGE_OBJECT_LIMIT + 1).to_string();
    let wrong_size = (orphan.size_bytes - 1).to_string();
    for invalid in ["0", too_large.as_str(), wrong_size.as_str()] {
        owner.rejects(&voters, enabled, [orphan.hash.as_str(), invalid])?;
    }
    owner.rejects(&voters, enabled, [orphan.hash.as_str()])?;
    owner.rejects(
        &voters,
        enabled,
        args(&orphan).into_iter().chain(args(&orphan)),
    )?;

    owner.rejects(
        &voters,
        enabled,
        (1..=17).flat_map(|i| [format!("{expected_group:02x}{i:062x}"), "1".into()]),
    )?;

    mark(&config, enabled, kept_row)?;
    let marked = active(&config, groups, 1)?;
    assert_eq!(marked["marked_receipts"], json!([kept_row]));
    owner.rejects(&voters, revision(&marked), args(&orphan))?;
    assert_eq!(
        run(&mut mutation(&config, "cancel", revision(&marked)), START)?,
        b"cancelled\n"
    );
    let unmarked = active(&config, groups, 1)?;
    assert_eq!(unmarked["marked_receipts"], json!([]));
    let current = revision(&unmarked);

    let survivor = target_slot + 1;
    assert!(owners[survivor].terminate(START)?.status.success());
    owner.rejects(&voters, current, args(&orphan))?;
    assert_eq!(receipts(&config, current)?, kept);
    assert_eq!(fs::read(&config)?, bootstrap);

    // A successful no-op with both survivors restored distinguishes these
    // refusals from an unavailable command or a broken shared-large fixture.
    let mut reopen = root.owner(&dirs[survivor], groups[expected_group][1]);
    reopen
        .env("FORGE_LARGE_BLOBS", "1")
        .env("FORGE_LARGE_INVENTORY", "1")
        .env("FORGE_REQUIRE_EXISTING_STORE", "1")
        .env("FORGE_MAX_BYTES", (64 << 20).to_string())
        .env("FORGE_MAX_PARTS", "4096");
    owners[survivor] = root.start(reopen, START)?;
    let missing = blob_in_group("sweep-never-uploaded", expected_group);
    run(
        owner
            .command(current)
            .arg(&missing.digest.hash)
            .arg(LARGE_OBJECT_LIMIT.to_string()),
        START,
    )?;
    let after = revision(&active(&config, groups, 1)?);
    assert!(
        after > current,
        "eligible no-op did not establish the absence fence"
    );
    assert_eq!(receipts(&config, after)?, kept);
    assert_eq!(fs::read(&config)?, bootstrap);

    assert!(router.terminate(START)?.status.success());
    for (slot, mut process) in owners.into_iter().enumerate() {
        if slot != target_slot && slot != other_slot {
            assert!(process.terminate(START)?.status.success());
        }
    }
    voters.stop().await;
    Ok(())
}
