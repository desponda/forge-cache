use super::{
    Fixture, Result,
    rpc::{Blob, Client, digest, expect_code},
};
use crate::wire::build::bazel::remote::execution::v2::ActionResult;
use std::{ffi::OsStr, fs, path::Path, time::Duration};
use tonic::Code;

const ACTION: &[u8] = b"space-fixture";
const NEW_ACTION: &[u8] = b"new-action";
const BLOCK: usize = 4096;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parked_index_is_restored_after_a_failed_check() {
        let root = crate::support::TestRoot::new().unwrap();
        let index = root.path().join("index.v1.redb");
        fs::write(&index, b"original index").unwrap();
        let parked = ParkedIndex::new(&index).unwrap();
        assert!(!index.exists());
        assert_eq!(fs::read(&parked.parked).unwrap(), b"original index");
        drop(parked);
        assert_eq!(fs::read(&index).unwrap(), b"original index");
        assert!(!index.with_extension("redb.parked").exists());
    }

    #[test]
    fn distinguishes_query_fault_quota_refusal_and_unexpected_success() {
        let internal = || Err::<(), _>(tonic::Status::internal("filesystem query failed"));
        let reserve = || Err::<(), _>(tonic::Status::resource_exhausted("insufficient space"));
        assert!(expect_code(internal(), Code::Internal).is_ok());
        assert!(expect_code(reserve(), Code::ResourceExhausted).is_ok());
        assert!(expect_code(reserve(), Code::Internal).is_err());
        assert!(expect_code(internal(), Code::ResourceExhausted).is_err());
        assert!(expect_code(Ok(()), Code::ResourceExhausted).is_err());
    }
}

struct ParkedIndex<'a> {
    index: &'a Path,
    parked: std::path::PathBuf,
    active: bool,
}

impl<'a> ParkedIndex<'a> {
    fn new(index: &'a Path) -> Result<Self> {
        let parked = index.with_extension("redb.parked");
        if parked.try_exists()? {
            return Err("parked fixture index already exists".into());
        }
        fs::rename(index, &parked)?;
        Ok(Self {
            index,
            parked,
            active: true,
        })
    }

    fn restore(mut self) -> Result<()> {
        fs::rename(&self.parked, self.index)?;
        self.active = false;
        Ok(())
    }
}

impl Drop for ParkedIndex<'_> {
    fn drop(&mut self) {
        if self.active {
            let _ = fs::rename(&self.parked, self.index);
        }
    }
}

fn roles(fixture: &Fixture) -> Result<()> {
    let dir = fixture.root.store("role-rejections")?;
    let frontend = ["frontend", "1", "0"].map(OsStr::new);
    let router = [
        OsStr::new("cluster"),
        dir.as_os_str(),
        OsStr::new("0"),
        OsStr::new("1,2,3"),
    ];
    for (args, diagnostic) in [
        (
            &frontend[..],
            "FORGE_MIN_FREE_BYTES applies only to storage",
        ),
        (
            &router,
            "FORGE_MIN_FREE_BYTES is unsupported on cluster routers",
        ),
    ] {
        for reserve in ["1", "0", ""] {
            let output = fixture.capture(
                args,
                &[("FORGE_MIN_FREE_BYTES", reserve)],
                Duration::from_secs(5),
            )?;
            output.require_code(1)?;
            if !output.stdout.is_empty() || !output.stderr.contains(diagnostic) {
                return Err(format!("{args:?} with reserve {reserve:?}: {output:?}").into());
            }
        }
    }
    if fs::read_dir(dir)?.next().is_some() {
        return Err("role rejection created fixture state".into());
    }
    println!("Frontend and cluster router rejected the owner reserve setting before startup");
    Ok(())
}

fn same_segment(segment: &Path, expected: &[u8]) -> Result<()> {
    use std::io::Read;
    let mut data = Vec::new();
    fs::File::open(segment)?
        .take((4 * BLOCK + 1) as u64)
        .read_to_end(&mut data)?;
    if data != expected {
        return Err("failed reserve check changed the segment".into());
    }
    Ok(())
}

fn exit_code(action: ActionResult, expected: i32) -> Result<()> {
    if action.exit_code != expected {
        return Err(format!(
            "expected cached action exit code {expected}, got {}",
            action.exit_code
        )
        .into());
    }
    Ok(())
}

async fn exercise_owner(fixture: &Fixture, policy: &str, blocks: usize) -> Result<()> {
    let dir = fixture.root.store(policy)?;
    let start = |reserve: Option<&str>| {
        let mut cmd = fixture.command();
        cmd.arg(&dir)
            .arg("0")
            .env("FORGE_RETENTION", policy)
            .env("FORGE_MAX_BYTES", (blocks * BLOCK + 2).to_string())
            .env("FORGE_MAX_OBJECTS", "16")
            .env("FORGE_MAX_PARTS", "16");
        if let Some(reserve) = reserve {
            cmd.env("FORGE_MIN_FREE_BYTES", reserve);
        }
        fixture.start(cmd)
    };
    let [first, second, incoming] = [1, 2, 3].map(|n| Blob::new(vec![n; BLOCK]));
    let keep = [&first, &second];
    let missed = [&incoming];
    let key = digest(ACTION);
    let new_key = digest(NEW_ACTION);
    let before = ActionResult {
        exit_code: 1,
        ..Default::default()
    };
    let after = ActionResult {
        exit_code: 2,
        ..Default::default()
    };
    let segment = dir.join("payload.v1.seg");

    let owner = start(None)?;
    let client = Client::connect(&owner).await?;
    client.put(&keep).await?;
    exit_code(client.update(&key, &before).await?, 1)?;
    drop(client);
    super::stop(owner).await?;
    let original = [first.bytes.as_slice(), second.bytes.as_slice()].concat();
    same_segment(&segment, &original)?;

    let owner = start(Some(&u64::MAX.to_string()))?;
    let client = Client::connect(&owner).await?;
    client.verify(&keep, &missed).await?;
    exit_code(client.action(&key).await?, 1)?;
    expect_code(client.batch(&missed).await, Code::ResourceExhausted)?;
    expect_code(client.write(&incoming).await, Code::ResourceExhausted)?;
    expect_code(client.update(&key, &after).await, Code::ResourceExhausted)?;
    expect_code(
        client.update(&new_key, &ActionResult::default()).await,
        Code::ResourceExhausted,
    )?;
    exit_code(client.update(&key, &before).await?, 1)?;
    expect_code(client.action(&new_key).await, Code::NotFound)?;
    client.verify(&keep, &missed).await?;
    exit_code(client.action(&key).await?, 1)?;
    same_segment(&segment, &original)?;
    drop(client);
    super::stop(owner).await?;

    let owner = start(Some("1"))?;
    let client = Client::connect(&owner).await?;
    let index = dir.join("index.v1.redb");
    let parked = ParkedIndex::new(&index)?;
    // The owner still holds the index inode while a pathname-based space query fails.
    client.verify(&keep, &missed).await?;
    expect_code(client.batch(&missed).await, Code::Internal)?;
    expect_code(client.update(&key, &after).await, Code::Internal)?;
    parked.restore()?;
    exit_code(client.action(&key).await?, 1)?;
    exit_code(client.update(&key, &after).await?, 2)?;
    exit_code(client.action(&key).await?, 2)?;
    same_segment(&segment, &original)?;
    drop(client);
    super::stop(owner).await?;

    let owner = start(Some("0"))?;
    let client = Client::connect(&owner).await?;
    client.put(&missed).await?;
    if policy == "off" {
        client.verify(&[&first, &second, &incoming], &[]).await?;
    } else {
        // Preserve the FIFO fixture's assertion on the newly admitted object.
        client.verify(&missed, &[]).await?;
    }
    drop(client);
    super::stop(owner).await
}

pub(super) async fn exercise(fixture: &Fixture) -> Result<()> {
    roles(fixture)?;
    for (policy, blocks) in [("off", 4), ("fifo", 2)] {
        exercise_owner(fixture, policy, blocks)
            .await
            .map_err(|error| format!("retention {policy}: {error}"))?;
    }
    println!(
        "Native owner reserve passed low-space and query-error checks, seeded reads, default and recovery"
    );
    Ok(())
}
