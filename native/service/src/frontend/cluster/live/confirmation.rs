//! A same-host reader may have skipped the entire append. Cache one exact
//! confirmation after the database receipt commits. This hint never affects
//! admission, recovery or publication, and a missing hint costs a live probe.
use rustix::fs::{Mode, OFlags, open};
use sha2::{Digest, Sha256};
use std::{
    fs::{self, File},
    io::{self, Read, Write},
    os::unix::fs::MetadataExt,
    path::Path,
};

const CURRENT: &str = "members.serving";
const PENDING: &str = "members.serving.pending";

fn stamp(root: &Path, action: &str, follower: &str) -> io::Result<[u8; 32]> {
    let meta = fs::symlink_metadata(root.join("members.v1"))?;
    Ok(Sha256::new()
        .chain_update(b"forge-live-read-v1\0")
        .chain_update(action.as_bytes())
        .chain_update(follower.as_bytes())
        .chain_update(meta.dev().to_le_bytes())
        .chain_update(meta.ino().to_le_bytes())
        .finalize()
        .into())
}

// The caller still holds the exclusive placement lock. All edges restart
// with the host and must then contact the authority, so this cache needs
// neither a storage-format migration nor another durability barrier.
pub(super) fn publish(root: &Path, action: &str, follower: &str) -> io::Result<()> {
    let bytes = stamp(root, action, follower)?;
    let stage = root.join(PENDING);
    match fs::remove_file(&stage) {
        Ok(()) => (),
        Err(e) if e.kind() == io::ErrorKind::NotFound => (),
        Err(e) => return Err(e),
    }
    File::create_new(&stage)?.write_all(&bytes)?;
    fs::rename(stage, root.join(CURRENT))
}

pub(super) fn matches(root: &Path, action: &str, follower: &str) -> bool {
    let read = || -> io::Result<bool> {
        let mut file = File::from(open(
            root.join(CURRENT),
            OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NOFOLLOW | OFlags::NONBLOCK,
            Mode::empty(),
        )?);
        let metadata = file.metadata()?;
        if !metadata.is_file() || metadata.len() != 32 {
            return Ok(false);
        }
        let mut value = [0u8; 32];
        file.read_exact(&mut value)?;
        Ok(value == stamp(root, action, follower)?)
    };
    read().unwrap_or(false)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cas_dir::Dir;

    #[test]
    fn confirmation_is_exact_and_does_not_survive_replacing_membership() {
        let dir = Dir::new();
        let root = &dir.0;
        let members = root.join("members.v1");
        fs::write(&members, b"committed").unwrap();
        assert!(!matches(root, "a", "f"));
        publish(root, "a", "f").unwrap();
        assert!(matches(root, "a", "f"));
        assert!(!matches(root, "b", "f"));
        assert!(!matches(root, "a", "g"));
        let next = root.join("next");
        fs::write(&next, b"committed").unwrap();
        fs::rename(next, members).unwrap();
        assert!(!matches(root, "a", "f"));
        fs::write(root.join(PENDING), b"interrupted").unwrap();
        publish(root, "b", "f").unwrap();
        assert!(matches(root, "b", "f"));
        for size in [0, 31, 32, 33, 4096] {
            fs::write(root.join(CURRENT), vec![0; size]).unwrap();
            assert!(!matches(root, "b", "f"));
        }
    }
}
