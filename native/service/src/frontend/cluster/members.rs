//! Placement stays fixed across member replacement. A separate durable
//! snapshot lets live single-object repair share the same member fence.
use super::{Frontend, Ports, connect, manifest, read_layout};
use crate::{api, frontend::CapabilitiesClient, incoming};
use sha2::{Digest, Sha256};
use std::{
    collections::HashSet,
    error::Error,
    fs::{self, File},
    io::{Read, Write},
    path::Path,
    time::Duration,
};

type Result<T> = std::result::Result<T, Box<dyn Error>>;
const FILE: &str = "members.v1";
const MAGIC: &[u8] = b"forge-members-v1\0";

pub(super) fn lock(dir: &Path, shared: bool) -> Result<File> {
    let path = dir.join("placement.v1");
    if !path.symlink_metadata()?.is_file() {
        return Err("invalid placement file".into());
    }
    let f = File::open(path)?;
    if shared {
        f.try_lock_shared()?;
    } else {
        f.try_lock()?;
    }
    Ok(f)
}

pub(super) struct Members {
    pub(super) ids: Vec<[u8; 32]>,
    pub(super) generation: u64,
}

impl Members {
    async fn discover(ports: &[Ports]) -> Result<Self> {
        let mut ids = Vec::new();
        for group in connect(ports.to_vec())? {
            for peer in group {
                let mut client =
                    CapabilitiesClient::new(peer.unary_channel()?).max_decoding_message_size(4096);
                let response = tokio::time::timeout(
                    Duration::from_secs(3),
                    client.get_capabilities(api::GetCapabilitiesRequest::default()),
                )
                .await??;
                let id = response
                    .metadata()
                    .get(incoming::REPLICA)
                    .ok_or("expected a standard storage member")?;
                ids.push(crate::parse_hash(id.to_str()?)?);
            }
        }
        Ok(Self { ids, generation: 1 })
    }

    fn encode(&self, ports: &[Ports]) -> Result<Vec<u8>> {
        let mut unique = HashSet::new();
        if self.generation == 0
            || self.ids.len() != ports.len() * 3
            || self
                .ids
                .iter()
                .any(|id| *id == [0; 32] || !unique.insert(*id))
        {
            return Err("invalid or duplicate member identity".into());
        }
        let mut buf = MAGIC.to_vec();
        buf.extend(self.generation.to_le_bytes());
        for id in &self.ids {
            buf.extend(id);
        }
        let checksum = Sha256::new()
            .chain_update(manifest(ports)?)
            .chain_update(&buf)
            .finalize();
        buf.extend(checksum);
        Ok(buf)
    }

    pub(super) fn load(dir: &Path, ports: &[Ports]) -> Result<Self> {
        let path = dir.join(FILE);
        if !path.symlink_metadata()?.is_file() {
            return Err("invalid members file".into());
        }
        let file = File::open(path)?;
        let start = MAGIC.len() + 8;
        let end = start + ports.len() * 3 * 32;
        let mut bytes = Vec::new();
        (&file).take((end + 33) as u64).read_to_end(&mut bytes)?;
        if bytes.len() != end + 32 {
            return Err("invalid membership length".into());
        }
        let generation = u64::from_le_bytes(bytes[MAGIC.len()..start].try_into()?);
        let ids = bytes[start..end].as_chunks::<32>().0.to_vec();
        let members = Self { ids, generation };
        if members.encode(ports)? != bytes {
            return Err("invalid membership checksum or placement".into());
        }
        file.sync_all()?;
        File::open(dir)?.sync_all()?;
        Ok(members)
    }

    // Caller holds the exclusive placement lock. A crash before rename
    // leaves an unreferenced staging file that the next attempt replaces.
    pub(super) fn publish(&self, dir: &Path, ports: &[Ports]) -> Result<()> {
        self.publish_with(dir, ports, File::sync_all)
    }

    fn publish_with(
        &self,
        dir: &Path,
        ports: &[Ports],
        sync: impl Fn(&File) -> std::io::Result<()>,
    ) -> Result<()> {
        let bytes = self.encode(ports)?;
        let staging = dir.join("members.pending");
        match fs::remove_file(&staging) {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(e.into()),
            _ => {}
        }
        let mut file = File::create_new(&staging)?;
        file.write_all(&bytes)?;
        sync(&file)?;
        fs::rename(staging, dir.join(FILE))?;
        sync(&File::open(dir)?)?;
        Ok(())
    }

    pub(super) fn connect(&self, ports: &[Ports]) -> Result<Vec<[Frontend; 3]>> {
        let mut peers = connect(ports.to_vec())?;
        for (peer, id) in peers.iter_mut().flatten().zip(&self.ids) {
            peer.replica = Some(incoming::member_header(id));
        }
        Ok(peers)
    }
}

pub(super) async fn bootstrap(dir: &Path, ports: &[Ports]) -> Result<Members> {
    if !dir.join(FILE).try_exists()? {
        if dir.join("index.v1.redb").try_exists()? || dir.join("payload.v1.seg").try_exists()? {
            return Err(
                "missing membership on an existing cluster, inspect before enrollment".into(),
            );
        }
        Members::discover(ports).await?.publish(dir, ports)?;
    }
    Members::load(dir, ports)
}

pub(crate) async fn enroll(dir: &str) -> Result<()> {
    let root = Path::new(dir);
    let _guard = lock(root, false)?;
    let ports = read_layout(dir)?;
    if root.join(FILE).try_exists()?
        || !root.join("index.v1.redb").is_file()
        || !root.join("payload.v1.seg").is_file()
    {
        return Err("expected a legacy action directory without membership".into());
    }
    let _actions = crate::open_local_store(dir)?;
    Members::discover(&ports).await?.publish(root, &ports)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn replacement_failure_preserves_a_complete_generation() {
        let dir = crate::cas_dir::Dir::new();
        let ports = [[1, 2, 3]];
        let mut members = Members {
            ids: vec![[1; 32], [2; 32], [3; 32]],
            generation: 1,
        };
        members.publish(&dir.0, &ports).unwrap();
        members.generation = 2;
        members.ids[1] = [4; 32];
        for after_rename in [false, true] {
            let result = members.publish_with(&dir.0, &ports, |f| {
                if f.metadata()?.is_dir() == after_rename {
                    return Err(std::io::Error::other("injected sync failure"));
                }
                f.sync_all()
            });
            assert!(result.is_err());
            let found = Members::load(&dir.0, &ports).unwrap();
            assert_eq!(found.generation, if after_rename { 2 } else { 1 });
            assert_eq!(found.ids[1], if after_rename { [4; 32] } else { [2; 32] });
        }
        assert!(Members::load(&dir.0, &[[2, 1, 3]]).is_err());
        let path = dir.0.join(FILE);
        let mut bytes = fs::read(&path).unwrap();
        bytes[MAGIC.len()] ^= 1;
        fs::write(&path, &bytes).unwrap();
        assert!(Members::load(&dir.0, &ports).is_err());
        fs::write(path, b"").unwrap();
        assert!(Members::load(&dir.0, &ports).is_err());
    }
}
