//! The placement file names the only valid destination for every digest.
//! Its checksum is also recorded in the action store. Never infer a new
//! layout by looking at the subset of owners currently reachable.
use super::{Frontend, Placement, Result, api, connect_owner, incoming};
use crate::frontend::CapabilitiesClient;
use forge_service::store::OBJECT_LIMIT;
use sha2::{Digest, Sha256};
use std::{
    collections::HashSet,
    fs::{self, File},
    io::Read,
    path::Path,
    time::Duration,
};

const MAGIC: &str = "forge-disposable-sha256-v1";
const MAX_MANIFEST: usize = 1024;
type Pin = [u8; 32];

#[derive(Debug, PartialEq)]
pub(super) struct Roster(Vec<(u16, Pin)>);

impl Roster {
    fn checked(entries: Vec<(u16, Pin)>) -> Result<Self> {
        Placement::initial(entries.len())?;
        let mut ports = HashSet::new();
        let mut pins = HashSet::new();
        for &(port, pin) in &entries {
            if port == 0 || pin == [0; 32] || !ports.insert(port) || !pins.insert(pin) {
                return Err(
                    "expected distinct, nonzero storage ports and member identities".into(),
                );
            }
        }
        Ok(Self(entries))
    }

    pub(super) fn len(&self) -> usize {
        self.0.len()
    }

    pub(super) fn contains_port(&self, port: u16) -> bool {
        self.0.iter().any(|&(p, _)| p == port)
    }

    fn encode(&self) -> Result<String> {
        use std::fmt::Write;
        let mut body = format!("{MAGIC}\n");
        for (port, pin) in &self.0 {
            writeln!(body, "{port} {}", incoming::member_header(pin).to_str()?)?;
        }
        let sum = Sha256::digest(body.as_bytes());
        writeln!(body, "sha256 {sum:x}")?;
        Ok(body)
    }

    pub(super) fn fingerprint(&self) -> Result<Pin> {
        Ok(Sha256::digest(self.encode()?.as_bytes()).into())
    }

    fn parse(text: &str) -> Result<Self> {
        let mut lines = text.lines();
        if text.len() > MAX_MANIFEST || lines.next() != Some(MAGIC) {
            return Err("expected a disposable cache placement".into());
        }
        lines
            .next_back()
            .ok_or("missing disposable placement checksum")?;
        let mut entries = Vec::new();
        for row in lines {
            let (port, id) = row
                .split_once(' ')
                .ok_or("malformed disposable placement")?;
            entries.push((port.parse()?, crate::parse_hash(id)?));
        }
        let roster = Self::checked(entries)?;
        if roster.encode()? != text {
            return Err("changed or incomplete disposable placement".into());
        }
        Ok(roster)
    }

    pub(super) fn load(root: &Path) -> Result<Self> {
        if !root.symlink_metadata()?.is_dir() {
            return Err("expected the original disposable action directory".into());
        }
        let mut text = String::new();
        super::super::members::lock(root, true)?
            .take(MAX_MANIFEST as u64 + 1)
            .read_to_string(&mut text)?;
        Self::parse(&text)
    }

    pub(super) fn connect(&self) -> Result<Vec<Frontend>> {
        let mut peers: Vec<Frontend> = Vec::with_capacity(self.len());
        for &(port, pin) in &self.0 {
            let owner = connect_owner(port)?;
            let mut peer = match peers.first() {
                None => Frontend::new(owner, false),
                Some(first) => Frontend {
                    owner,
                    ..first.clone()
                },
            };
            peer.replica = Some(incoming::member_header(&pin));
            peers.push(peer);
        }
        Ok(peers)
    }

    pub(super) async fn create(dir: &str, ports: &[String]) -> Result<()> {
        Placement::initial(ports.len())?;
        let mut ordered = Vec::new();
        for value in ports {
            let port = value.parse::<u16>()?;
            if port == 0 || port.to_string() != *value || ordered.contains(&port) {
                return Err("expected distinct nonzero storage ports".into());
            }
            ordered.push(port);
        }
        let mut entries = Vec::with_capacity(ordered.len());
        for port in ordered {
            let peer = Frontend::new(connect_owner(port)?, false);
            let pin = discover(&peer).await?;
            entries.push((port, pin));
        }
        let roster = Self::checked(entries)?;
        let root = Path::new(dir);
        if !root.try_exists()? {
            fs::create_dir(root)?;
        }
        if !root.symlink_metadata()?.is_dir() {
            return Err("expected a fresh disposable action directory".into());
        }
        let guard = File::open(root)?;
        guard.try_lock()?;
        if fs::read_dir(root)?.next().is_some() {
            return Err("disposable-init requires an empty action directory".into());
        }
        // placement.v1 also prevents a storage process from opening this
        // action directory. Interrupted initialization stays unusable until
        // both the manifest and its database receipt have committed.
        super::super::bind_manifest(root, roster.encode()?, File::sync_all)?;
        let mut store = crate::open_local_store_mode(dir, false)?;
        store.accept_placement(1, roster.fingerprint()?)?;
        guard.sync_all()?;
        let parent = root
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        File::open(parent)?.sync_all()?;
        Ok(())
    }
}

async fn discover(peer: &Frontend) -> Result<Pin> {
    let mut client = CapabilitiesClient::new(peer.unary_channel()?).max_decoding_message_size(4096);
    let response = tokio::time::timeout(
        Duration::from_secs(3),
        client.get_capabilities(api::GetCapabilitiesRequest::default()),
    )
    .await??;
    let metadata = response.metadata();
    let ids = metadata.get_all(incoming::REPLICA);
    let mut ids = ids.iter();
    let id = ids.next().ok_or("expected a standard storage member")?;
    if ids.next().is_some()
        || metadata.contains_key(incoming::LARGE_REPLICA)
        || response
            .get_ref()
            .cache_capabilities
            .as_ref()
            .map(|cache| cache.max_cas_blob_size_bytes)
            != Some(OBJECT_LIMIT as i64)
    {
        return Err("expected one standard owner identity and the standard CAS limit".into());
    }
    Ok(crate::parse_hash(id.to_str()?)?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bounded_canonical_roster_binds_order_and_volume_identity() -> Result<()> {
        for n in [1, 2, 4, 8] {
            let roster = Roster::checked((1..=n).map(|i| (65000 + i, [i as u8; 32])).collect())?;
            let text = roster.encode()?;
            assert!(text.len() <= MAX_MANIFEST);
            assert_eq!(Roster::parse(&text)?, roster);
            assert!(Roster::parse(&text.replace("65001", "65050")).is_err());
            assert!(Roster::parse(&text.replace("65001", "065001")).is_err());
            assert!(Roster::parse(&text.replace("0101", "0303")).is_err());
            assert!(Roster::parse(text.trim_end()).is_err());
            assert!(Roster::parse(&(text + "\n")).is_err());
            if n > 1 {
                let mut reverse = Roster(roster.0.clone());
                reverse.0.reverse();
                assert_ne!(reverse.fingerprint()?, roster.fingerprint()?);
            }
        }
        Ok(())
    }

    #[test]
    fn rejects_aliases_and_invalid_counts() {
        let one = (9, [1; 32]);
        assert!(Roster::checked(vec![]).is_err());
        assert!(Roster::checked(vec![(9, [0; 32])]).is_err());
        assert!(Roster::checked(vec![(0, [1; 32])]).is_err());
        assert!(Roster::checked(vec![one, (10, one.1)]).is_err());
        assert!(Roster::checked(vec![one, (9, [2; 32])]).is_err());
        assert!(Roster::checked(vec![one, (10, [2; 32]), (11, [3; 32])]).is_err());
        assert!(Roster::parse(&"x".repeat(MAX_MANIFEST + 1)).is_err());
    }
}
