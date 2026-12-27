//! The placement file names the only valid destination for every digest.
//! Its checksum is also recorded in the action store. Never infer a new
//! layout by looking at the subset of owners currently reachable.
use super::{Frontend, Placement, Result, api, connect_owner, incoming};
use forge_service::store::OBJECT_LIMIT;
use sha2::{Digest, Sha256};
use std::{
    collections::HashSet,
    fs::{self, File},
    io::{Read, Seek},
    path::Path,
    time::Duration,
};

const MAGIC: &str = "forge-disposable-sha256-v1";
const REPLACEMENT_MAGIC: &str = "forge-disposable-sha256-v2";
const MAX_MANIFEST: usize = 32 << 10;
pub(super) const MAX_REPLACEMENTS: usize = 256;
pub(super) type Pin = [u8; 32];

#[derive(Clone, Debug, PartialEq)]
pub(super) struct Roster {
    entries: Vec<(u16, Pin)>,
    retired: Vec<(usize, Pin)>,
}

impl Roster {
    pub(super) fn checked(entries: Vec<(u16, Pin)>) -> Result<Self> {
        Self::with_history(entries, Vec::new())
    }

    fn with_history(entries: Vec<(u16, Pin)>, retired: Vec<(usize, Pin)>) -> Result<Self> {
        Placement::initial(entries.len())?;
        if retired.len() > MAX_REPLACEMENTS {
            return Err("disposable replacement history is full".into());
        }
        let mut ports = HashSet::new();
        let mut pins = HashSet::new();
        for &(port, pin) in &entries {
            if port == 0 || pin == [0; 32] || !ports.insert(port) || !pins.insert(pin) {
                return Err(
                    "expected distinct, nonzero storage ports and member identities".into(),
                );
            }
        }
        // Every prior identity must be globally distinct. Restoring the
        // retired pins in reverse order then reconstructs valid predecessors.
        for &(slot, pin) in &retired {
            if slot >= entries.len() || pin == [0; 32] || !pins.insert(pin) {
                return Err("invalid disposable replacement history".into());
            }
        }
        Ok(Self { entries, retired })
    }

    pub(super) fn generation(&self) -> u64 {
        1 + self.retired.len() as u64
    }

    pub(super) fn member(&self, slot: usize) -> Option<(u16, Pin)> {
        self.entries.get(slot).copied()
    }

    pub(super) fn next(&self, slot: usize, old: Pin, new: Pin) -> Result<Self> {
        if self.retired.len() == MAX_REPLACEMENTS {
            return Err("disposable replacement history is full".into());
        }
        let (port, current) = self.member(slot).ok_or("invalid disposable owner slot")?;
        if old != current {
            return Err("old pin does not match the current disposable owner".into());
        }
        if new == [0; 32]
            || self.entries.iter().any(|&(_, pin)| pin == new)
            || self.retired.iter().any(|&(_, pin)| pin == new)
        {
            return Err("replacement requires a fresh disposable owner pin".into());
        }
        let mut next = self.clone();
        next.entries[slot] = (port, new);
        next.retired.push((slot, old));
        Ok(next)
    }

    pub(super) fn predecessor(&self) -> Result<Option<Self>> {
        let Some(&(slot, pin)) = self.retired.last() else {
            return Ok(None);
        };
        let mut previous = self.clone();
        previous
            .entries
            .get_mut(slot)
            .ok_or("invalid retired disposable owner slot")?
            .1 = pin;
        previous.retired.pop();
        Ok(Some(previous))
    }

    pub(super) fn len(&self) -> usize {
        self.entries.len()
    }

    pub(super) fn contains_port(&self, port: u16) -> bool {
        self.entries.iter().any(|&(p, _)| p == port)
    }

    pub(super) fn encode(&self) -> Result<String> {
        use std::fmt::Write;
        let mut body = if self.retired.is_empty() {
            format!("{MAGIC}\n")
        } else {
            format!("{REPLACEMENT_MAGIC} {}\n", self.generation())
        };
        for (port, pin) in &self.entries {
            writeln!(body, "{port} {}", incoming::member_header(pin).to_str()?)?;
        }
        for (slot, pin) in &self.retired {
            writeln!(
                body,
                "retired {slot} {}",
                incoming::member_header(pin).to_str()?
            )?;
        }
        let sum = Sha256::digest(body.as_bytes());
        writeln!(body, "sha256 {sum:x}")?;
        Ok(body)
    }

    pub(super) fn fingerprint(&self) -> Result<Pin> {
        Ok(Sha256::digest(self.encode()?.as_bytes()).into())
    }

    fn parse(text: &str) -> Result<Self> {
        if text.len() > MAX_MANIFEST {
            return Err("disposable placement exceeds 32 KiB".into());
        }
        let mut lines = text.lines();
        let header = lines.next().ok_or("missing disposable placement header")?;
        let replacements = if header == MAGIC {
            0
        } else {
            let generation = header
                .split_once(' ')
                .filter(|&(magic, _)| magic == REPLACEMENT_MAGIC)
                .and_then(|(_, generation)| generation.parse::<usize>().ok())
                .filter(|generation| (2..=MAX_REPLACEMENTS + 1).contains(generation))
                .ok_or("invalid disposable replacement generation")?;
            generation - 1
        };
        lines
            .next_back()
            .ok_or("missing disposable placement checksum")?;
        let count = lines
            .clone()
            .count()
            .checked_sub(replacements)
            .filter(|&count| matches!(count, 1 | 2 | 4 | 8))
            .ok_or("invalid disposable owner or replacement count")?;
        let mut entries = Vec::with_capacity(count);
        for row in lines.by_ref().take(count) {
            let (port, id) = row
                .split_once(' ')
                .ok_or("malformed disposable placement")?;
            entries.push((port.parse()?, crate::parse_hash(id)?));
        }
        let mut retired = Vec::with_capacity(replacements);
        for row in lines {
            let (slot, id) = row
                .strip_prefix("retired ")
                .and_then(|row| row.split_once(' '))
                .ok_or("malformed disposable replacement history")?;
            retired.push((slot.parse()?, crate::parse_hash(id)?));
        }
        let roster = Self::with_history(entries, retired)?;
        if roster.encode()? != text {
            return Err("changed or incomplete disposable placement".into());
        }
        Ok(roster)
    }

    /// Decode the manifest through the caller's existing file lock.
    pub(super) fn read(mut file: &File) -> Result<Self> {
        file.rewind()?;
        let mut text = String::new();
        file.take(MAX_MANIFEST as u64 + 1)
            .read_to_string(&mut text)?;
        Self::parse(&text)
    }

    pub(super) fn connect(&self) -> Result<Vec<Frontend>> {
        let mut peers: Vec<Frontend> = Vec::with_capacity(self.len());
        for &(port, pin) in &self.entries {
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
        let authority = super::Authority::lock(root)?;
        if fs::read_dir(authority.root())?.next().is_some() {
            return Err("disposable-init requires an empty action directory".into());
        }
        // placement.v1 also prevents a storage process from opening this
        // action directory. Interrupted initialization stays unusable until
        // both the manifest and its database receipt have committed.
        super::super::bind_manifest(authority.root(), roster.encode()?, File::sync_all)?;
        let mut store = authority.store(false)?;
        store.accept_placement(1, roster.fingerprint()?)?;
        authority.sync()?;
        let parent = root
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        File::open(parent)?.sync_all()?;
        authority.check_name()
    }
}

async fn discover(peer: &Frontend) -> Result<Pin> {
    use crate::frontend::completion;
    use tonic::{Request, client::Grpc};
    const METHOD: &str = "/build.bazel.remote.execution.v2.Capabilities/GetCapabilities";

    // Enrollment is a durable decision. Do not use a unary decoder that can
    // discard an extra response or merge a late identity into the headers.
    tokio::time::timeout(Duration::from_secs(3), async {
        let mut client = Grpc::new(peer.unary_channel()?).max_decoding_message_size(4096);
        client.ready().await?;
        let reply = client.server_streaming(
            Request::new(api::GetCapabilitiesRequest::default()),
            hyper::http::uri::PathAndQuery::from_static(METHOD),
            tonic_prost::ProstCodec::<api::GetCapabilitiesRequest, api::ServerCapabilities>::default(),
        ).await?;
        let ids = reply.metadata().get_all(incoming::REPLICA);
        let mut ids = ids.iter();
        let id = ids.next().ok_or("expected a standard storage member")?;
        let pin = crate::parse_hash(id.to_str()?)?;
        if ids.next().is_some() || reply.metadata().contains_key(incoming::LARGE_REPLICA) {
            return Err("expected one standard owner identity".into());
        }
        let mut stream = completion::body(reply)?;
        let response = stream.message().await?.ok_or("missing owner capabilities")?;
        if response.cache_capabilities.map(|cache| cache.max_cas_blob_size_bytes)
            != Some(OBJECT_LIMIT as i64) || stream.message().await?.is_some() {
            return Err("expected one standard CAS capability response".into());
        }
        let trailers = completion::finish(&mut stream).await?;
        if trailers.contains_key(incoming::REPLICA) || trailers.contains_key(incoming::LARGE_REPLICA) {
            return Err("unexpected owner identity in trailers".into());
        }
        Result::Ok(pin)
    }).await?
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
                let mut reverse = roster.clone();
                reverse.entries.reverse();
                assert_ne!(reverse.fingerprint()?, roster.fingerprint()?);
            }
        }
        Ok(())
    }

    #[test]
    fn legacy_bytes_and_whole_file_fingerprint_stay_exact() -> Result<()> {
        let roster = Roster::checked(vec![(65001, [1; 32])])?;
        assert_eq!(
            roster.encode()?,
            concat!(
                "forge-disposable-sha256-v1\n",
                "65001 0101010101010101010101010101010101010101010101010101010101010101\n",
                "sha256 5577b48e48ce74d5aae6afade675da5d53d05d79d03f898b2d73ad5f01bb83eb\n",
            )
        );
        assert_eq!(
            roster.fingerprint()?,
            crate::parse_hash("0c3c25446efa16aad44431933fe59c00c4faaf4a54c23842123bdf27d0d25547")?
        );
        assert_eq!(roster.generation(), 1);
        assert_eq!(roster.predecessor()?, None);
        Ok(())
    }

    #[test]
    fn history_recovers_every_exact_predecessor_and_keeps_slot_ports() -> Result<()> {
        let original = Roster::checked(vec![(6002, [1; 32]), (6001, [2; 32])])?;
        let first = original.next(1, [2; 32], [3; 32])?;
        let second = first.next(0, [1; 32], [4; 32])?;
        let third = second.next(1, [3; 32], [5; 32])?;
        let expected = format!(
            "forge-disposable-sha256-v2 4\n6002 {}\n6001 {}\nretired 1 {}\nretired 0 {}\nretired 1 {}\n",
            "04".repeat(32),
            "05".repeat(32),
            "02".repeat(32),
            "01".repeat(32),
            "03".repeat(32),
        );
        assert_eq!(third.encode()?, seal(&expected));
        assert_eq!(third.generation(), 4);
        assert_eq!(third.member(0), Some((6002, [4; 32])));
        assert_eq!(third.member(1), Some((6001, [5; 32])));
        let mut current = Roster::parse(&third.encode()?)?;
        for prior in [&second, &first, &original] {
            current = current.predecessor()?.unwrap();
            assert_eq!(&current, prior);
            assert_eq!(current.encode()?, prior.encode()?);
            assert_eq!(current.fingerprint()?, prior.fingerprint()?);
        }
        assert_eq!(current.predecessor()?, None);
        for (slot, old, new) in [
            (2, [5; 32], [6; 32]), // no such slot
            (1, [3; 32], [6; 32]), // stale current pin
            (1, [5; 32], [0; 32]),
            (1, [5; 32], [4; 32]), // other active slot
            (1, [5; 32], [5; 32]), // same active pin
            (1, [5; 32], [1; 32]), // retired elsewhere
            (1, [5; 32], [2; 32]), // retired on this slot
        ] {
            assert!(third.next(slot, old, new).is_err());
        }
        Ok(())
    }

    fn seal(body: &str) -> String {
        format!("{body}sha256 {:x}\n", Sha256::digest(body.as_bytes()))
    }

    #[test]
    fn rejects_resealed_noncanonical_or_impossible_history() {
        let active = "ab".repeat(32);
        let retired = "cd".repeat(32);
        let owner = format!("6001 {active}");
        let old = format!("retired 0 {retired}\n");
        let body = format!("forge-disposable-sha256-v2 2\n{owner}\n{old}");
        assert!(Roster::parse(&seal(&body)).is_ok());
        for changed in [
            body.replace("v2 2", "v2 1"),
            body.replace("v2 2", "v2 3"),
            body.replace("v2 2", "v2 02"),
            body.replace("v2 2", "v2 +2"),
            body.replace("v2 2", "v2 258"),
            body.replace("v2 2", "v1"),
            body.replace("retired 0 ", "retired 1 "),
            body.replace("retired 0 ", "retired 00 "),
            body.replace(&retired, &active),
            body.replace(&retired, &"00".repeat(32)),
            body.replace(&retired, &retired.to_uppercase()),
            body.replace(&owner, &format!("{owner}\n6002 {active}")),
            body.replace(&old, ""),
            format!("forge-disposable-sha256-v2 3\n{owner}\n{old}{old}"),
        ] {
            assert!(Roster::parse(&seal(&changed)).is_err(), "{changed:?}");
        }
        let encoded = seal(&body);
        assert!(Roster::parse(&encoded.replace("6001", "6002")).is_err());
        assert!(Roster::parse(encoded.trim_end()).is_err());
    }

    #[test]
    fn replacement_limit_preserves_the_last_predecessor() -> Result<()> {
        let pin = |sequence: u16| {
            let mut id = [0; 32];
            id[..2].copy_from_slice(&sequence.to_be_bytes());
            id
        };
        let mut roster = Roster::checked(vec![(6001, pin(1))])?;
        for sequence in 1..=256 {
            roster = roster.next(0, pin(sequence), pin(sequence + 1))?;
        }
        let encoded = roster.encode()?;
        assert!(encoded.len() < MAX_MANIFEST);
        assert_eq!(Roster::parse(&encoded)?, roster);
        assert_eq!(roster.generation(), 257);
        assert!(roster.next(0, pin(257), pin(258)).is_err());
        let prior = roster.predecessor()?.unwrap();
        assert_eq!(prior.generation(), 256);
        assert_eq!(prior.next(0, pin(256), pin(257))?, roster);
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
