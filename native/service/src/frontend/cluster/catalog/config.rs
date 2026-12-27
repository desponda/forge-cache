//! Canonical immutable routing configuration shared by the file and catalog.
//! Integers are little endian. The body is the policy magic, cluster ID,
//! generation, three (catalog member ID, client port) pairs, and the group
//! count followed by (owner port, 32-byte pin) triples in placement order.
//! The magic binds the storage and accounting policy to those fields.
//! Striped accounting uses distinct magics for standard two- and three-copy catalogs.

use super::super::{Ports, layout, members::Members};
use rustix::fs::{AtFlags, FileType, Mode, OFlags, fstat, open, openat, statat};
use sha2::{Digest, Sha256};
use std::{
    collections::HashSet,
    ffi::OsStr,
    fs::File,
    io::{self, Read, Write},
    os::unix::ffi::OsStrExt,
    path::Path,
};

const MAGIC: &[u8; 24] = b"forge-catalog-config-v1\0";
const LARGE_TWO_COPY_MAGIC: &[u8; MAGIC.len()] = b"forge-catalog-config-2L\0";
const TWO_COPY_MAGIC: &[u8; MAGIC.len()] = b"forge-catalog-config-2a\0";
const STRIPED_MAGIC: &[u8; MAGIC.len()] = b"forge-catalog-config-1S\0";
const STRIPED_TWO_COPY_MAGIC: &[u8; MAGIC.len()] = b"forge-catalog-config-2S\0";
const DIGEST_BYTES: usize = 32;
const RECORD_BYTES: usize = 2 + 32;
const MAX_BYTES: usize = 4096;

#[derive(Clone)]
pub(super) struct Config {
    pub(super) cluster_id: u64,
    pub(super) member_ids: [u64; 3],
    pub(super) endpoints: [u16; 3],
    pub(super) groups: Vec<Ports>,
    pub(super) two_copy: bool,
    pub(super) striped: bool,
    pub(super) members: Members,
}

impl Config {
    pub(super) fn validate(&self, listener: u16) -> io::Result<()> {
        if !matches!(self.groups.len(), 1 | 2 | 4 | 8)
            || self.members.generation != 1
            || !self.members.added.is_empty()
        {
            return Err(invalid(
                "expected an initial generation with one, two, four or eight groups",
            ));
        }
        if self.striped && self.members.large {
            return Err(invalid("striped catalog requires standard owners"));
        }
        if self.members.large && (!self.two_copy || !matches!(self.groups.len(), 1 | 2)) {
            return Err(invalid(
                "large catalog requires two acknowledgements and one or two owner groups",
            ));
        }
        if self.cluster_id == 0
            || self.member_ids.contains(&0)
            || self.member_ids.into_iter().collect::<HashSet<_>>().len() != 3
        {
            return Err(invalid(
                "expected a nonzero catalog cluster ID and three distinct nonzero member IDs",
            ));
        }
        let args: Vec<_> = self
            .groups
            .iter()
            .map(|[a, b, c]| format!("{a},{b},{c}"))
            .collect();
        layout(&args, listener).map_err(|error| invalid(error.to_string()))?;
        let mut ports: HashSet<_> = self.groups.iter().flatten().copied().collect();
        ports.extend([0, listener]);
        if self.endpoints.iter().any(|&port| !ports.insert(port)) {
            return Err(invalid(
                "catalog ports must be distinct, nonzero and separate from owners and listener",
            ));
        }
        let mut owners = HashSet::new();
        if self.members.ids.len() != self.groups.len() * 3
            || self
                .members
                .ids
                .iter()
                .any(|id| *id == [0; 32] || !owners.insert(*id))
        {
            return Err(invalid(
                "expected one distinct nonzero owner pin per owner port",
            ));
        }
        Ok(())
    }

    pub(super) fn encode(&self) -> io::Result<Vec<u8>> {
        self.validate(0)?;
        let magic = if self.striped && self.two_copy {
            STRIPED_TWO_COPY_MAGIC
        } else if self.striped {
            STRIPED_MAGIC
        } else if self.members.large {
            LARGE_TWO_COPY_MAGIC
        } else if self.two_copy {
            TWO_COPY_MAGIC
        } else {
            MAGIC
        };
        let mut bytes = magic.to_vec();
        bytes.extend(self.cluster_id.to_le_bytes());
        bytes.extend(self.members.generation.to_le_bytes());
        for (&id, &port) in self.member_ids.iter().zip(&self.endpoints) {
            bytes.extend(id.to_le_bytes());
            bytes.extend(port.to_le_bytes());
        }
        bytes.push(self.groups.len() as u8);
        for (&port, id) in self.groups.iter().flatten().zip(&self.members.ids) {
            bytes.extend(port.to_le_bytes());
            bytes.extend(id);
        }
        let digest = Sha256::digest(&bytes);
        bytes.extend(digest);
        Ok(bytes)
    }

    fn decode(bytes: &[u8]) -> io::Result<Self> {
        let end = bytes
            .len()
            .checked_sub(DIGEST_BYTES)
            .filter(|_| bytes.len() <= MAX_BYTES)
            .ok_or_else(|| invalid("invalid catalog configuration length"))?;
        let (body, digest) = bytes.split_at(end);
        if &Sha256::digest(body)[..] != digest {
            return Err(invalid("invalid catalog configuration checksum"));
        }
        let (two_copy, large, striped, mut input) = if let Some(input) = body.strip_prefix(MAGIC) {
            (false, false, false, input)
        } else if let Some(input) = body.strip_prefix(TWO_COPY_MAGIC) {
            (true, false, false, input)
        } else if let Some(input) = body.strip_prefix(LARGE_TWO_COPY_MAGIC) {
            (true, true, false, input)
        } else if let Some(input) = body.strip_prefix(STRIPED_MAGIC) {
            (false, false, true, input)
        } else if let Some(input) = body.strip_prefix(STRIPED_TWO_COPY_MAGIC) {
            (true, false, true, input)
        } else {
            return Err(invalid("unsupported catalog configuration format"));
        };
        let cluster_id = u64::from_le_bytes(take(&mut input)?);
        let generation = u64::from_le_bytes(take(&mut input)?);
        let mut member_ids = [0; 3];
        let mut endpoints = [0; 3];
        for (id, port) in member_ids.iter_mut().zip(&mut endpoints) {
            *id = u64::from_le_bytes(take(&mut input)?);
            *port = u16::from_le_bytes(take(&mut input)?);
        }
        let [count] = take(&mut input)?;
        let count = usize::from(count);
        if !matches!(count, 1 | 2 | 4 | 8) || input.len() != count * 3 * RECORD_BYTES {
            return Err(invalid("invalid catalog owner record count"));
        }
        let mut groups = Vec::with_capacity(count);
        let mut ids = Vec::with_capacity(count * 3);
        for _ in 0..count {
            let mut ports = [0; 3];
            for port in &mut ports {
                *port = u16::from_le_bytes(take(&mut input)?);
                ids.push(take(&mut input)?);
            }
            groups.push(ports);
        }
        let config = Self {
            cluster_id,
            member_ids,
            endpoints,
            groups,
            two_copy,
            striped,
            members: Members {
                large,
                ids,
                generation,
                added: Vec::new(),
            },
        };
        config.validate(0)?;
        Ok(config)
    }

    /// Leave any failed creation in place so neither retries nor a new
    /// configuration can overwrite an uncertain file.
    pub(super) fn save(&self, path: &Path) -> io::Result<()> {
        let bytes = self.encode()?;
        let (directory, name) = directory(path)?;
        let mut file = File::from(openat(
            &directory,
            name,
            OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::CLOEXEC,
            Mode::RUSR | Mode::WUSR,
        )?);
        file.write_all(&bytes)?;
        file.sync_all()?;
        directory.sync_all()
    }

    pub(super) fn load(path: &Path) -> io::Result<Self> {
        let (directory, name) = directory(path)?;
        let entry = statat(&directory, name, AtFlags::SYMLINK_NOFOLLOW)?;
        if !FileType::from_raw_mode(entry.st_mode).is_file() {
            return Err(invalid("expected a regular catalog configuration file"));
        }
        let file = File::from(openat(
            &directory,
            name,
            OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NOFOLLOW | OFlags::NONBLOCK,
            Mode::empty(),
        )?);
        let opened = fstat(&file)?;
        if !FileType::from_raw_mode(opened.st_mode).is_file()
            || (opened.st_dev, opened.st_ino) != (entry.st_dev, entry.st_ino)
        {
            return Err(invalid("catalog configuration file changed during open"));
        }
        let mut bytes = Vec::new();
        (&file)
            .take((MAX_BYTES + 1) as u64)
            .read_to_end(&mut bytes)?;
        let config = Self::decode(&bytes)?;
        // A creator may have reached a complete file but died before syncing it.
        // Only a successful durability check allows the complete file to serve.
        file.sync_all()?;
        directory.sync_all()?;
        Ok(config)
    }
}

fn directory(path: &Path) -> io::Result<(File, &OsStr)> {
    let name = path
        .file_name()
        .filter(|name| {
            path.as_os_str().as_bytes().rsplit(|&b| b == b'/').next() == Some(name.as_bytes())
        })
        .ok_or_else(|| invalid("expected a catalog configuration file path"))?;
    let parent = path
        .parent()
        .filter(|path| !path.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let file = File::from(open(
        parent,
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC,
        Mode::empty(),
    )?);
    Ok((file, name))
}

fn take<const N: usize>(input: &mut &[u8]) -> io::Result<[u8; N]> {
    let (field, rest) = input
        .split_first_chunk()
        .ok_or_else(|| invalid("incomplete catalog configuration"))?;
    *input = rest;
    Ok(*field)
}

fn invalid(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.into())
}

#[cfg(test)]
pub(super) mod large_tests;
#[cfg(test)]
mod tests;
