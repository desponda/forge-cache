use super::*;
use std::{
    fs::{self, File, OpenOptions},
    io::{Read, Write},
    os::unix::fs::{MetadataExt, OpenOptionsExt},
    path::PathBuf,
};

const MAGIC: &[u8] = b"kiln-enroll-v2\0";
const CAP: usize = 128 * 1024;

#[cfg(test)]
#[derive(Clone, Copy, PartialEq)]
pub(super) enum Fault {
    BeforeRename,
    AfterRename,
}

fn check_entry(path: &Path) -> Result<(), Error> {
    match fs::symlink_metadata(path) {
        Ok(meta) if meta.is_file() && meta.nlink() == 1 => Ok(()),
        Ok(_) => Err(Error::Unsafe),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error.into()),
    }
}

pub(super) struct Disk {
    dir: PathBuf,
    lock: File,
    #[cfg(test)]
    pub(super) fault: Option<Fault>,
}
impl Drop for Disk {
    fn drop(&mut self) {
        // Only Disk owns writer authority. A forked child can still retain
        // the file description until exec despite CLOEXEC. End the lock
        // with this writer, while a close still provides a fail-closed fallback.
        let _ = self.lock.unlock();
    }
}

impl Disk {
    pub(super) fn lock(dir: &Path) -> Result<Self, Error> {
        // Pre-provisioned private local directory, controlled by the writer.
        let dir = fs::canonicalize(dir)?;
        check_entry(&dir.join("lock"))?;
        let lock = OpenOptions::new()
            .write(true)
            .create(true)
            .mode(0o600)
            .truncate(false)
            .open(dir.join("lock"))?;
        lock.try_lock().map_err(|_| Error::Unknown)?;
        let disk = Self {
            dir,
            lock,
            #[cfg(test)]
            fault: None,
        };
        // Make the observed rename durable before a reopened process can act.
        File::open(&disk.dir)?.sync_all()?;
        Ok(disk)
    }
    pub(super) fn directory(&self) -> &Path {
        &self.dir
    }

    pub(super) fn load(&self) -> Result<Option<(Mapping, Option<Plan>, u64)>, Error> {
        check_entry(&self.dir.join("state"))?;
        let file = match File::open(self.dir.join("state")) {
            Ok(file) => file,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e.into()),
        };
        let mut bytes = Vec::new();
        file.take(CAP as u64 + 1).read_to_end(&mut bytes)?;
        decode(&bytes).map(Some)
    }
    pub(super) fn publish(
        &mut self,
        mapping: &Mapping,
        plan: Option<&Plan>,
        floor: u64,
    ) -> Result<(), Error> {
        let bytes = encode(mapping, plan, floor);
        decode(&bytes)?;
        let temp = self.dir.join("stage");
        check_entry(&self.dir.join("state"))?;
        check_entry(&temp)?;
        let mut file = OpenOptions::new()
            .write(true)
            .create(true)
            .mode(0o600)
            .truncate(false)
            .open(&temp)?;
        if !file.metadata()?.is_file() || file.metadata()?.nlink() != 1 {
            return Err(Error::Unsafe);
        }
        file.set_len(0)?;
        file.write_all(&bytes)?;
        file.sync_all()?;
        #[cfg(test)]
        if self.fault == Some(Fault::BeforeRename) {
            return Err(Error::Unknown);
        }
        fs::rename(temp, self.dir.join("state"))?;
        #[cfg(test)]
        if self.fault == Some(Fault::AfterRename) {
            return Err(Error::Unknown);
        }
        File::open(&self.dir)?.sync_all()?;
        Ok(())
    }
}

fn encode(m: &Mapping, p: Option<&Plan>, floor: u64) -> Vec<u8> {
    let mut b = MAGIC.to_vec();
    b.extend(m.scope.deployment);
    b.extend(m.scope.replica_set);
    for digest in [
        m.scope.fleet,
        m.scope.roots[0],
        m.scope.roots[1],
        m.scope.layout,
        m.epoch.head,
    ] {
        b.extend(digest);
    }
    b.extend(m.epoch.generation.to_be_bytes());
    b.extend(m.observation.to_be_bytes());
    put_owners(&mut b, &m.enrolled);
    if let Some(plan) = p {
        b.push(1);
        b.extend(plan.observation.to_be_bytes());
        put_owners(&mut b, &plan.target);
    } else {
        b.push(0);
    }
    b.extend(floor.to_be_bytes());
    b.extend(crc(&b).to_be_bytes());
    b
}
fn put_owners(b: &mut Vec<u8>, owners: &[Owner]) {
    b.extend((owners.len() as u16).to_be_bytes());
    for o in owners {
        b.extend(o.uid);
        b.extend(o.alias.to_be_bytes());
        b.extend(o.pin);
    }
}
fn take<const N: usize>(bytes: &mut &[u8]) -> Result<[u8; N], Error> {
    let (value, rest) = bytes.split_first_chunk().ok_or(Error::Invalid)?;
    *bytes = rest;
    Ok(*value)
}
fn owners(bytes: &mut &[u8]) -> Result<Vec<Owner>, Error> {
    let count = usize::from(u16::from_be_bytes(take(bytes)?));
    if count == 0 || count > MAX || count * 50 > bytes.len() {
        return Err(Error::Invalid);
    }
    (0..count)
        .map(|_| {
            Ok(Owner {
                uid: take(bytes)?,
                alias: u16::from_be_bytes(take(bytes)?),
                pin: take(bytes)?,
            })
        })
        .collect()
}
fn decode(bytes: &[u8]) -> Result<(Mapping, Option<Plan>, u64), Error> {
    if bytes.len() > CAP {
        return Err(Error::Invalid);
    }
    let (body, seal) = bytes.split_last_chunk().ok_or(Error::Invalid)?;
    if crc(body).to_be_bytes() != *seal {
        return Err(Error::Invalid);
    }
    let mut r = body.strip_prefix(MAGIC).ok_or(Error::Invalid)?;
    let mapping = Mapping {
        scope: Scope {
            deployment: take(&mut r)?,
            replica_set: take(&mut r)?,
            fleet: take(&mut r)?,
            roots: [take(&mut r)?, take(&mut r)?],
            layout: take(&mut r)?,
        },
        epoch: Epoch {
            head: take(&mut r)?,
            generation: u64::from_be_bytes(take(&mut r)?),
        },
        observation: u64::from_be_bytes(take(&mut r)?),
        enrolled: owners(&mut r)?,
    };
    validate(&mapping)?;
    let pending = match take(&mut r)? {
        [0] => None,
        [1] => {
            let observation = u64::from_be_bytes(take(&mut r)?);
            let target = owners(&mut r)?;
            let prefix = mapping.enrolled.len();
            if observation <= mapping.observation
                || !valid_owners(&target)
                || target.len() <= prefix
                || !target.starts_with(&mapping.enrolled)
                || !target[prefix..].windows(2).all(|w| w[0].uid < w[1].uid)
                || mapping
                    .epoch
                    .generation
                    .checked_add((target.len() - prefix).div_ceil(8) as u64)
                    .is_none()
            {
                return Err(Error::Invalid);
            }
            Some(Plan {
                base: mapping.clone(),
                target,
                observation,
            })
        }
        _ => return Err(Error::Invalid),
    };
    let floor = u64::from_be_bytes(take(&mut r)?);
    if !r.is_empty()
        || pending
            .as_ref()
            .map_or(floor != mapping.observation, |p| floor < p.observation)
    {
        return Err(Error::Invalid);
    }
    Ok((mapping, pending, floor))
}

// CRC-64/ECMA-182 detects corruption. The private directory and live
// provider, not this seal, establish authority and prevent rollback.
fn crc(bytes: &[u8]) -> u64 {
    let mut crc = 0u64;
    for &byte in bytes {
        crc ^= u64::from(byte) << 56;
        for _ in 0..8 {
            let polynomial = if crc >> 63 == 1 {
                0x42f0e1eba9ea3693
            } else {
                0
            };
            crc = (crc << 1) ^ polynomial;
        }
    }
    crc
}

#[test]
fn writer_release_does_not_wait_for_a_passively_inherited_descriptor() {
    let scratch = super::tests::directory();
    let dir = &scratch.0;
    let writer = Disk::lock(dir).unwrap();
    // A concurrent fork can retain this open file description until exec.
    // This descriptor has no writer authority and performs no lock operations.
    let inherited = writer.lock.try_clone().unwrap();
    assert!(matches!(Disk::lock(dir), Err(Error::Unknown)));
    drop(writer);
    let successor = Disk::lock(dir).expect("writer ended while inherited descriptor stayed open");
    drop(inherited);
    assert!(matches!(Disk::lock(dir), Err(Error::Unknown)));
    drop(successor);
    assert!(Disk::lock(dir).is_ok());
}
