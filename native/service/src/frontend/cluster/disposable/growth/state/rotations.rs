//! Rolling fleets have a separate identity domain. An older binary cannot
//! open their roots. HEAD is the only mutable record and is never edited
//! in place. Its inode doubles as a cheap notification for idle edges.
use super::super::{Identity, Profile, rolling::Epoch};
use super::*;
use sha2::{Digest, Sha256};

pub(super) const HEAD: &str = "head";
const TEMP: &str = ".head.pending";
const MARK: &[u8] = b"forge-disposable-rolling-root-v1\n";

fn domain(map: &Layout) -> [u8; 32] {
    Sha256::new()
        .chain_update(MARK)
        .chain_update(map.digest)
        .finalize()
        .into()
}

impl State {
    pub(in super::super) fn create_rolling(
        map: &Layout,
        root: &Path,
        identity: &Identity,
    ) -> Result<()> {
        let mut body = MARK.to_vec();
        body.extend(identity.encode(domain(map)));
        Self::create_record(map, root, &body)
    }

    pub(super) fn recognize_mode(&mut self, map: &Layout) -> Result<()> {
        let (bytes, _) = self.read(IDENTITY)?.ok_or("missing growth identity")?;
        if bytes.starts_with(MARK) {
            self.base = domain(map);
            self.rolling = true;
        } else if map.profile == Profile::Turnover {
            return Err("turnover CAS growth requires a rolling root".into());
        }
        Ok(())
    }

    pub(super) fn identity_body<'a>(&self, bytes: &'a [u8]) -> Result<&'a [u8]> {
        if self.rolling {
            bytes
                .strip_prefix(MARK)
                .ok_or_else(|| "rolling identity changed".into())
        } else {
            Ok(bytes)
        }
    }

    pub(in super::super) fn rolling(&self) -> bool {
        self.rolling
    }

    // Enrollment is exclusive. A crash after the initial roster rename
    // but before publishing membership can only resume that same binding.
    pub(super) fn bind_roster(&self, map: &Layout, fleet: &Fleet) -> Result<()> {
        let genesis = Epoch::initial(map).encode(map, fleet);
        if let Some((bytes, file)) = self.read(HEAD)? {
            if bytes != genesis {
                return Err("initial roster belongs to a different membership".into());
            }
            file.sync_all()?;
            self.directory.sync_all()?;
            return self.check();
        }
        self.discard_uncommitted(TEMP)?;
        self.publish(HEAD, TEMP, &genesis)
    }

    pub(in super::super) fn current(&self, map: &Layout) -> Result<(Epoch, File)> {
        self.check()?;
        let fleet = self.fleet().ok_or("expected a bound fleet")?;
        if !self.rolling || self.base != domain(map) || self.membership()?.as_ref() != Some(fleet) {
            return Err("rolling root identity changed".into());
        }
        let (bytes, file) = self.read(HEAD)?.ok_or("rolling roster missing")?;
        let epoch = Epoch::decode(map, fleet, &bytes)?;
        file.sync_all()?;
        self.directory.sync_all()?;
        self.check()?;
        Ok((epoch, file))
    }

    pub(in super::super) fn changed(&self, observed: &File) -> Result<bool> {
        let next = statat(&self.directory, HEAD, AtFlags::SYMLINK_NOFOLLOW)?;
        let prior = fstat(observed)?;
        Ok((next.st_dev, next.st_ino) != (prior.st_dev, prior.st_ino))
    }

    // A listener holds a shared guard for its installed phase. To issue
    // a receipt, briefly take the OTHER guard exclusively. Neither the
    // membership file nor the directory is replaced after binding.
    pub(in super::super) fn guard(&self, prepared: bool) -> Result<File> {
        if !prepared {
            return self.lock_file();
        }
        let (file, _) = self
            .open_record(MEMBERS)?
            .ok_or("missing fleet membership")?;
        Ok(file)
    }

    pub(in super::super) fn commit(
        &self,
        map: &Layout,
        expected: &Epoch,
        next: &Epoch,
    ) -> Result<()> {
        // Independent open file descriptions serialize competing operators.
        // Probe and evidence I/O run outside this lock.
        let (writer, _) = self
            .open_record(IDENTITY)?
            .ok_or("missing fleet identity")?;
        writer.try_lock()?;
        let (current, _) = self.current(map)?;
        let fleet = self.fleet().ok_or("missing fleet membership")?;
        if current != *expected || !next.follows(expected, map, fleet) {
            return Err("stale rolling transition".into());
        }
        // Do not reuse a phase guard while a process still holds a view
        // from the previous occurrence of that phase.
        let guard = self.guard(next.prepared)?;
        guard.try_lock()?;
        let bytes = next.encode(map, fleet);
        if Epoch::decode(map, fleet, &bytes)? != *next {
            return Err("invalid rolling transition".into());
        }
        self.discard_uncommitted(TEMP)?;
        self.publish(HEAD, TEMP, &bytes)
    }

    // Called only under the enrollment or writer lock, after checking
    // the committed predecessor. This name can never represent a commit.
    pub(super) fn discard_uncommitted(&self, temporary: &str) -> Result<()> {
        if !matches!(temporary, TEMP | ".members.pending") {
            return Err("unexpected rolling scratch name".into());
        }
        let limit = if temporary == TEMP {
            self.record_limit(HEAD)
        } else {
            MAX_RECORD
        };
        match statat(&self.directory, temporary, AtFlags::SYMLINK_NOFOLLOW) {
            Err(Errno::NOENT) => return Ok(()),
            value => {
                let stat = value?;
                if !FileType::from_raw_mode(stat.st_mode).is_file()
                    || stat.st_nlink != 1
                    || stat.st_size < 0
                    || stat.st_size > limit as i64
                {
                    return Err("invalid pending roster".into());
                }
            }
        }
        rustix::fs::unlinkat(&self.directory, temporary, AtFlags::empty())?;
        Ok(())
    }
}
