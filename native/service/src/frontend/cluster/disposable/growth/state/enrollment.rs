//! Bind each durable root once, before it can serve. The same member set
//! identifies the operation on all hosts. A missing roster is never local.
use super::super::{Fleet, Identity, Stage, encode};
use super::*;
use sha2::{Digest, Sha256, digest::Output};

impl State {
    pub(in super::super) fn create_member(
        map: &Layout,
        root: &Path,
        identity: &Identity,
    ) -> Result<()> {
        Self::create_record(map, root, &identity.encode(map.digest))
    }

    // The initializer may have exited after linking the record. Confirm
    // durability before another root can bind this recovered ID.
    pub(in super::super) fn root_id(map: &Layout, root: &Path) -> Result<[u8; 32]> {
        let state = Self::directory(map, root)?;
        let identity = state
            .identity()?
            .ok_or("root ID is only available for fleet growth roots")?;
        if let Some((bytes, file)) = state.read(MEMBERS)? {
            Fleet::decode(state.base, &identity, &bytes)?;
            file.sync_all()?;
        }
        state.directory.sync_all()?;
        state.check()?;
        Ok(identity.local)
    }

    pub(in super::super) fn bind(map: &Layout, root: &Path, entries: &str) -> Result<[u8; 32]> {
        let state = Self::directory(map, root)?;
        let identity = state
            .identity()?
            .ok_or("local growth roots cannot join a fleet")?;
        let expected = Fleet::bind(state.base, &identity, entries)?;
        // An already published identical roster is safe to reread while
        // edges serve. Only the first publication needs exclusive access.
        match state.read(MEMBERS)? {
            Some((bytes, file)) => {
                if Fleet::decode(state.base, &identity, &bytes)? != expected {
                    return Err("growth root already belongs to another fleet".into());
                }
                file.sync_all()?;
                state.directory.sync_all()?;
            }
            None => {
                let guard = state.lock_file()?;
                guard.try_lock()?;
                if state.open_record(STAGE)?.is_some() || state.open_record(ACTIVE)?.is_some() {
                    return Err("cannot bind a growth root with existing placement".into());
                }
                if state.rolling {
                    state.bind_roster(map, &expected)?;
                    // The exact roster is now fixed by the durable genesis.
                    // Resume an interrupted bind under its exclusive lock.
                    state.discard_uncommitted(".members.pending")?;
                }
                state.publish(MEMBERS, ".members.pending", &expected.encode(state.base))?;
            }
        }
        state.check()?;
        Ok(expected.digest)
    }

    fn identity(&self) -> Result<Option<Identity>> {
        let (bytes, file) = self.read(IDENTITY)?.ok_or("missing growth identity")?;
        let identity = if parse_seal(self.base, &bytes).ok() == Some(None) {
            None
        } else {
            Some(Identity::decode(self.base, self.identity_body(&bytes)?)?)
        };
        file.sync_all()?;
        Ok(identity)
    }

    pub(super) fn membership(&self) -> Result<Option<Fleet>> {
        match (self.identity()?, self.read(MEMBERS)?) {
            (None, None) => Ok(None),
            (Some(identity), Some((bytes, file))) => {
                let fleet = Fleet::decode(self.base, &identity, &bytes)?;
                file.sync_all()?;
                Ok(Some(fleet))
            }
            (None, Some(_)) => Err("unexpected fleet record in local growth root".into()),
            (Some(_), None) => Err("bind the fleet before using this growth root".into()),
        }
    }

    pub(in super::super) fn fleet(&self) -> Option<&Fleet> {
        self.fleet.as_ref()
    }

    fn prefix(&self) -> String {
        self.fleet.as_ref().map_or_else(String::new, |fleet| {
            format!(
                "forge-disposable-fleet-stage-v1\nfleet {:x}\n",
                Output::<Sha256>::from(fleet.digest)
            )
        })
    }

    pub(in super::super) fn plan(&self, map: &Layout, entries: &str) -> Result<Vec<u8>> {
        let mut bytes = self.prefix().into_bytes();
        bytes.extend(encode(map, entries)?);
        if bytes.len() > MAX_RECORD {
            return Err("growth stage exceeds the record limit".into());
        }
        Ok(bytes)
    }

    pub(in super::super) fn decode_stage(&self, map: &Layout, bytes: &[u8]) -> Result<Stage> {
        let payload = bytes
            .strip_prefix(self.prefix().as_bytes())
            .ok_or("growth plan does not belong to this fleet")?;
        let mut stage = decode(map, payload)?;
        if self.fleet.is_some() {
            stage.id = Sha256::digest(bytes).into();
        }
        Ok(stage)
    }

    pub(super) fn activation(&self, id: [u8; 32]) -> Vec<u8> {
        let mut bytes = Vec::new();
        if let Some(fleet) = self.fleet() {
            bytes.extend(
                format!(
                    "forge-disposable-fleet-active-v1\nroot {:x}\n",
                    Output::<Sha256>::from(fleet.local)
                )
                .as_bytes(),
            );
        }
        bytes.extend(seal(self.base, Some(id)));
        bytes
    }
}
