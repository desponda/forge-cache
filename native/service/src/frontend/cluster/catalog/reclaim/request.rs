//! Bounds and continuation state for one pass over a locked former owner.
use super::{Epoch, Key, Result, hex};
use crate::parse_hash;
use sha2::{Digest, Sha256};

pub(super) struct Request<'a> {
    pub apply: bool,
    pub config: &'a str,
    pub generation: u64,
    pub port: u16,
    pub pin: Key,
    pub victims: usize,
    pub pages: usize,
    pub cursor: &'a str,
    pub directory: &'a str,
}

fn positive(text: &str, limit: u64, field: &str) -> Result<u64> {
    match text.parse::<u64>() {
        Ok(value) if value > 0 && value <= limit && value.to_string() == text => Ok(value),
        _ => Err(format!("expected {field} from 1 through {limit}").into()),
    }
}

impl<'a> Request<'a> {
    pub(super) fn parse(args: &'a [String]) -> Result<Self> {
        let [
            mode,
            config,
            generation,
            port,
            pin,
            victims,
            pages,
            cursor,
            directory,
        ] = args
        else {
            return Err("missing or invalid quorum-reclaim arguments".into());
        };
        let apply = match mode.as_str() {
            "preview" => false,
            "apply" => true,
            _ => return Err("expected quorum-reclaim preview or apply".into()),
        };
        let pin = parse_hash(pin)?;
        if pin == [0; 32] {
            return Err("expected a nonzero source pin".into());
        }
        Ok(Self {
            apply,
            config,
            generation: positive(generation, u64::MAX, "generation")?,
            port: positive(port, u16::MAX.into(), "source port")? as u16,
            pin,
            victims: positive(victims, 64, "victim limit")? as usize,
            pages: positive(pages, 16, "page limit")? as usize,
            cursor,
            directory,
        })
    }

    // A cursor chooses where to start. It never carries authority to
    // remove a copy. Re-establish all evidence on every invocation.
    pub(super) fn scope(&self, catalog: &Key, epoch: &Epoch) -> String {
        hex(Sha256::new()
            .chain_update(b"forge/quorum-reclaim/v1")
            .chain_update(catalog)
            .chain_update(epoch.origin.to_be_bytes())
            .chain_update(epoch.revision.to_be_bytes())
            .chain_update(self.port.to_be_bytes())
            .chain_update(self.pin)
            .chain_update(&epoch.bytes)
            .finalize()
            .into())
    }

    pub(super) fn start(&self, scope: &str) -> Result<Option<Key>> {
        if self.cursor == "-" {
            return Ok(None);
        }
        let (prefix, digest) = self
            .cursor
            .split_once(':')
            .ok_or("invalid reclaim cursor")?;
        if prefix != scope {
            return Err("reclaim cursor belongs to a different placement or source".into());
        }
        Ok(Some(parse_hash(digest)?))
    }
}
