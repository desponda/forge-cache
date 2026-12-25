//! A zero-generation escape prefix extends the existing growth socket.

use super::{Kind, Result, exchange};
use std::{
    io::{self, Write},
    time::Duration,
};

pub(super) const PREFIX: [u8; 16] = [0; 16];
pub(super) const FRAME: usize = 72;
// An active copy can outlast the deadline for the short state changes.
// The coordinator owns resume cancellation and copy deadlines.
const SHORT_REPLY: Duration = Duration::from_secs(60);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub(in crate::frontend::cluster::live) enum Operation {
    Begin = 1,
    Resume = 2,
    Abort = 3,
    Restore = 4,
}

impl Operation {
    fn parse(phase: &str) -> Result<Self> {
        match phase {
            "begin" => Ok(Self::Begin),
            "resume" => Ok(Self::Resume),
            "abort" => Ok(Self::Abort),
            "restore" => Ok(Self::Restore),
            _ => Err("expected replacement phase begin, resume, abort or restore".into()),
        }
    }

    fn decode(opcode: u8) -> Result<Self> {
        match opcode {
            1 => Ok(Self::Begin),
            2 => Ok(Self::Resume),
            3 => Ok(Self::Abort),
            4 => Ok(Self::Restore),
            _ => Err("unknown replacement opcode".into()),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::frontend::cluster::live) struct Change {
    pub(in crate::frontend::cluster::live) operation: Operation,
    pub(in crate::frontend::cluster::live) generation: u64,
    pub(in crate::frontend::cluster::live) attempt: u64,
    pub(in crate::frontend::cluster::live) owner: u16,
    pub(in crate::frontend::cluster::live) candidate: [u8; 32],
}

impl Change {
    fn validate(&self) -> Result<()> {
        if self.generation == 0 || self.attempt == 0 || self.owner == 0 || self.candidate == [0; 32]
        {
            return Err("replacement requires a committed generation, attempt, owner port and candidate pin".into());
        }
        Ok(())
    }

    fn encode(self) -> [u8; FRAME] {
        // Zero escape prefix, opcode, zero, owner port, four zeroes,
        // generation, attempt, candidate pin. Integers are little endian.
        let mut frame = [0; FRAME];
        frame[16] = self.operation as u8;
        frame[18..20].copy_from_slice(&self.owner.to_le_bytes());
        frame[24..32].copy_from_slice(&self.generation.to_le_bytes());
        frame[32..40].copy_from_slice(&self.attempt.to_le_bytes());
        frame[40..72].copy_from_slice(&self.candidate);
        frame
    }

    pub(super) fn decode(frame: &[u8]) -> Result<Self> {
        let frame: &[u8; FRAME] = frame
            .try_into()
            .map_err(|_| "invalid replacement frame length")?;
        if frame[..16] != PREFIX || frame[17] != 0 || frame[20..24] != [0; 4] {
            return Err("nonzero replacement frame reservation".into());
        }
        let change = Self {
            operation: Operation::decode(frame[16])?,
            generation: u64::from_le_bytes(frame[24..32].try_into()?),
            attempt: u64::from_le_bytes(frame[32..40].try_into()?),
            owner: u16::from_le_bytes(frame[18..20].try_into()?),
            candidate: frame[40..72].try_into()?,
        };
        change.validate()?;
        Ok(change)
    }
}

pub(crate) async fn replace_live(
    dir: &str,
    phase: &str,
    generation: u64,
    attempt: u64,
    owner: u16,
    candidate: &str,
) -> Result<()> {
    let change = Change {
        operation: Operation::parse(phase)?,
        generation,
        attempt,
        owner,
        candidate: crate::parse_hash(candidate)?,
    };
    change.validate()?;
    let finish_request = change.operation != Operation::Resume;
    let message = exchange(
        dir,
        &change.encode(),
        Kind::Replacement,
        finish_request,
        finish_request.then_some(SHORT_REPLY),
    )
    .await?;
    writeln!(io::stdout().lock(), "{message}").map_err(|error| {
        io::Error::new(
            error.kind(),
            format!("could not report live replacement result; check attempt {attempt}: {error}"),
        )
    })?;
    Ok(())
}

#[cfg(test)]
mod tests;
