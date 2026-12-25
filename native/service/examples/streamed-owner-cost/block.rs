//! Optional Linux whole-device observations around individual RPCs.
//! Samples include other traffic on the same device. The observer issues no
//! flush of its own, and delayed writeback can land outside the RPC window.
//! The byte deltas use 512-byte accounting sectors. Guest flush completions
//! can differ from application sync calls because the stack can merge flushes
//! or use FUA. Neither counter establishes host writes or media persistence.

use crate::Result;
use rustix::fs::{Mode, OFlags, major, minor, open};
use serde_json::{Value, json};
use std::{
    fs::{self, File},
    io::Read,
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
};

const FIELDS: usize = 17;
const MAX_SAMPLE: u64 = 1024;
const READ_SECTORS: usize = 2;
const WRITE_SECTORS: usize = 6;
const IN_FLIGHT: usize = 8;
const FLUSHES: usize = 15;
const FLUSH_MS: usize = 16;

pub(super) struct Block {
    stat: PathBuf,
    name: String,
    id: String,
}

impl Block {
    pub(super) fn for_store(store: &Path) -> Result<Self> {
        let device = fs::metadata(store)?.dev();
        let id = format!("{}:{}", major(device), minor(device));
        let directory = Path::new("/sys/dev/block").join(&id);
        let link = fs::read_link(&directory)?;
        let name = link
            .file_name()
            .and_then(|part| part.to_str())
            .ok_or("invalid sysfs device name")?
            .to_owned();
        if directory.join("partition").try_exists()? {
            return Err(
                "block accounting requires a dedicated whole device, not a partition".into(),
            );
        }
        Ok(Self {
            stat: directory.join("stat"),
            name,
            id,
        })
    }

    pub(super) fn capture(&self) -> Result<Snapshot> {
        let file = File::from(open(
            &self.stat,
            OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NOFOLLOW | OFlags::NONBLOCK,
            Mode::empty(),
        )?);
        if !file.metadata()?.is_file() {
            return Err("expected a regular sysfs block stat".into());
        }
        Snapshot::read(file)
    }

    pub(super) fn finish(&self, before: Snapshot) -> Result<Value> {
        let mut result = self.capture()?.since(before)?;
        result["device"] = json!(self.name);
        result["major_minor"] = json!(self.id);
        Ok(result)
    }
}

pub(super) struct Snapshot([u64; FIELDS]);

impl Snapshot {
    pub(super) fn from_json(value: &Value) -> Result<Self> {
        let fields = value.as_array().ok_or("expected a block stat array")?;
        if fields.len() != FIELDS {
            return Err("expected the 17-counter block stat format".into());
        }
        let mut counters = [0; FIELDS];
        for (slot, field) in counters.iter_mut().zip(fields) {
            *slot = field
                .as_u64()
                .ok_or("invalid unsigned block stat counter")?;
        }
        Ok(Self(counters))
    }

    fn read(input: impl Read) -> Result<Self> {
        let mut text = String::new();
        input.take(MAX_SAMPLE + 1).read_to_string(&mut text)?;
        if text.len() as u64 > MAX_SAMPLE || text.lines().count() != 1 {
            return Err("expected one block stat row within 1 KiB".into());
        }
        let mut fields = text.split_ascii_whitespace();
        let mut counters = [0; FIELDS];
        for counter in &mut counters {
            let field = fields.next().ok_or("block stat lacks the flush counters")?;
            if !field.bytes().all(|byte| byte.is_ascii_digit()) {
                return Err("invalid unsigned block stat counter".into());
            }
            *counter = field.parse()?;
        }
        if fields.next().is_some() {
            return Err("expected the 17-counter block stat format".into());
        }
        Ok(Self(counters))
    }

    pub(super) fn since(self, before: Self) -> Result<Value> {
        let mut deltas = [0; FIELDS];
        for (index, delta) in deltas.iter_mut().enumerate() {
            if index != IN_FLIGHT {
                *delta = self.0[index]
                    .checked_sub(before.0[index])
                    .ok_or("cumulative block counter decreased")?;
            }
        }
        let bytes = |index: usize| {
            deltas[index]
                .checked_mul(512)
                .ok_or("block byte delta overflows u64")
        };
        Ok(json!({
            "before": before.0, "after": self.0,
            "read_bytes": bytes(READ_SECTORS)?,
            "write_bytes": bytes(WRITE_SECTORS)?,
            "flushes_completed": deltas[FLUSHES],
            "flush_ms": deltas[FLUSH_MS],
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(text: &str) -> Snapshot {
        Snapshot::read(text.as_bytes()).unwrap()
    }

    #[test]
    fn distinguishes_zero_flushes_from_missing_data_and_ignores_in_flight_dips() {
        let before = "1 0 100 20 2 0 200 30 3 40 50 4 5 6 7 8 9";
        let after = "2 0 103 24 4 0 210 35 0 44 60 4 5 6 7 8 9\n";
        let result = row(after).since(row(before)).unwrap();
        assert_eq!(result["read_bytes"], 1536);
        assert_eq!(result["write_bytes"], 5120);
        assert_eq!(result["flushes_completed"], 0);
        assert_eq!(result["before"][IN_FLIGHT], 3);
        assert_eq!(result["after"][IN_FLIGHT], 0);
        let after_flush = "2 0 103 24 4 0 210 35 0 44 60 4 5 6 7 10 12";
        let result = row(after_flush).since(row(before)).unwrap();
        assert_eq!(result["flushes_completed"], 2);
        assert_eq!(result["flush_ms"], 3);
    }

    #[test]
    fn each_report_uses_its_own_window_and_keeps_the_raw_device_witness() {
        let dir = crate::local::TrialDir::new().unwrap();
        let observer = Block {
            stat: dir.0.join("stat"),
            name: "fixture-disk".to_owned(),
            id: "252:0".to_owned(),
        };
        let sample = |row| fs::write(&observer.stat, row).unwrap();
        sample("1 0 10 0 2 0 20 0 0 0 0 0 0 0 0 4 7\n");
        let before = observer.capture().unwrap();
        sample("2 0 13 0 3 0 28 0 1 0 0 0 0 0 0 5 9\n");
        assert_eq!(
            observer.finish(before).unwrap(),
            json!({
                "before": [1, 0, 10, 0, 2, 0, 20, 0, 0, 0, 0, 0, 0, 0, 0, 4, 7],
                "after": [2, 0, 13, 0, 3, 0, 28, 0, 1, 0, 0, 0, 0, 0, 0, 5, 9],
                "device": "fixture-disk", "major_minor": "252:0",
                "read_bytes": 1536, "write_bytes": 4096,
                "flushes_completed": 1, "flush_ms": 2,
            })
        );

        // Traffic between the two RPC windows must not be charged to either.
        sample("3 0 113 0 4 0 128 0 0 0 0 0 0 0 0 15 19\n");
        let before = observer.capture().unwrap();
        sample("3 0 113 0 5 0 130 0 0 0 0 0 0 0 0 15 19\n");
        let result = observer.finish(before).unwrap();
        assert_eq!(result["read_bytes"], 0);
        assert_eq!(result["write_bytes"], 1024);
        assert_eq!(result["flushes_completed"], 0);
        assert_eq!(result["before"][6], 128);
        assert_eq!(result["after"][6], 130);
    }

    #[test]
    fn rejects_wrong_shapes_resets_and_byte_overflow() {
        let valid = "0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0";
        for invalid in [
            "0 0 0 0 0 0 1 0 0 0 0 0 0 0 0",
            "0 0 0 0 0 0 1 0 0 0 0 0 0 0 0 -1 0",
            "0 0 0 0 0 0 1 0 0 0 0 0 0 0 0 0 0 0",
            "0 0 0 0 0 0 1 0 0 0 0 0 0 0 0 0 0\n\n",
        ] {
            assert!(Snapshot::read(invalid.as_bytes()).is_err());
        }
        assert!(Snapshot::read(format!("{valid}{}", " ".repeat(1024)).as_bytes()).is_err());
        let flushed = "0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 1 0";
        assert!(row(valid).since(row(flushed)).is_err());
        let overflow = "0 0 0 0 0 0 18446744073709551615 0 0 0 0 0 0 0 0 0 0";
        assert!(row(overflow).since(row(valid)).is_err());
    }
}
