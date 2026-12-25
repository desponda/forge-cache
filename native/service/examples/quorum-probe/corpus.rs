//! Small deterministic REAPI records with a stable action key per ID.

use super::api;
use sha2::{Digest as _, Sha256};

pub(super) const REFUSAL_BASE: u64 = 1 << 31;
pub(super) const MAX_ID: u64 = u32::MAX as u64;
pub(super) const MAX_COUNT: u64 = 32;

pub(super) struct Blob {
    pub(super) digest: api::Digest,
    pub(super) data: Vec<u8>,
}

fn digest(data: &[u8]) -> api::Digest {
    api::Digest {
        hash: format!("{:x}", Sha256::digest(data)),
        size_bytes: data.len() as i64,
    }
}

impl Blob {
    fn new(id: u32, lane: u8, size: usize) -> Self {
        let mut data = Vec::with_capacity(size);
        data.extend_from_slice(b"forge-quorum-probe-v1\0");
        data.extend_from_slice(&id.to_le_bytes());
        data.push(lane);
        let mut state = (u64::from(id) << 8 | u64::from(lane)) ^ 0x514f_f81e_3c9b_62d7;
        while data.len() < size {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            let bytes = state.to_le_bytes();
            data.extend_from_slice(&bytes[..bytes.len().min(size - data.len())]);
        }
        Self {
            digest: digest(&data),
            data,
        }
    }

    pub(super) fn resource(&self) -> String {
        format!("blobs/{}/{}", self.digest.hash, self.digest.size_bytes)
    }

    pub(super) fn upload(&self) -> String {
        format!("uploads/probe-{}/{}", self.digest.hash, self.resource())
    }
}

pub(super) struct Record {
    pub(super) output: Blob,
    pub(super) stdout: Blob,
    pub(super) stderr: Blob,
    pub(super) action: api::Digest,
}

impl Record {
    pub(super) fn new(id: u64) -> Self {
        let id = u32::try_from(id).expect("validated probe record ID");
        let action = format!("forge-quorum-probe-v1 action {id}");
        Self {
            output: Blob::new(id, 1, 64 + (id % 9) as usize * 4093),
            stdout: Blob::new(id, 2, (128 << 10) + 17 + (id % 7) as usize * 8191),
            stderr: Blob::new(id, 3, 73 + (id % 5) as usize * 131),
            action: digest(action.as_bytes()),
        }
    }

    pub(super) fn blobs(&self) -> [&Blob; 3] {
        [&self.output, &self.stdout, &self.stderr]
    }

    pub(super) fn result(&self, initial: bool) -> api::ActionResult {
        let (path, exit_code, stdout, stderr) = if initial {
            ("out/before.bin", 17, &self.stderr, &self.stdout)
        } else {
            ("out/artifact.bin", 0, &self.stdout, &self.stderr)
        };
        api::ActionResult {
            output_files: vec![api::OutputFile {
                path: path.into(),
                digest: Some(self.output.digest.clone()),
                is_executable: initial,
                ..Default::default()
            }],
            stdout_digest: Some(stdout.digest.clone()),
            stderr_digest: Some(stderr.digest.clone()),
            exit_code,
            ..Default::default()
        }
    }
}
