use super::api;
use sha2::{Digest as _, Sha256};

pub(super) const BYTES: usize = 128 << 10;

pub(super) struct Record {
    pub(super) digest: api::Digest,
    pub(super) digest_bytes: [u8; 32],
    pub(super) data: Vec<u8>,
    pub(super) action: api::Digest,
    pub(super) result: api::ActionResult,
}

fn digest(data: &[u8]) -> api::Digest {
    api::Digest {
        hash: format!("{:x}", Sha256::digest(data)),
        size_bytes: data.len() as i64,
    }
}

fn mix(word: u64) -> u64 {
    let word = (word ^ (word >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
    let word = (word ^ (word >> 27)).wrapping_mul(0x94d049bb133111eb);
    word ^ (word >> 31)
}

impl Record {
    pub(super) fn new(id: u64) -> Self {
        // Use guest-load-v1 so an owner can independently audit the same range.
        let mut data = Vec::with_capacity(BYTES);
        data.extend_from_slice(&id.to_le_bytes());
        let start = mix(id ^ 0x2ba3a77479e9b28d);
        for word in 1..(BYTES as u64 / 8) {
            let state = start.wrapping_add(word.wrapping_mul(0x9e3779b97f4a7c15));
            data.extend_from_slice(&mix(state).to_le_bytes());
        }
        let hash = Sha256::digest(&data);
        let blob = api::Digest {
            hash: format!("{hash:x}"),
            size_bytes: BYTES as i64,
        };
        let result = api::ActionResult {
            output_files: vec![api::OutputFile {
                path: format!("out/{id}.bin"),
                digest: Some(blob.clone()),
                ..Default::default()
            }],
            ..Default::default()
        };
        Self {
            digest: blob,
            digest_bytes: hash.into(),
            data,
            action: digest(format!("forge-quorum-growth-probe-v1/action/{id}").as_bytes()),
            result,
        }
    }

    pub(super) fn upload(&self) -> String {
        format!(
            "uploads/growth-{}/blobs/{}/{}",
            self.digest.hash, self.digest.hash, self.digest.size_bytes
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn corpus_agrees_with_guest_load_and_action_names_are_unique() {
        let a = Record::new(1024);
        let b = Record::new(1025);
        assert_eq!(
            a.digest.hash,
            "463935080e6fac58b272167ebefe56f13551f59c3b96f4450e7d79d1db451aad"
        );
        assert_eq!(
            b.digest.hash,
            "677af1d06ac7f291064d996893b4fce34d14a401e01a2ebee3b563d5a9c8d761"
        );
        assert_eq!(a.digest.size_bytes, 131072);
        assert_ne!(a.action, b.action);
        assert_eq!(a.result.output_files[0].digest.as_ref(), Some(&a.digest));
    }
}
