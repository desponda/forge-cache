use crate::replay::{Result, api::Digest, oracle::Placement};
use sha2::{Digest as _, Sha256};
use std::collections::BTreeSet;

pub const OBJECT_BYTES: usize = 64 << 10;
pub const PER_CLASS: usize = 128;
pub const LATE_COUNT: usize = 8;

pub struct Blob {
    pub digest: Digest,
    pub bytes: Vec<u8>,
    key: [u8; 32],
    pub moves: bool,
}

pub struct Fixture {
    pub groups: [Vec<Blob>; 2],
    pub late: Vec<Blob>,
}

impl Fixture {
    pub async fn new() -> Result<Self> {
        let initial = Placement::initial(2)?;
        let expanded = initial.append(2)?;
        let mut classes: [Vec<Blob>; 4] = std::array::from_fn(|_| Vec::with_capacity(PER_CLASS));
        let mut late = Vec::with_capacity(LATE_COUNT);
        let mut seen = BTreeSet::new();
        let mut fingerprint = Sha256::new();
        for index in 0..4096 {
            let label = format!("forge-prefill-impact-v1/{index}");
            let bytes = shake::digest(label.as_bytes());
            let hash = Sha256::digest(&bytes);
            let key = hash.into();
            let group = initial.route(&key);
            let moves = expanded.route(&key) == 2;
            let class = &mut classes[2 * group + usize::from(moves)];
            let target = if class.len() < PER_CLASS {
                Some(class)
            } else if group == 0 && moves && late.len() < LATE_COUNT {
                Some(&mut late)
            } else {
                None
            };
            if let Some(target) = target {
                if !seen.insert(key) {
                    return Err("duplicate fixture digest".into());
                }
                target.push(Blob {
                    digest: Digest {
                        hash: format!("{hash:x}"),
                        size_bytes: OBJECT_BYTES as i64,
                    },
                    key,
                    bytes,
                    moves,
                });
            }
            if classes.iter().all(|class| class.len() == PER_CLASS) && late.len() == LATE_COUNT {
                break;
            }
            tokio::task::yield_now().await;
        }
        for object in classes.iter().flatten().chain(&late) {
            fingerprint.update(object.key);
        }
        // Independently generated using SHAKE-256 and the historical JS selection order.
        if format!("{:x}", fingerprint.finalize())
            != "4fe4e581bd1f2967335e0e33b72410b64c2371b2e63a8ddfbdd318bbc24abc4a"
        {
            return Err("historical fixture fingerprint mismatch".into());
        }
        let [a, a_moving, b, b_moving] = classes;
        let groups = [
            a.into_iter().chain(a_moving).collect(),
            b.into_iter().chain(b_moving).collect(),
        ];
        Ok(Self { groups, late })
    }
}

#[path = "shake.rs"]
mod shake;
