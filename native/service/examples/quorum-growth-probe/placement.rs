//! Black-box expected placement after one weighted append to one initial group.
//! Construct once per audit and reuse it for every digest. Group 0 is the
//! original triple and group 1 is the incoming triple.

#[allow(dead_code)] // Only placement is shared with the prefill evidence fixture.
#[path = "../prefill-load/oracle.rs"]
mod reference;

pub(super) struct Placement(reference::Placement);

impl Placement {
    pub(super) fn new(weight: u16) -> Result<Self, String> {
        reference::Placement::initial(1)
            .and_then(|original| original.append(weight))
            .map(Self)
            .map_err(|error| error.to_string())
    }

    pub(super) fn group(&self, key: &[u8; 32]) -> usize {
        self.0.route(key)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn digest(bucket: u16, remaining: u8) -> [u8; 32] {
        let mut key = [remaining; 32];
        key[..2].copy_from_slice(&bucket.to_le_bytes());
        key
    }

    #[test]
    fn exact_rank_boundaries_and_partition_fingerprints() {
        // For weights [1, w], the jth original seat wins at position
        // (w+1)*j-1 because the original group wins exact priority ties.
        // The expected cutoff keys and fingerprints come from sorting
        // the documented SplitMix64 scores with that closed-form seat count.
        for (weight, retained, last_retained, first_moved, expected) in [
            (1, 32_768, 0xc552, 0x178c, 0x1e0a_7fe7_9efc_3eb5),
            (2, 21_845, 0xed46, 0x0d3e, 0x878b_449c_5676_7ccc),
            (256, 255, 0x6f4f, 0x6bec, 0x9779_f15b_b3eb_e966),
        ] {
            let placement = Placement::new(weight).unwrap();
            assert_eq!(placement.group(&digest(last_retained, 0)), 0);
            assert_eq!(placement.group(&digest(first_moved, 0)), 1);
            let mut counts = [0; 2];
            let mut fingerprint = 0xcbf2_9ce4_8422_2325u64;
            for bucket in 0..=u16::MAX {
                let group = placement.group(&digest(bucket, 0));
                counts[group] += 1;
                fingerprint = (fingerprint ^ group as u64).wrapping_mul(0x100_0000_01b3);
            }
            assert_eq!(counts, [retained, 65_536 - retained]);
            assert_eq!(fingerprint, expected);
        }
    }

    #[test]
    fn digest_prefix_is_little_endian_and_suffix_is_irrelevant() {
        let placement = Placement::new(2).unwrap();
        for suffix in [0, 0x5a, 0xff] {
            assert_eq!(placement.group(&digest(0x0003, suffix)), 1);
            assert_eq!(placement.group(&digest(0x0300, suffix)), 0);
            // Prefixes of quorum-growth-probe's fixed IDs 1024 and 1025.
            assert_eq!(placement.group(&digest(0x3946, suffix)), 1);
            assert_eq!(placement.group(&digest(0x7a67, suffix)), 0);
        }
    }

    #[test]
    fn rejects_weights_outside_the_documented_append_range() {
        for weight in [0, 257, u16::MAX] {
            assert!(Placement::new(weight).is_err());
        }
    }
}
