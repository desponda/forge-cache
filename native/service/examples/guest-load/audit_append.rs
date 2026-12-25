//! Independent expected placement for one weighted append to a single group.
//! This strict final-layout check is for after cutover, not dual assignment.
use std::io;

#[allow(dead_code)]
#[path = "../prefill-load/oracle.rs"]
mod reference;

pub(super) struct Plan {
    group: usize,
    weight: u16,
    placement: reference::Placement,
}

impl Plan {
    pub(super) fn new(group: usize, weight: u16) -> io::Result<Self> {
        if group > 1 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "appended layout has groups 0 and 1",
            ));
        }
        let placement = reference::Placement::initial(1)?.append(weight)?;
        Ok(Self {
            group,
            weight,
            placement,
        })
    }

    pub(super) fn group(&self) -> usize {
        self.group
    }

    pub(super) fn weight(&self) -> u16 {
        self.weight
    }

    pub(super) fn route(&self, digest: &[u8; 32]) -> usize {
        self.placement.route(digest)
    }

    pub(super) fn bucket_counts(&self) -> Vec<usize> {
        self.placement.bucket_counts()
    }
}

#[cfg(test)]
mod tests {
    use super::Plan;

    #[test]
    fn weighted_append_has_two_complete_groups_and_independent_counts() {
        for (weight, expected) in [(1, vec![32_768, 32_768]), (3, vec![16_384, 49_152])] {
            let plan = Plan::new(1, weight).unwrap();
            assert_eq!(plan.bucket_counts(), expected);
            let mut observed = [0; 2];
            for bucket in 0..=u16::MAX {
                let mut digest = [0; 32];
                digest[..2].copy_from_slice(&bucket.to_le_bytes());
                observed[plan.route(&digest)] += 1;
            }
            assert_eq!(observed.as_slice(), expected.as_slice());
        }
    }

    #[test]
    fn rejects_groups_outside_the_single_append_and_invalid_weights() {
        assert!(Plan::new(2, 1).is_err());
        assert!(Plan::new(0, 0).is_err());
        assert!(Plan::new(1, 257).is_err());
    }
}
