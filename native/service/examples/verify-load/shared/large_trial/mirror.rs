//! Router mirrors count peer attempts and selected verified results across
//! several methods. Take cuts outside each isolated one-method phase.
use crate::{Result, local};
use serde_json::{Value, json};
use std::net::SocketAddrV4;

#[derive(Debug, PartialEq, Eq)]
pub(super) struct Counts {
    attempts: [u64; 3],
    pub(super) selected: [u64; 3],
}

pub(super) async fn scrape(address: SocketAddrV4) -> Result<Counts> {
    parse(&local::metrics(address, false).await?)
}

fn parse(body: &str) -> Result<Counts> {
    let read = |method, peer| {
        local::counter(
            body,
            &format!("forge_mirror_{method}_total{{group=\"0\",peer=\"{peer}\"}} "),
        )
    };
    Ok(Counts {
        attempts: [
            read("read_attempts", 0)?,
            read("read_attempts", 1)?,
            read("read_attempts", 2)?,
        ],
        selected: [
            read("read_selected_items", 0)?,
            read("read_selected_items", 1)?,
            read("read_selected_items", 2)?,
        ],
    })
}

impl Counts {
    pub(super) fn since(&self, previous: Self) -> Result<Self> {
        fn delta(current: [u64; 3], previous: [u64; 3]) -> Result<[u64; 3]> {
            let mut out = [0; 3];
            for ((value, end), start) in out.iter_mut().zip(current).zip(previous) {
                *value = end
                    .checked_sub(start)
                    .ok_or("router mirror counter regressed")?;
            }
            Ok(out)
        }
        Ok(Self {
            attempts: delta(self.attempts, previous.attempts)?,
            selected: delta(self.selected, previous.selected)?,
        })
    }

    pub(super) fn exact(&self, completed: u64) -> bool {
        self.attempts == self.selected
            && self.selected.into_iter().try_fold(0u64, u64::checked_add) == Some(completed)
    }

    pub(super) fn report(&self) -> Value {
        json!({"attempts_by_peer": self.attempts, "selected_verified_items_by_peer": self.selected})
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SNAPSHOT: &str = concat!(
        "forge_mirror_read_attempts_total{group=\"0\",peer=\"0\"} 10\n",
        "forge_mirror_read_attempts_total{group=\"0\",peer=\"1\"} 2\n",
        "forge_mirror_read_attempts_total{group=\"0\",peer=\"2\"} 3\n",
        "forge_mirror_read_selected_items_total{group=\"0\",peer=\"0\"} 10\n",
        "forge_mirror_read_selected_items_total{group=\"0\",peer=\"1\"} 2\n",
        "forge_mirror_read_selected_items_total{group=\"0\",peer=\"2\"} 3\n",
    );

    #[test]
    fn measured_phase_excludes_warmups_and_refuses_unaccounted_peer_work() {
        let after = parse(SNAPSHOT).unwrap();
        let before = || Counts {
            attempts: [7, 1, 3],
            selected: [7, 1, 3],
        };
        let delta = after.since(before()).unwrap();
        assert_eq!(delta.selected, [3, 1, 0]);
        assert!(delta.exact(4));
        assert!(!delta.exact(5));
        assert!(
            !Counts {
                attempts: [4, 0, 0],
                selected: [3, 1, 0]
            }
            .exact(4)
        );
        assert!(
            !Counts {
                attempts: [4, 1, 0],
                selected: [3, 1, 0]
            }
            .exact(4)
        );
        assert!(before().since(after).is_err());
    }

    #[test]
    fn refuses_missing_duplicate_or_malformed_series() {
        assert!(parse(&SNAPSHOT[SNAPSHOT.find('\n').unwrap() + 1..]).is_err());
        assert!(parse(&format!("{SNAPSHOT}{SNAPSHOT}")).is_err());
        assert!(parse(&SNAPSHOT.replace("} 10\n", "} -10\n")).is_err());
    }
}
