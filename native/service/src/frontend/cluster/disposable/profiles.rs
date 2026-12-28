//! Bind the CAS serving contract as well as the volume identity on every RPC.
use super::{
    Frontend, Result, Roster, incoming,
    layout::{self, Layout, Profile},
    members,
};
use hyper::header::HeaderValue;
use std::{path::Path, time::Duration};
use tokio::task::JoinSet;
use tokio::time::{Instant, timeout_at};

impl Profile {
    pub(super) fn large(self) -> bool {
        matches!(self, Self::Cycle | Self::Large)
    }

    pub(super) fn turnover(self) -> bool {
        matches!(self, Self::Cycle | Self::Turnover)
    }

    pub(super) fn check_read_options(self, local_verify: bool, ram: bool) -> Result<()> {
        if self == Self::Cycle && ram {
            return Err("cycle edges require uncached downloads".into());
        }
        if self == Self::Turnover && (local_verify || ram) {
            return Err("turnover edges require streamed proofs and uncached downloads".into());
        }
        Ok(())
    }

    pub(super) fn pin(self, identity: HeaderValue) -> HeaderValue {
        match self {
            Self::Standard => identity,
            Self::Cycle => incoming::cycle_member_pin(&identity),
            Self::Large => incoming::large_member_pin(&identity),
            Self::Turnover => incoming::disposable_member_pin(&identity),
        }
    }

    pub(super) fn connect(self, roster: &Roster) -> Result<Vec<Frontend>> {
        let mut owners = roster.connect()?;
        for peer in &mut owners {
            let identity = peer
                .replica
                .take()
                .ok_or("missing disposable owner identity")?;
            peer.replica = Some(self.pin(identity));
        }
        Ok(owners)
    }

    // Check the typed capability before probing the candidate's accounting.
    // Ordinary owners keep their established pinned capacity contract.
    pub(super) async fn check_peers(self, peers: &[Frontend]) -> Result<()> {
        let Some(first) = peers.first().filter(|_| self != Self::Standard) else {
            return Ok(());
        };
        // Each CLI operation uses a fresh shared unary pool. Bound concurrent
        // probes and include all groups in the same deadline.
        let width = first.unary.available_permits().max(1);
        let deadline = Instant::now() + Duration::from_secs(3);
        timeout_at(deadline, async {
            let mut checks = JoinSet::new();
            for group in peers.chunks(width) {
                for peer in group {
                    let peer = peer.clone();
                    checks.spawn(async move {
                        match self {
                            Self::Cycle => members::check_cycle_pin(&peer).await,
                            Self::Large => members::check_large_pin(&peer).await,
                            Self::Turnover => members::check_disposable_pin(&peer).await,
                            Self::Standard => unreachable!(),
                        }
                    });
                }
                while let Some(result) = checks.join_next().await {
                    result??;
                }
            }
            Ok(())
        })
        .await
        .map_err(|_| "owner capabilities timed out")?
    }

    pub(super) async fn create(self, file: &Path, blobs: &str, actions: &str) -> Result<()> {
        if self == Self::Standard {
            return Layout::create(file, blobs, actions);
        }
        let (entries, _) = layout::members(blobs, actions)?;
        let roster = Roster::checked(entries)?;
        let mut peers = roster.connect()?;
        // Only fresh turnover enrollment can select a storage type. Discovery
        // never supplies a pin. Recheck the whole explicit roster, including
        // the first owner, within one deadline on the same channels.
        let profile = timeout_at(Instant::now() + Duration::from_secs(3), async {
            let profile = if self == Self::Turnover && members::discover_cycle(&peers[0]).await? {
                Self::Cycle
            } else {
                self
            };
            for peer in &mut peers {
                let raw = peer.replica.take().ok_or("missing owner pin")?;
                peer.replica = Some(profile.pin(raw));
            }
            profile.check_peers(&peers).await?;
            Ok::<_, Box<dyn std::error::Error>>(profile)
        })
        .await
        .map_err(|_| "owner capabilities timed out")??;
        match profile {
            Self::Cycle => Layout::create_cycle(file, blobs, actions),
            Self::Large => Layout::create_large(file, blobs, actions),
            Self::Turnover => Layout::create_turnover(file, blobs, actions),
            Self::Standard => unreachable!(),
        }
    }
}
