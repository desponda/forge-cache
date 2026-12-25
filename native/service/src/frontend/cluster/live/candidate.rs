//! Keep one candidate transport for the entire unresolved replacement intent.

use super::super::stream;
use super::{Cluster, Frontend, Result, Route, connect_owner, rotation, union};
use crate::{
    api,
    frontend::completion,
    incoming::{REPLICA, member_header},
    wire::forge::migration::v1::{ListRequest, ListResponse},
};
use forge_service::store::{OBJECT_LIMIT, ReplacementIntent};
use sha2::{Digest, Sha256};
use std::sync::Arc;
use tokio::time::{Instant, timeout_at};
use tonic::{Request, Status, body::Body};
use tower::ServiceExt as _;

pub(super) struct Candidate {
    intent: ReplacementIntent,
    peer: Frontend,
    local_verify: bool,
}

impl Candidate {
    /// The coordinator has already checked the exact durable intent against
    /// membership and drained the original endpoint. This creates a lazy
    /// channel. Retain the handle even if the first confirmation fails.
    pub(super) fn new(current: &Route, intent: ReplacementIntent) -> Result<Self> {
        let (group, slot) = masked_slot(current, intent)?;
        if current.cluster.staging.is_some() {
            return Err("candidate creation requires the unstaged masked route".into());
        }
        #[cfg(feature = "guest-lab")]
        if !crate::guest::destination(intent.plan.port)?.is_loopback() {
            return Err("replacement candidate requires a loopback endpoint".into());
        }
        let masked = &current.cluster.shards[group][slot];
        if !shares_transport(masked, current.cluster.transport()) {
            return Err("masked owner does not share the authority transport pools".into());
        }
        let peer = Frontend {
            owner: connect_owner(intent.plan.port)?,
            replica: Some(member_header(&intent.plan.candidate)),
            ..masked.clone()
        };
        Ok(Self {
            intent,
            peer,
            local_verify: current.cluster.local_verify,
        })
    }

    /// Reuse this handle after a failed resume. Neither this clone nor its
    /// surviving siblings allocate another owner transport or body pool.
    pub(super) fn successor(&self, current: &Route, intent: ReplacementIntent) -> Result<Cluster> {
        if intent != self.intent {
            return Err("candidate belongs to a different replacement intent".into());
        }
        self.require_open()?;
        let (group, slot) = masked_slot(current, intent)?;
        let masked = &current.cluster.shards[group][slot];
        if self.local_verify != current.cluster.local_verify {
            return Err("candidate verification profile changed".into());
        }
        if !shares_transport(&self.peer, masked)
            || !shares_transport(&self.peer, current.cluster.transport())
        {
            return Err("candidate belongs to different authority transport pools".into());
        }
        let mut shards = current.cluster.shards.as_ref().clone();
        shards[group][slot] = self.peer.clone();
        let rotation = Arc::new(rotation::Rotation::new(shards.len()));
        Ok(Cluster {
            shards: Arc::new(shards),
            rotation,
            proofs: Arc::default(),
            staging: None,
            tolerate_one: false,
            ..current.cluster.clone()
        })
    }

    /// Check on every resume before creating or activating a bridge.
    /// Require a pinned standard capability reply and a bounded inventory page.
    pub(super) async fn confirm(&self, until: Instant) -> Result<()> {
        self.require_open()?;
        let expired = || Status::deadline_exceeded("replacement candidate confirmation timed out");
        if Instant::now() >= until {
            return Err(expired().into());
        }
        timeout_at(until, async {
            capabilities(&self.peer).await?;
            let page = completion::unary(
                self.peer.unary_channel()?,
                ListRequest { after: Vec::new() },
                "/forge.migration.v1.Migration/ListCas",
                tonic_prost::ProstCodec::default(),
                8192,
                |_| invalid_inventory(),
            )
            .await?;
            check_inventory(page)?;
            if self.local_verify {
                // The canonical empty blob is implicit, even on a fresh
                // candidate. This also tests the exact pinned verifier RPC.
                stream::check_peer(&self.peer, Sha256::digest([]).into(), 0, true).await?;
            }
            self.require_open()
        })
        .await
        .map_err(|_| expired())??;
        Ok(())
    }

    /// Close before waiting. Timeout and cancellation leave the endpoint
    /// fenced, and the same handle can retry the drain. Old route clones
    /// share the gate through the retained Arc<Owner>.
    pub(super) async fn retire(&self, until: Instant) -> Result<()> {
        self.peer.owner.begin_retirement();
        self.peer
            .owner
            .drain_retirement(until)
            .await
            .map_err(Into::into)
    }

    fn require_open(&self) -> std::result::Result<(), Status> {
        if self.peer.owner.is_retiring() {
            return Err(Status::failed_precondition(
                "replacement candidate transport retired",
            ));
        }
        Ok(())
    }
}

fn shares_transport(left: &Frontend, right: &Frontend) -> bool {
    Arc::ptr_eq(&left.unary, &right.unary)
        && Arc::ptr_eq(&left.transfers, &right.transfers)
        && Arc::ptr_eq(&left.transfer_waiters, &right.transfer_waiters)
        && Arc::ptr_eq(&left.upload_bodies, &right.upload_bodies)
        && Arc::ptr_eq(&left.read_bodies, &right.read_bodies)
}

fn masked_slot(current: &Route, intent: ReplacementIntent) -> Result<(usize, usize)> {
    let plan = intent.plan;
    let group = usize::from(plan.group);
    let slot = usize::from(plan.slot);
    let cluster = &current.cluster;
    let peers = cluster
        .shards
        .get(group)
        .ok_or("replacement group outside serving route")?;
    let fingerprint = format!(
        "{:x}",
        sha2::digest::Output::<sha2::Sha256>::from(plan.current.1)
    );
    if intent.id == 0
        || current.generation == 0
        || current.generation != plan.current.0
        || plan.current.1 == [0; 32]
        || current.fingerprint != fingerprint
        || current.generation.checked_add(1) != Some(plan.next.0)
        || plan.next.1 == [0; 32]
        || plan.next.1 == plan.current.1
        || plan.port == 0
        || plan.candidate == [0; 32]
        || current.follower.is_some()
        || current.follower_pin.is_some()
        || cluster.ram.is_some()
        || cluster.debt.is_some()
        || !cluster.tolerate_one
        || !cluster.local_actions()?.standard_store
        || cluster
            .shards
            .iter()
            .flatten()
            .filter(|peer| peer.owner.is_masked())
            .count()
            != 1
        || slot >= peers.len()
        || peers
            .iter()
            .zip(plan.members)
            .enumerate()
            .any(|(at, (peer, pin))| {
                pin == [0; 32]
                    || plan.members[..at].contains(&pin)
                    || peer.owner.is_masked() != (at == slot)
                    || (at != slot && peer.owner.is_retiring())
                    || peer.replica.as_ref() != Some(&member_header(&pin))
            })
    {
        return Err("serving route differs from masked replacement predecessor".into());
    }
    let offered = member_header(&plan.candidate);
    if cluster
        .shards
        .iter()
        .flatten()
        .any(|peer| peer.replica.as_ref() == Some(&offered))
    {
        return Err("replacement candidate pin is already enrolled".into());
    }
    Ok((group, slot))
}

async fn capabilities(peer: &Frontend) -> std::result::Result<(), Status> {
    let invalid = || Status::data_loss("invalid replacement candidate capability reply");
    let expected = peer.replica.as_ref().ok_or_else(invalid)?;
    let channel = peer
        .unary_channel()?
        .map_response(|reply: hyper::Response<Body>| {
            if reply.status() == hyper::StatusCode::OK {
                reply
            } else {
                Status::data_loss("invalid replacement candidate capability HTTP status")
                    .into_http()
            }
        });
    let mut grpc = tonic::client::Grpc::new(channel).max_decoding_message_size(4096);
    grpc.ready()
        .await
        .map_err(|_| Status::unavailable("replacement candidate unavailable"))?;
    let reply = grpc.server_streaming(
        Request::new(api::GetCapabilitiesRequest::default()),
        hyper::http::uri::PathAndQuery::from_static(
            "/build.bazel.remote.execution.v2.Capabilities/GetCapabilities",
        ),
        tonic_prost::ProstCodec::<api::GetCapabilitiesRequest, api::ServerCapabilities>::default(),
    ).await?;
    let pins = reply.metadata().get_all(REPLICA);
    let mut pins = pins.iter();
    if pins.next().map(|pin| pin.as_encoded_bytes()) != Some(expected.as_bytes())
        || pins.next().is_some()
    {
        return Err(invalid());
    }
    let mut body = completion::body(reply)?;
    let caps = body
        .message()
        .await?
        .and_then(|caps| caps.cache_capabilities)
        .ok_or_else(invalid)?;
    if caps.max_cas_blob_size_bytes != OBJECT_LIMIT as i64
        || !caps.digest_functions.contains(&1)
        || body
            .message()
            .await
            .map_err(completion::after_evidence)?
            .is_some()
        || completion::finish(&mut body)
            .await
            .map_err(completion::after_evidence)?
            .contains_key(REPLICA)
    {
        return Err(invalid());
    }
    Ok(())
}

fn invalid_inventory() -> Status {
    Status::data_loss("invalid replacement candidate inventory")
}

fn check_inventory(page: ListResponse) -> std::result::Result<(), Status> {
    let len = page.entries.len();
    if len > union::ROWS || (page.more && len != union::ROWS) {
        return Err(invalid_inventory());
    }
    let mut previous = None;
    for entry in page.entries {
        let key: [u8; 32] = entry.digest.try_into().map_err(|_| invalid_inventory())?;
        if previous.is_some_and(|last| last >= key)
            || !(1..=OBJECT_LIMIT as u64).contains(&entry.size)
        {
            return Err(invalid_inventory());
        }
        previous = Some(key);
    }
    if page.more && previous == Some([u8::MAX; 32]) {
        return Err(invalid_inventory());
    }
    Ok(())
}

#[cfg(test)]
mod tests;
