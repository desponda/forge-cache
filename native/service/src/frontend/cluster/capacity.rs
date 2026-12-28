//! Sample capacity at the owners in the committed local placement.
use super::{Frontend, Ports, health};
use crate::{
    frontend::completion,
    incoming,
    wire::forge::migration::v1::{CapacityQuota, CapacityRequest, CapacityResponse},
};
use hyper::header::HeaderValue;
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    error::Error,
    io::{self, Write},
    net::Ipv4Addr,
    sync::Arc,
};
use tokio::{
    sync::Semaphore,
    task::JoinSet,
    time::{Instant, timeout_at},
};
use tonic::{
    Code, Request, Status,
    body::Body,
    client::GrpcService,
    metadata::{Ascii, MetadataMap, MetadataValue},
    transport::Endpoint,
};

use crate::migration::{LARGE_INVENTORY, LARGE_INVENTORY_VERSION, Profile};

pub(super) type Reading = Result<CapacityResponse, &'static str>;
const METHOD: &str = "/forge.migration.v1.Migration/GetCapacity";
const REPLY_LIMIT: usize = 512;

pub(crate) async fn capacity(config: &str) -> Result<(), Box<dyn Error>> {
    let health::Topology {
        guard,
        members,
        base,
    } = health::snapshot(config)?;
    let ports = health::checked_ports(&members, &base)?;
    #[cfg(feature = "guest-lab")]
    crate::guest::validate(&ports)?;
    let readings = probe_groups(
        &ports,
        &members.ids,
        health::owner_profile(members.large),
        Probe::Observation,
    )
    .await?;
    drop(guard);

    let mut complete = true;
    let groups: Vec<_> = ports
        .into_iter()
        .zip(readings)
        .enumerate()
        .map(|(index, (ports, readings))| {
            complete &= readings.iter().all(Result::is_ok);
            group(index, Some(ports), readings)
        })
        .collect();
    let report =
        json!({ "generation": members.generation, "complete": complete, "groups": groups });
    writeln!(io::stdout().lock(), "{report}")?;
    if complete {
        Ok(())
    } else {
        Err("one or more committed owners failed their capacity probe".into())
    }
}

#[derive(Clone, Copy)]
pub(super) enum Probe {
    Observation,
    Recovery,
}

impl Probe {
    // An active repair can briefly hold the store lock when a replacement
    // coordinator resumes. Retry only the refused owner, on the original
    // channel with the same pin. Observations still report pressure immediately.
    async fn read<F: Future<Output = Reading>>(
        self,
        deadline: Instant,
        mut request: impl FnMut() -> F,
    ) -> Reading {
        let delays: &[u64] = match self {
            Self::Observation => &[],
            Self::Recovery => &[10, 40, 160, 320],
        };
        let mut delays = delays.iter();
        loop {
            if Instant::now() >= deadline {
                return Err("timeout");
            }
            let result = request().await;
            if !matches!(result, Err("busy")) {
                return result;
            }
            let Some(&delay) = delays.next() else {
                return result;
            };
            let retry = Instant::now() + std::time::Duration::from_millis(delay);
            if retry >= deadline {
                return result;
            }
            tokio::time::sleep_until(retry).await;
        }
    }
}

/// Callers validate the placement and its ordered identities before probing.
pub(super) async fn probe_groups(
    ports: &[Ports],
    identities: &[[u8; 32]],
    profile: Profile,
    purpose: Probe,
) -> Result<Vec<[Reading; 3]>, Box<dyn Error>> {
    let deadline = Instant::now() + health::PROBE_LIMIT;
    let mut pending = JoinSet::new();
    for (&port, &identity) in ports.iter().flatten().zip(identities) {
        let endpoint = health::endpoint(Ipv4Addr::LOCALHOST, port)?;
        pending.spawn(async move {
            (
                port,
                probe(endpoint, identity, profile, deadline, purpose).await,
            )
        });
    }
    let mut readings = HashMap::with_capacity(identities.len());
    while let Some(joined) = pending.join_next().await {
        let (port, reading) = joined?;
        readings.insert(port, reading);
    }
    Ok(ports
        .iter()
        .map(|ports| ports.map(|port| readings.remove(&port).expect("one probe per port")))
        .collect())
}

async fn probe(
    endpoint: Endpoint,
    identity: [u8; 32],
    profile: Profile,
    deadline: Instant,
    purpose: Probe,
) -> Reading {
    timeout_at(deadline, async {
        let channel = endpoint.connect().await.map_err(|_| "transport_error")?;
        let pin = health::owner_pin(&identity, profile);
        purpose
            .read(deadline, || {
                request_capacity(channel.clone(), &pin, profile)
            })
            .await
    })
    .await
    .unwrap_or(Err("timeout"))
}

pub(super) async fn observe(
    shards: &[[Frontend; 3]],
    pool: &Arc<Semaphore>,
    profile: Profile,
) -> Result<Value, tokio::task::JoinError> {
    let deadline = Instant::now() + health::PROBE_LIMIT;
    let mut pending = JoinSet::new();
    for (group, peers) in shards.iter().enumerate() {
        for (slot, peer) in peers.iter().enumerate() {
            let peer = Frontend {
                unary: pool.clone(),
                ..peer.clone()
            };
            pending.spawn(async move {
                let reply = timeout_at(deadline, async {
                    let pin = peer.replica.as_ref().ok_or("identity_mismatch")?;
                    let channel = peer.unary_channel().map_err(refusal)?;
                    request_capacity(channel, pin, profile).await
                })
                .await
                .unwrap_or(Err("timeout"));
                (group, slot, reply)
            });
        }
    }
    let mut groups = Vec::with_capacity(shards.len());
    groups.resize_with(shards.len(), || [None, None, None]);
    while let Some(joined) = pending.join_next().await {
        let (group, slot, reading) = joined?;
        groups[group][slot] = Some(reading);
    }
    let mut complete = true;
    let groups: Vec<_> = groups
        .into_iter()
        .enumerate()
        .map(|(index, replies)| {
            let replies = replies.map(|reading| reading.expect("one probe per owner"));
            complete &= replies.iter().all(Result::is_ok);
            group(index, None, replies)
        })
        .collect();
    Ok(json!({ "complete": complete, "groups": groups }))
}

pub(super) async fn request_capacity<T>(channel: T, pin: &HeaderValue, profile: Profile) -> Reading
where
    T: GrpcService<Body>,
    T::ResponseBody: Send + 'static,
    <T::ResponseBody as hyper::body::Body>::Error: Into<Box<dyn Error + Send + Sync>>,
{
    let mut client = tonic::client::Grpc::new(channel).max_decoding_message_size(REPLY_LIMIT);
    client.ready().await.map_err(|_| "transport_error")?;

    let expected = MetadataValue::try_from(pin.as_bytes()).expect("hex member identity");
    let mut request = Request::new(CapacityRequest {});
    request
        .metadata_mut()
        .insert(incoming::REPLICA, expected.clone());
    if matches!(profile, Profile::Large) {
        request.metadata_mut().insert(
            LARGE_INVENTORY,
            MetadataValue::from_static(LARGE_INVENTORY_VERSION),
        );
    }
    // Inspect one message and its clean terminal status separately. The
    // generated unary client merges initial headers and trailers.
    let reply = client
        .server_streaming(
            request,
            hyper::http::uri::PathAndQuery::from_static(METHOD),
            tonic_prost::ProstCodec::<CapacityRequest, CapacityResponse>::default(),
        )
        .await
        .map_err(refusal)?;
    check_pin(reply.metadata(), &expected)?;
    if reply.metadata().contains_key(incoming::LARGE_REPLICA)
        || reply.metadata().contains_key(incoming::DISPOSABLE_REPLICA)
        || reply.metadata().contains_key(incoming::CYCLE_REPLICA)
        || !profile.accepts(reply.metadata())
    {
        return Err("invalid_response");
    }
    let mut input = completion::body(reply).map_err(|_| "invalid_response")?;
    let capacity = input
        .message()
        .await
        .map_err(|_| "invalid_response")?
        .ok_or("invalid_response")?;
    if input
        .message()
        .await
        .map_err(|_| "invalid_response")?
        .is_some()
    {
        return Err("invalid_response");
    }
    let trailers = completion::finish(&mut input)
        .await
        .map_err(|_| "invalid_response")?;
    if trailers.contains_key(incoming::REPLICA)
        || trailers.contains_key(incoming::LARGE_REPLICA)
        || trailers.contains_key(incoming::DISPOSABLE_REPLICA)
        || trailers.contains_key(incoming::CYCLE_REPLICA)
        || trailers.contains_key(LARGE_INVENTORY)
        || !valid(&capacity)
    {
        return Err("invalid_response");
    }
    Ok(capacity)
}

fn check_pin(metadata: &MetadataMap, expected: &MetadataValue<Ascii>) -> Result<(), &'static str> {
    let pins = metadata.get_all(incoming::REPLICA);
    let mut pins = pins.iter();
    if pins.next() == Some(expected) && pins.next().is_none() {
        Ok(())
    } else {
        Err("identity_mismatch")
    }
}

pub(super) fn refusal(error: Status) -> &'static str {
    match error.code() {
        Code::Unavailable if error.message() == incoming::WRONG_MEMBER => "identity_mismatch",
        Code::Unavailable if error.message() == crate::migration::STORE_BUSY => "busy",
        Code::ResourceExhausted => "busy",
        Code::Unimplemented => "unsupported",
        _ if error.source().is_some() => "transport_error",
        _ => "rpc_error",
    }
}

fn valid(value: &CapacityResponse) -> bool {
    let [Some(bytes), Some(objects), Some(parts)] = quotas(value) else {
        return false;
    };
    [bytes, objects, parts]
        .into_iter()
        .all(|q| q.limit.checked_sub(q.used) == Some(q.remaining))
        && value
            .committed_end_bytes
            .checked_add(value.reserved_tail_bytes)
            .and_then(|end| end.checked_add(value.action_result_bytes))
            == Some(bytes.used)
        && value
            .indexed_chunk_bytes
            .is_none_or(|size| size <= value.committed_end_bytes)
        && objects.used <= parts.used
}

fn quotas(value: &CapacityResponse) -> [Option<&CapacityQuota>; 3] {
    [
        value.bytes.as_ref(),
        value.objects.as_ref(),
        value.parts.as_ref(),
    ]
}

pub(super) fn group(index: usize, ports: Option<Ports>, readings: [Reading; 3]) -> Value {
    let mut minimum = Some([u64::MAX; 3]);
    let owners: [_; 3] = std::array::from_fn(|i| {
        let mut row = match &readings[i] {
            Ok(value) => {
                let quotas = quotas(value).map(|q| q.expect("validated quota"));
                if !value.segment_writable {
                    minimum = None;
                }
                if let Some(remaining) = &mut minimum {
                    for (slot, quota) in remaining.iter_mut().zip(quotas) {
                        *slot = (*slot).min(quota.remaining);
                    }
                }
                owner(value, quotas)
            }
            Err(status) => {
                minimum = None;
                json!({ "status": status, "capacity": null })
            }
        };
        if let Some(ports) = ports {
            row["port"] = json!(ports[i]);
        } else {
            row["slot"] = json!(i);
        }
        row
    });
    let headroom = minimum.map(|[bytes, objects, parts]| {
        json!({ "bytes": bytes.to_string(), "objects": objects.to_string(), "parts": parts.to_string() })
    });
    let mut report = json!({ "group": index, "owners": owners, "quota_headroom": headroom });
    if let Some(ports) = ports {
        report["ports"] = json!(ports);
    }
    report
}

fn owner(value: &CapacityResponse, [bytes, objects, parts]: [&CapacityQuota; 3]) -> Value {
    let quota = |q: &CapacityQuota| {
        json!({
            "limit": q.limit.to_string(), "used": q.used.to_string(), "remaining": q.remaining.to_string()
        })
    };
    let sample = |n: Option<u64>| n.map(|x| x.to_string());
    json!({
        "status": "ok",
        "capacity": {
            "bytes": quota(bytes),
            "objects": quota(objects),
            "parts": quota(parts),
            "committed_end_bytes": value.committed_end_bytes.to_string(),
            "reserved_tail_bytes": value.reserved_tail_bytes.to_string(),
            "action_result_bytes": value.action_result_bytes.to_string(),
            "indexed_chunk_bytes": sample(value.indexed_chunk_bytes),
            "segment_writable": value.segment_writable,
            "payload_file_bytes": sample(value.payload_file_bytes),
            "payload_allocated_bytes": sample(value.payload_allocated_bytes),
            "index_file_bytes": sample(value.index_file_bytes),
            "index_allocated_bytes": sample(value.index_allocated_bytes),
            "payload_filesystem_available_bytes": sample(value.payload_filesystem_available_bytes),
            "index_filesystem_available_bytes": sample(value.index_filesystem_available_bytes),
        }
    })
}

#[cfg(test)]
mod tests;
