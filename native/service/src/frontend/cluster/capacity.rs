//! Sample capacity at the owners in the committed local placement.
use super::{Ports, health};
use crate::{
    frontend::completion,
    incoming,
    wire::forge::migration::v1::{CapacityQuota, CapacityRequest, CapacityResponse},
};
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    error::Error,
    io::{self, Write},
    net::Ipv4Addr,
};
use tokio::{
    task::JoinSet,
    time::{Instant, timeout_at},
};
use tonic::{
    Code, Request, Status,
    metadata::{Ascii, MetadataMap, MetadataValue},
    transport::Endpoint,
};

type Reading = Result<CapacityResponse, &'static str>;
const METHOD: &str = "/forge.migration.v1.Migration/GetCapacity";
const REPLY_LIMIT: usize = 512;

pub(crate) async fn capacity(config: &str) -> Result<(), Box<dyn Error>> {
    let health::Topology {
        guard,
        members,
        ports,
        ..
    } = health::snapshot(config)?;
    let deadline = Instant::now() + health::PROBE_LIMIT;
    let mut pending = JoinSet::new();
    for (&port, identity) in ports.iter().flatten().zip(members.ids) {
        let endpoint = health::endpoint(Ipv4Addr::LOCALHOST, port)?;
        pending.spawn(async move { (port, probe(endpoint, identity, deadline).await) });
    }
    let mut readings = HashMap::new();
    while let Some(joined) = pending.join_next().await {
        let (port, reading) = joined?;
        readings.insert(port, reading);
    }
    drop(guard);

    let mut complete = true;
    let groups: Vec<_> = ports
        .into_iter()
        .enumerate()
        .map(|(index, ports)| {
            let readings = ports.map(|port| readings.remove(&port).expect("one probe per port"));
            complete &= readings.iter().all(Result::is_ok);
            group(index, ports, readings)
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

async fn probe(endpoint: Endpoint, identity: [u8; 32], deadline: Instant) -> Reading {
    timeout_at(deadline, async {
        let channel = endpoint.connect().await.map_err(|_| "transport_error")?;
        let mut client = tonic::client::Grpc::new(channel).max_decoding_message_size(REPLY_LIMIT);
        client.ready().await.map_err(|_| "transport_error")?;

        let pin = incoming::member_header(&identity);
        let expected = MetadataValue::try_from(pin.as_bytes()).expect("hex member identity");
        let mut request = Request::new(CapacityRequest {});
        request
            .metadata_mut()
            .insert(incoming::REPLICA, expected.clone());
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
        if trailers.contains_key(incoming::REPLICA) || !valid(&capacity) {
            return Err("invalid_response");
        }
        Ok(capacity)
    })
    .await
    .unwrap_or(Err("timeout"))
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

fn refusal(error: Status) -> &'static str {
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

fn group(index: usize, ports: Ports, readings: [Reading; 3]) -> Value {
    let mut minimum = Some([u64::MAX; 3]);
    let owners: [_; 3] = std::array::from_fn(|i| {
        let port = ports[i];
        match &readings[i] {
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
                owner(port, value, quotas)
            }
            Err(status) => {
                minimum = None;
                json!({ "port": port, "status": status, "capacity": null })
            }
        }
    });
    let headroom = minimum.map(|[bytes, objects, parts]| {
        json!({ "bytes": bytes.to_string(), "objects": objects.to_string(), "parts": parts.to_string() })
    });
    json!({ "group": index, "ports": ports, "owners": owners, "quota_headroom": headroom })
}

fn owner(
    port: u16,
    value: &CapacityResponse,
    [bytes, objects, parts]: [&CapacityQuota; 3],
) -> Value {
    let quota = |q: &CapacityQuota| {
        json!({
            "limit": q.limit.to_string(), "used": q.used.to_string(), "remaining": q.remaining.to_string()
        })
    };
    let sample = |n: Option<u64>| n.map(|x| x.to_string());
    json!({
        "port": port,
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
