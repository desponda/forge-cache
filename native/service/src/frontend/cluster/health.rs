//! Observe pinned owner endpoints without opening any cache store.
use super::{Placement, Ports, members, read_layout};
use crate::{api, frontend::completion, incoming};
use hyper::{Response, StatusCode, http::uri::PathAndQuery};
use serde_json::{Value, json};
use std::{
    collections::{HashMap, HashSet},
    error::Error,
    fs::File,
    io::{self, Write},
    net::Ipv4Addr,
    path::Path,
    time::Duration,
};
use tokio::{
    task::JoinSet,
    time::{Instant, timeout_at},
};
use tonic::{
    Code, Request, Status,
    body::Body,
    client::Grpc,
    metadata::{Ascii, MetadataValue},
    transport::{Channel, Endpoint},
};
use tower::ServiceExt;

pub(super) const PROBE_LIMIT: Duration = Duration::from_secs(2);

pub(super) struct Topology {
    pub guard: File,
    pub members: members::Members,
    pub base: Vec<Ports>,
}

pub(super) fn snapshot(dir: &str) -> Result<Topology, Box<dyn Error>> {
    let root = Path::new(dir);
    let guard = members::lock(root, true)?;
    let base = read_layout(dir)?;
    let members = members::Members::snapshot(root, &base)?;
    Ok(Topology {
        guard,
        members,
        base,
    })
}

pub(super) fn endpoint(ip: Ipv4Addr, port: u16) -> Result<Endpoint, tonic::transport::Error> {
    Ok(Endpoint::from_shared(format!("http://{ip}:{port}"))?
        .buffer_size(1)
        .http2_max_header_list_size(4096))
}

pub(crate) async fn health(dir: &str) -> Result<(), Box<dyn Error>> {
    let Topology {
        guard,
        members,
        base,
    } = snapshot(dir)?;
    let (full, groups, _) = observe(&members, &base, None).await?;
    drop(guard);

    let report = json!({ "generation": members.generation, "groups": groups });
    writeln!(io::stdout().lock(), "{report}")?;
    if full {
        Ok(())
    } else {
        Err("one or more committed owners failed their capability probe".into())
    }
}

type Observation = (bool, Vec<Value>, Option<Value>);
type Outcomes = HashMap<u16, (&'static str, u128)>;

pub(super) struct Plan<'a> {
    pub(super) ports: Vec<Ports>,
    pub(super) ids: &'a [[u8; 32]],
    pub(super) current: Placement,
    pub(super) destination: Option<(u16, usize)>,
}

impl Plan<'_> {
    pub(super) fn current_buckets(&self) -> Vec<usize> {
        let mut buckets = vec![0; self.current.weights().len()];
        for &group in self.current.buckets() {
            buckets[usize::from(group)] += 1;
        }
        buckets
    }
}

pub(super) fn checked_ports(
    members: &members::Members,
    base: &[Ports],
) -> Result<Vec<Ports>, Box<dyn Error>> {
    let ports = members.ports(base)?;
    let mut seen = HashSet::with_capacity(ports.len() * 3);
    if members.generation <= members.added.len() as u64
        || members.ids.len() != ports.len() * 3
        || members
            .ids
            .iter()
            .any(|id| *id == [0; 32] || !seen.insert(*id))
    {
        return Err("invalid generation or member identities".into());
    }
    Ok(ports)
}

pub(super) fn plan<'a>(
    members: &'a members::Members,
    base: &[Ports],
    pending: Option<&'a members::Members>,
) -> Result<Plan<'a>, Box<dyn Error>> {
    let mut ports = checked_ports(members, base)?;
    let mut ids = members.ids.as_slice();
    let current = members.placements(base)?.pop().ok_or("missing placement")?;
    let destination = if let Some(next) = pending {
        let Some([(_, weight)]) = next.added.strip_prefix(members.added.as_slice()) else {
            return Err("pending membership must append one triple to the current layout".into());
        };
        if !next.ids.starts_with(ids) || members.generation.checked_add(1) != Some(next.generation)
        {
            return Err(
                "pending membership must preserve current identities and advance generation".into(),
            );
        }
        ports = checked_ports(next, base)?;
        ids = &next.ids;
        let placement = current.append(*weight)?;
        let destination_group = (ports.len() - 1) as u8;
        let buckets = placement
            .buckets()
            .iter()
            .filter(|&&group| group == destination_group)
            .count();
        Some((*weight, buckets))
    } else {
        None
    };
    #[cfg(feature = "guest-lab")]
    crate::guest::validate(&ports)?;
    Ok(Plan {
        ports,
        ids,
        current,
        destination,
    })
}

pub(super) async fn observe(
    members: &members::Members,
    base: &[Ports],
    pending: Option<&members::Members>,
) -> Result<Observation, Box<dyn Error>> {
    let plan = plan(members, base, pending)?;
    // The plan contains unique ports. Probe each once even when the pending
    // placement contains the complete current prefix.
    let deadline = Instant::now() + PROBE_LIMIT;
    let mut probes = JoinSet::new();
    for (&port, &id) in plan.ports.iter().flatten().zip(plan.ids) {
        #[cfg(not(feature = "guest-lab"))]
        let ip = std::net::Ipv4Addr::LOCALHOST;
        #[cfg(feature = "guest-lab")]
        let ip = crate::guest::destination(port)?;
        let endpoint = endpoint(ip, port)?;
        probes.spawn(async move {
            let started = Instant::now();
            let status = probe(endpoint, id, deadline).await;
            (port, status, started.elapsed().as_millis())
        });
    }
    let mut outcomes = HashMap::with_capacity(plan.ids.len());
    while let Some(joined) = probes.join_next().await {
        let (port, status, elapsed_ms) = joined?;
        outcomes.insert(port, (status, elapsed_ms));
    }
    Ok(report(&plan, &outcomes))
}

fn report(plan: &Plan<'_>, outcomes: &Outcomes) -> Observation {
    let buckets = plan.current_buckets();
    let full = outcomes.values().all(|(status, _)| *status == "ok");
    let groups = plan
        .ports
        .iter()
        .zip(plan.current.weights())
        .enumerate()
        .map(|(group, (ports, weight))| {
            group_report(group, ports, *weight, buckets[group], outcomes)
        })
        .collect();
    let pending = plan.destination.map(|(weight, buckets)| {
        let group = plan.current.weights().len();
        group_report(group, &plan.ports[group], weight, buckets, outcomes)
    });
    (full, groups, pending)
}

fn group_report(
    group: usize,
    ports: &Ports,
    weight: u16,
    buckets: usize,
    outcomes: &Outcomes,
) -> Value {
    let mut responding_members = 0;
    let owners = ports.map(|port| {
        let (status, elapsed_ms) = outcomes[&port];
        responding_members += usize::from(status == "ok");
        json!({ "port": port, "status": status, "elapsed_ms": elapsed_ms })
    });
    let status = match responding_members {
        3 => "full",
        2 => "one_unavailable",
        1 => "two_unavailable",
        _ => "lost",
    };
    json!({
        "group": group, "ports": ports, "weight": weight, "buckets": buckets,
        "owners": owners, "responding_members": responding_members, "status": status
    })
}

pub(super) async fn probe(
    endpoint: Endpoint,
    identity: [u8; 32],
    deadline: Instant,
) -> &'static str {
    let channel = match timeout_at(deadline, endpoint.connect()).await {
        Ok(Ok(channel)) => channel,
        Ok(Err(_)) => return "transport_error",
        Err(_) => return "timeout",
    };
    let identity = incoming::member_header(&identity);
    let expected = MetadataValue::try_from(identity.as_bytes()).expect("hex member identity");
    let Ok(reply) = timeout_at(deadline, capability(channel.clone(), &expected, true)).await else {
        return "timeout";
    };
    match reply {
        Ok(Identity::Missing) => "wrong_role",
        Ok(Identity::Matching) => "ok",
        Ok(Identity::Other) => "identity_mismatch",
        Err(status)
            if status.code() == Code::Unavailable
                && status.message() == crate::incoming::WRONG_MEMBER =>
        {
            // The admission layer rejects the pin for both an unexpected store
            // and a non-member role. A read-only follow-up can identify the role.
            // It never makes a rejected pin count as a successful probe.
            if matches!(
                timeout_at(deadline, capability(channel, &expected, false)).await,
                Ok(Ok(Identity::Missing))
            ) {
                "wrong_role"
            } else {
                "identity_mismatch"
            }
        }
        Err(status) if status.source().is_some() => "transport_error",
        Err(_) => "rpc_error",
    }
}

enum Identity {
    Missing,
    Matching,
    Other,
}

async fn capability(
    channel: Channel,
    expected: &MetadataValue<Ascii>,
    pinned: bool,
) -> Result<Identity, Status> {
    let invalid = || Status::data_loss("invalid owner capability reply");
    let channel = channel.map_response(|reply: Response<Body>| {
        if reply.status() == StatusCode::OK {
            reply
        } else {
            Status::data_loss("invalid owner capability HTTP status").into_http()
        }
    });
    let mut client = Grpc::new(channel).max_decoding_message_size(4096);
    let mut request = Request::new(api::GetCapabilitiesRequest::default());
    if pinned {
        request
            .metadata_mut()
            .insert(incoming::REPLICA, expected.clone());
    }
    client
        .ready()
        .await
        .map_err(|_| Status::unavailable("owner unavailable"))?;
    // The generated unary client merges trailers into the response metadata
    // and drains extra messages. Check the pin before consuming the body and
    // require one message followed by one successful terminal status.
    let response = client.server_streaming(
        request,
        PathAndQuery::from_static("/build.bazel.remote.execution.v2.Capabilities/GetCapabilities"),
        tonic_prost::ProstCodec::<api::GetCapabilitiesRequest, api::ServerCapabilities>::default(),
    ).await?;
    let identity = {
        let pins = response.metadata().get_all(incoming::REPLICA);
        let mut pins = pins.iter();
        match pins.next() {
            None => Identity::Missing,
            Some(value) if value == expected && pins.next().is_none() => Identity::Matching,
            _ => Identity::Other,
        }
    };
    let mut body = completion::body(response)?;
    if body.message().await?.is_none() || body.message().await?.is_some() {
        return Err(invalid());
    }
    let trailers = completion::finish(&mut body).await?;
    if trailers.contains_key(incoming::REPLICA) {
        return Ok(Identity::Other);
    }
    Ok(identity)
}

#[cfg(test)]
mod tests {
    use super::*;

    const BASE: [Ports; 1] = [[19101, 19102, 19103]];
    const NEW: Ports = [19104, 19105, 19106];

    fn initial() -> members::Members {
        members::Members {
            large: false,
            ids: vec![[1; 32], [2; 32], [3; 32]],
            generation: 1,
            added: Vec::new(),
        }
    }

    fn append(current: &members::Members, ports: Ports, weight: u16) -> members::Members {
        let mut next = current.clone();
        next.added.push((ports, weight));
        next.generation += 1;
        let first = next.ids.len() as u8 + 1;
        next.ids.extend((first..first + 3).map(|n| [n; 32]));
        next
    }

    #[test]
    fn pending_health_preserves_the_current_bucket_map_and_includes_failed_destination() {
        let source = initial();
        let next = append(&source, NEW, 2);
        let topology = plan(&source, &BASE, Some(&next)).unwrap();
        assert_eq!(topology.ports, [BASE[0], NEW]);
        assert_eq!(topology.ids, next.ids);
        let mut outcomes: Outcomes = [BASE[0], NEW]
            .into_iter()
            .flatten()
            .map(|port| (port, ("ok", 1)))
            .collect();
        outcomes.insert(NEW[1], ("identity_mismatch", 2));
        let (full, groups, destination) = report(&topology, &outcomes);
        let destination = destination.unwrap();
        assert!(!full);
        assert_eq!(groups.len(), 1);
        assert_eq!(groups[0]["buckets"], 65_536);
        assert_eq!(groups[0]["status"], "full");
        assert_eq!(destination["group"], 1);
        assert_eq!(destination["weight"], 2);
        assert_eq!(destination["buckets"], 43_691);
        assert_eq!(destination["responding_members"], 2);
        assert_eq!(destination["owners"][1]["status"], "identity_mismatch");
        assert_eq!(destination["status"], "one_unavailable");
    }

    #[test]
    fn pending_health_rejects_changed_prefix_duplicate_pins_and_overlapping_ports() {
        let source = append(&initial(), NEW, 1);
        let valid = append(&source, [19107, 19108, 19109], 1);
        assert!(plan(&source, &BASE, Some(&valid)).is_ok());
        assert!(plan(&source, &BASE, Some(&source)).is_err());
        assert!(plan(&initial(), &BASE, Some(&valid)).is_err());
        for invalid in [
            members::Members {
                generation: valid.generation + 1,
                ..valid.clone()
            },
            members::Members {
                added: vec![(NEW, 2), valid.added[1]],
                ..valid.clone()
            },
            members::Members {
                added: vec![valid.added[0], ([19107, 19108, 19102], 1)],
                ..valid.clone()
            },
        ] {
            assert!(plan(&source, &BASE, Some(&invalid)).is_err());
        }
        let mut changed = valid.clone();
        changed.ids.swap(0, 1);
        assert!(plan(&source, &BASE, Some(&changed)).is_err());
        let mut duplicate = valid;
        duplicate.ids[8] = duplicate.ids[0];
        assert!(plan(&source, &BASE, Some(&duplicate)).is_err());
    }
}
