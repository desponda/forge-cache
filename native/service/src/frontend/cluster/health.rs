//! Observe pinned owner endpoints without opening any cache store.
use super::{Placement, Ports, members, read_layout};
use crate::{api, frontend::completion, incoming, migration::Profile};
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
    client::{Grpc, GrpcService},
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

pub(super) fn owner_endpoint(port: u16) -> Result<Endpoint, Box<dyn Error>> {
    let address = super::super::owner_address::resolve(port)?;
    Ok(endpoint(*address.ip(), address.port())?)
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
    pub(super) profile: Profile,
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
        if next.large != members.large {
            return Err("pending membership changed its owner profile".into());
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
        profile: owner_profile(members.large),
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
    let profile = plan.profile;
    for (&port, &id) in plan.ports.iter().flatten().zip(plan.ids) {
        let endpoint = owner_endpoint(port)?;
        probes.spawn(async move {
            let started = Instant::now();
            let status = probe_profile(endpoint, id, profile, deadline).await;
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

pub(super) fn owner_profile(large: bool) -> Profile {
    if large {
        Profile::Large
    } else {
        Profile::Standard
    }
}

pub(super) fn owner_pin(id: &[u8; 32], profile: Profile) -> hyper::header::HeaderValue {
    let identity = incoming::member_header(id);
    match profile {
        Profile::Standard => identity,
        Profile::Large => incoming::large_member_pin(&identity),
    }
}

// Offline reclamation still uses the standard profile.
pub(super) async fn probe(
    endpoint: Endpoint,
    identity: [u8; 32],
    deadline: Instant,
) -> &'static str {
    probe_profile(endpoint, identity, Profile::Standard, deadline).await
}

async fn probe_profile(
    endpoint: Endpoint,
    identity: [u8; 32],
    profile: Profile,
    deadline: Instant,
) -> &'static str {
    let channel = match timeout_at(deadline, endpoint.connect()).await {
        Ok(Ok(channel)) => channel,
        Ok(Err(_)) => return "transport_error",
        Err(_) => return "timeout",
    };
    let pin = CapabilityPin::new(&identity, profile);
    let Ok(reply) = timeout_at(deadline, capability(channel.clone(), &pin, true)).await else {
        return "timeout";
    };
    match reply {
        Ok(Identity::Missing) => "wrong_role",
        Ok(Identity::Matching) => "ok",
        Ok(Identity::Other) => "identity_mismatch",
        Err(status)
            if status.code() == Code::Unavailable && status.message() == incoming::WRONG_MEMBER =>
        {
            // This unpinned follow-up distinguishes a different role from a
            // different disk. Only the pinned attempt can prove health.
            if matches!(
                timeout_at(deadline, capability(channel, &pin, false)).await,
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

#[derive(Debug, PartialEq, Eq)]
enum Identity {
    Missing,
    Matching,
    Other,
}

struct CapabilityPin {
    request: MetadataValue<Ascii>,
    identity: MetadataValue<Ascii>,
    profile: Profile,
}

impl CapabilityPin {
    fn new(id: &[u8; 32], profile: Profile) -> Self {
        let metadata = |header: hyper::header::HeaderValue| {
            MetadataValue::try_from(header.as_bytes()).expect("valid owner identity")
        };
        Self {
            request: metadata(owner_pin(id, profile)),
            identity: metadata(incoming::member_header(id)),
            profile,
        }
    }

    fn observed(&self, metadata: &tonic::metadata::MetadataMap) -> Identity {
        let (expected, other) = match self.profile {
            Profile::Standard => (incoming::REPLICA, incoming::LARGE_REPLICA),
            Profile::Large => (incoming::LARGE_REPLICA, incoming::REPLICA),
        };
        let pins = metadata.get_all(expected);
        let mut pins = pins.iter();
        match pins.next() {
            None => Identity::Missing,
            Some(value)
                if value == self.identity
                    && pins.next().is_none()
                    && !metadata.contains_key(other) =>
            {
                Identity::Matching
            }
            _ => Identity::Other,
        }
    }
}

async fn capability(
    channel: Channel,
    pin: &CapabilityPin,
    pinned: bool,
) -> Result<Identity, Status> {
    let channel = channel.map_response(|reply: Response<Body>| {
        if reply.status() == StatusCode::OK {
            completion::inspect(reply)
        } else {
            Status::data_loss("invalid owner capability HTTP status").into_http()
        }
    });
    capability_reply(channel, pin, pinned).await
}

async fn capability_reply<T>(
    channel: T,
    pin: &CapabilityPin,
    pinned: bool,
) -> Result<Identity, Status>
where
    T: GrpcService<Body>,
    T::ResponseBody: Send + 'static,
    <T::ResponseBody as hyper::body::Body>::Error: Into<Box<dyn Error + Send + Sync>>,
{
    let invalid = || Status::data_loss("invalid owner capability reply");
    let mut client = Grpc::new(channel).max_decoding_message_size(4096);
    let mut request = Request::new(api::GetCapabilitiesRequest::default());
    if pinned {
        request
            .metadata_mut()
            .insert(incoming::REPLICA, pin.request.clone());
    }
    client
        .ready()
        .await
        .map_err(|_| Status::unavailable("owner unavailable"))?;
    let response = client.server_streaming(
        request,
        PathAndQuery::from_static("/build.bazel.remote.execution.v2.Capabilities/GetCapabilities"),
        tonic_prost::ProstCodec::<api::GetCapabilitiesRequest, api::ServerCapabilities>::default(),
    ).await?;
    // The typed pin is for the request. Discovery returns the raw identity
    // in the header reserved for the specific owner profile.
    let identity = pin.observed(response.metadata());
    let mut body = completion::body(response)?;
    let capabilities = body.message().await?.ok_or_else(invalid)?;
    if body.message().await?.is_some() {
        return Err(invalid());
    }
    let trailers = completion::finish(&mut body).await?;
    if trailers.contains_key(incoming::REPLICA) || trailers.contains_key(incoming::LARGE_REPLICA) {
        return Ok(Identity::Other);
    }
    if identity == Identity::Matching
        && matches!(pin.profile, Profile::Large)
        && capabilities
            .cache_capabilities
            .as_ref()
            .map(|cas| cas.max_cas_blob_size_bytes)
            != Some(pin.profile.object_limit() as i64)
    {
        return Err(invalid());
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
        assert!(matches!(topology.profile, Profile::Standard));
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
                large: true,
                ..valid.clone()
            },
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

    #[test]
    fn a_large_placement_probes_its_current_and_prepared_roster_as_large() {
        let source = members::Members {
            large: true,
            ..initial()
        };
        let next = append(&source, NEW, 2);
        let topology = plan(&source, &BASE, Some(&next)).unwrap();
        assert!(matches!(topology.profile, Profile::Large));
        assert_eq!(topology.ports, [BASE[0], NEW]);
        assert_eq!(topology.ids, next.ids);
    }

    #[tokio::test]
    async fn capability_requires_the_exact_raw_large_identity_and_large_limit() {
        use http_body_util::StreamBody;
        use hyper::{
            HeaderMap, Request as HttpRequest,
            body::{Bytes, Frame},
            header::HeaderValue,
        };
        use prost::Message;
        use std::{convert::Infallible, future::ready};

        const LARGE: i64 = 128 << 20;
        const STANDARD: i64 = 16 << 20;
        let expected = "13".repeat(32);
        let wrong = "14".repeat(32);
        let typed = format!("large-v1.{expected}");
        let pin = CapabilityPin::new(&[0x13; 32], Profile::Large);

        for (fields, limit, terminal_pin, result) in [
            (
                vec![(incoming::LARGE_REPLICA, expected.as_str())],
                LARGE,
                false,
                Ok(Identity::Matching),
            ),
            (
                vec![(incoming::LARGE_REPLICA, wrong.as_str())],
                LARGE,
                false,
                Ok(Identity::Other),
            ),
            (
                vec![(incoming::REPLICA, expected.as_str())],
                STANDARD,
                false,
                Ok(Identity::Missing),
            ),
            (
                vec![(incoming::LARGE_REPLICA, typed.as_str())],
                LARGE,
                false,
                Ok(Identity::Other),
            ),
            (
                vec![(incoming::LARGE_REPLICA, expected.as_str())],
                STANDARD,
                false,
                Err(Code::DataLoss),
            ),
            (
                vec![(incoming::LARGE_REPLICA, expected.as_str())],
                LARGE,
                true,
                Ok(Identity::Other),
            ),
            (
                vec![
                    (incoming::LARGE_REPLICA, expected.as_str()),
                    (incoming::LARGE_REPLICA, expected.as_str()),
                ],
                LARGE,
                false,
                Ok(Identity::Other),
            ),
            (
                vec![
                    (incoming::LARGE_REPLICA, expected.as_str()),
                    (incoming::REPLICA, expected.as_str()),
                ],
                LARGE,
                false,
                Ok(Identity::Other),
            ),
        ] {
            let channel = tower::service_fn(|request: HttpRequest<Body>| {
                let pins = request.headers().get_all(incoming::REPLICA);
                assert_eq!(pins.iter().count(), 1);
                assert_eq!(pins.iter().next().unwrap().as_bytes(), typed.as_bytes());
                assert!(!request.headers().contains_key(incoming::LARGE_REPLICA));

                let bytes = api::ServerCapabilities {
                    cache_capabilities: Some(api::CacheCapabilities {
                        max_cas_blob_size_bytes: limit,
                        ..Default::default()
                    }),
                    ..Default::default()
                }
                .encode_to_vec();
                let mut message = vec![0];
                message.extend(u32::try_from(bytes.len()).unwrap().to_be_bytes());
                message.extend(bytes);

                let mut trailers = HeaderMap::new();
                trailers.insert("grpc-status", HeaderValue::from_static("0"));
                if terminal_pin {
                    trailers.insert(incoming::LARGE_REPLICA, expected.parse().unwrap());
                }
                let frames = [
                    Ok::<_, Infallible>(Frame::data(Bytes::from(message))),
                    Ok(Frame::trailers(trailers)),
                ];
                let mut response =
                    Response::new(Body::new(StreamBody::new(tokio_stream::iter(frames))));
                response
                    .headers_mut()
                    .insert("content-type", HeaderValue::from_static("application/grpc"));
                for &(name, value) in &fields {
                    response.headers_mut().append(name, value.parse().unwrap());
                }
                ready(Ok::<_, Infallible>(response))
            });
            assert_eq!(
                capability_reply(channel, &pin, true)
                    .await
                    .map_err(|status| status.code()),
                result,
                "{fields:?}"
            );
        }
    }
}
