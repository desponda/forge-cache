//! Observe the committed owner endpoints without opening any cache store.
use super::{Ports, members, placement::Placement, read_layout};
use crate::{api, frontend::CapabilitiesClient, incoming};
use serde_json::json;
use std::{
    collections::HashMap,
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
use tonic::{Code, Request, metadata::MetadataValue, transport::Endpoint};

pub(super) const PROBE_LIMIT: Duration = Duration::from_secs(2);

pub(super) struct Topology {
    pub guard: File,
    pub members: members::Members,
    pub ports: Vec<Ports>,
    pub placement: Placement,
}

pub(super) fn snapshot(dir: &str) -> Result<Topology, Box<dyn Error>> {
    let root = Path::new(dir);
    let guard = members::lock(root, true)?;
    let base = read_layout(dir)?;
    let members = members::Members::snapshot(root, &base)?;
    let ports = members.ports(&base)?;
    #[cfg(feature = "guest-lab")]
    crate::guest::validate(&ports)?;
    let placement = members
        .placements(&base)?
        .pop()
        .ok_or("missing placement")?;
    Ok(Topology {
        guard,
        members,
        ports,
        placement,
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
        ports,
        placement,
    } = snapshot(dir)?;
    let mut buckets = vec![0; ports.len()];
    for &group in placement.buckets() {
        buckets[usize::from(group)] += 1;
    }

    // Validation caps the map at 24 disjoint ports. Probe them under a common
    // deadline so slow listeners cannot compound the hold on the shared lock.
    let deadline = Instant::now() + PROBE_LIMIT;
    let mut pending = JoinSet::new();
    for (&port, id) in ports.iter().flatten().zip(members.ids) {
        #[cfg(not(feature = "guest-lab"))]
        let ip = Ipv4Addr::LOCALHOST;
        #[cfg(feature = "guest-lab")]
        let ip = crate::guest::destination(port)?;
        let endpoint = endpoint(ip, port)?;
        pending.spawn(async move {
            let started = Instant::now();
            let status = probe(endpoint, id, deadline).await;
            (port, status, started.elapsed().as_millis())
        });
    }
    let mut outcomes = HashMap::new();
    while let Some(joined) = pending.join_next().await {
        let (port, status, elapsed_ms) = joined?;
        outcomes.insert(port, (status, elapsed_ms));
    }
    drop(guard);

    let mut full = true;
    let groups: Vec<_> = ports
        .iter()
        .zip(placement.weights())
        .enumerate()
        .map(|(group, (ports, weight))| {
            let mut responding_members = 0;
            let owners = ports.map(|port| {
                let (status, elapsed_ms) = outcomes[&port];
                responding_members += usize::from(status == "ok");
                json!({ "port": port, "status": status, "elapsed_ms": elapsed_ms })
            });
            full &= responding_members == ports.len();
            let status = match responding_members {
                3 => "full",
                2 => "one_unavailable",
                1 => "two_unavailable",
                _ => "lost",
            };
            json!({
                "group": group, "ports": ports, "weight": weight, "buckets": buckets[group],
                "owners": owners, "responding_members": responding_members, "status": status
            })
        })
        .collect();
    let report = json!({ "generation": members.generation, "groups": groups });
    writeln!(io::stdout().lock(), "{report}")?;
    if full {
        Ok(())
    } else {
        Err("one or more committed owners failed their capability probe".into())
    }
}

async fn probe(endpoint: Endpoint, identity: [u8; 32], deadline: Instant) -> &'static str {
    let channel = match timeout_at(deadline, endpoint.connect()).await {
        Ok(Ok(channel)) => channel,
        Ok(Err(_)) => return "transport_error",
        Err(_) => return "timeout",
    };
    let mut client = CapabilitiesClient::new(channel).max_decoding_message_size(4096);
    let identity = incoming::member_header(&identity);
    let expected = MetadataValue::try_from(identity.as_bytes()).expect("hex member identity");
    let mut request = Request::new(api::GetCapabilitiesRequest::default());
    request
        .metadata_mut()
        .insert(incoming::REPLICA, expected.clone());
    let Ok(reply) = timeout_at(deadline, client.get_capabilities(request)).await else {
        return "timeout";
    };
    match reply {
        Ok(reply) => {
            let actual = reply.metadata().get_all(incoming::REPLICA);
            let mut ids = actual.iter();
            match ids.next() {
                None => "wrong_role",
                Some(value) if value == expected && ids.next().is_none() => "ok",
                _ => "identity_mismatch",
            }
        }
        Err(status)
            if status.code() == Code::Unavailable
                && status.message() == crate::incoming::WRONG_MEMBER =>
        {
            // The admission layer rejects the pin for both an unexpected store
            // and a non-member role. A read-only follow-up can identify the role.
            // It never makes a rejected pin count as a successful probe.
            let reply = timeout_at(
                deadline,
                client.get_capabilities(api::GetCapabilitiesRequest::default()),
            )
            .await;
            if matches!(reply, Ok(Ok(reply)) if !reply.metadata().contains_key(incoming::REPLICA)) {
                "wrong_role"
            } else {
                "identity_mismatch"
            }
        }
        Err(status) if status.source().is_some() => "transport_error",
        Err(_) => "rpc_error",
    }
}
