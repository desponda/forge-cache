//! Pinned lookup and commit of action metadata, independent of CAS routing.
use super::{Edge, Frontend, Layout, MAX_WIRE, Placement, Record, Result};
use crate::{
    frontend::{completion, disconnected, forward_until},
    incoming::member_header,
};
use hyper::http::uri::PathAndQuery;
use std::time::Duration;
use tokio::time::{Instant, timeout_at};
use tonic::{Code, Request, Response, Status, client::Grpc};
use tonic_prost::ProstCodec;

struct Peer {
    frontend: Frontend,
    member: [u8; 32],
}

pub(in super::super) struct Client {
    layout: [u8; 32],
    placement: Placement,
    peers: Vec<Peer>,
}

impl Client {
    pub(in super::super) fn new(layout: &Layout) -> Result<Self> {
        if !matches!(layout.actions.len(), 2 | 4 | 8) {
            return Err("expected 2, 4 or 8 action record shards".into());
        }
        let placement = Placement::initial(layout.actions.len())?;
        let mut peers: Vec<Peer> = Vec::with_capacity(layout.actions.len());
        for &(port, member) in &layout.actions {
            let owner = super::super::connect_owner(port)?;
            let mut frontend = match peers.first() {
                Some(first) => Frontend {
                    owner,
                    ..first.frontend.clone()
                },
                None => Frontend::new(owner, false),
            };
            frontend.replica = Some(member_header(&member));
            peers.push(Peer { frontend, member });
        }
        Ok(Self {
            layout: layout.digest,
            placement,
            peers,
        })
    }

    fn peer(&self, edge: Edge) -> &Peer {
        &self.peers[self.placement.route(&edge.0)]
    }

    pub(in super::super) async fn get(&self, edge: Edge) -> Result<prost::bytes::Bytes, Status> {
        let peer = self.peer(edge);
        let request = super::query(self.layout, peer.member, edge, None);
        let reply = call(peer, Method::Fetch, request).await?;
        fetched(reply, self.layout, peer.member, edge)
    }

    pub(in super::super) async fn put(&self, edge: Edge, data: Vec<u8>) -> Result<(), Status> {
        let peer = self.peer(edge);
        let mut expected = super::query(self.layout, peer.member, edge, Some(data));
        // Keep only the small acknowledgement envelope across the call.
        let request = Record {
            data: expected.data.take(),
            ..expected.clone()
        };
        let reply = call(peer, Method::Commit, request).await?;
        super::check_ack(&reply, &expected).map_err(hard_error)
    }
}

#[derive(Clone, Copy)]
enum Method {
    Fetch,
    Commit,
}

impl Method {
    fn path(self) -> PathAndQuery {
        PathAndQuery::from_static(match self {
            Self::Fetch => "/forge.actions.v1.ActionRecords/Fetch",
            Self::Commit => "/forge.actions.v1.ActionRecords/Commit",
        })
    }

    fn opening_error(self, error: Status) -> Status {
        if matches!(self, Self::Fetch) && disconnected(&error) {
            missing()
        } else {
            hard_error(error)
        }
    }
}

fn missing() -> Status {
    Status::not_found("missing action record")
}

fn hard_error(error: Status) -> Status {
    // Legitimate absence is a validated empty envelope, not a status
    // a peer can send in headers or after starting a response.
    if error.code() == Code::NotFound {
        Status::data_loss("unexpected action record RPC status")
    } else {
        error
    }
}

fn fetched(
    reply: Record,
    layout: [u8; 32],
    member: [u8; 32],
    edge: Edge,
) -> Result<prost::bytes::Bytes, Status> {
    if super::validate(&reply, layout, member).map_err(hard_error)? != edge {
        return Err(Status::data_loss(
            "action record reply has a different digest or size",
        ));
    }
    reply.data.ok_or_else(missing)
}

async fn call(peer: &Peer, method: Method, query: Record) -> Result<Record, Status> {
    use tower::ServiceExt as _;
    let channel = peer
        .frontend
        .unary_channel()?
        .map_response(completion::receipt);
    let mut client = Grpc::new(channel)
        .max_encoding_message_size(MAX_WIRE)
        .max_decoding_message_size(MAX_WIRE);
    let until = Instant::now() + Duration::from_secs(5);
    let opened = forward_until(
        async {
            client
                .ready()
                .await
                .map_err(|_| Status::unavailable("action record owner unavailable"))?;
            client
                .server_streaming(
                    Request::new(query),
                    method.path(),
                    ProstCodec::<Record, Record>::default(),
                )
                .await
                .map(Response::new)
        },
        until,
    )
    .await
    .map_err(|error| method.opening_error(error))?;
    // Once headers are available, a reset or missing trailer is a hard
    // failure. Use a streaming decoder to catch extra messages and trailers.
    timeout_at(until, async {
        let mut body = completion::body(opened.into_inner())?;
        let record = body
            .message()
            .await?
            .ok_or_else(|| Status::data_loss("missing action record response"))?;
        if body.message().await?.is_some() {
            return Err(Status::data_loss("extra action record response"));
        }
        completion::finish(&mut body).await?;
        Ok(record)
    })
    .await
    .map_err(|_| Status::deadline_exceeded("action record owner timed out"))?
    .map_err(hard_error)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{io, sync::Arc};

    #[test]
    fn fetch_requires_exact_envelope_even_when_absent() {
        let layout = [1; 32];
        let member = [2; 32];
        let edge = ([3; 32], 17);
        let fetch = |reply| fetched(reply, layout, member, edge);
        assert_eq!(
            fetch(super::super::query(layout, member, edge, Some(Vec::new()))).unwrap(),
            Vec::<u8>::new()
        );
        let absent = super::super::query(layout, member, edge, None);
        assert_eq!(fetch(absent.clone()).unwrap_err().code(), Code::NotFound);
        for unrelated in [
            super::super::query(layout, member, (edge.0, edge.1 + 1), None),
            super::super::query(layout, member, ([4; 32], edge.1), None),
            super::super::query([4; 32], member, edge, None),
            super::super::query(layout, [4; 32], edge, None),
        ] {
            assert_ne!(fetch(unrelated).unwrap_err().code(), Code::NotFound);
        }
        let mut corrupt = super::super::query(layout, member, edge, Some(vec![1]));
        corrupt.data = Some(vec![2].into());
        assert_ne!(fetch(corrupt).unwrap_err().code(), Code::NotFound);
    }

    #[test]
    fn only_fetch_opening_disconnect_is_a_transport_miss() {
        let disconnect = || {
            let mut error = Status::unavailable("fixture socket error");
            error.set_source(Arc::new(io::Error::from(io::ErrorKind::ConnectionRefused)));
            crate::frontend::owner_unavailable(&error)
        };
        assert_eq!(
            Method::Fetch.opening_error(disconnect()).code(),
            Code::NotFound
        );
        assert_eq!(
            Method::Commit.opening_error(disconnect()).code(),
            Code::Unavailable
        );
        assert_eq!(hard_error(disconnect()).code(), Code::Unavailable);
        for method in [Method::Fetch, Method::Commit] {
            assert_eq!(
                method
                    .opening_error(Status::not_found("remote miss"))
                    .code(),
                Code::DataLoss
            );
            assert_eq!(
                method
                    .opening_error(Status::unavailable("remote refusal"))
                    .code(),
                Code::Unavailable
            );
        }
        assert_eq!(
            hard_error(Status::not_found("late miss")).code(),
            Code::DataLoss
        );
    }
}
