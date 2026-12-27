//! Local, pinned action metadata service. The edge proves the output closure
//! against CAS before publication and again before returning a public hit.
use super::{
    ActionRecords, ActionRecordsServer, Edge, Layout, MAX_WIRE, Placement, Record, Result,
    authority, query, validate,
};
use crate::{Cache, actions::stored_dependencies, incoming, shutdown::Shutdown, storage_error};
use std::net::Ipv4Addr;
use tokio::net::TcpListener;
use tonic::{Request, Response, Status, metadata::MetadataValue, transport::Server};

#[derive(Clone)]
struct Records {
    layout: [u8; 32],
    member: [u8; 32],
    slot: usize,
    placement: std::sync::Arc<Placement>,
    pin: MetadataValue<tonic::metadata::Ascii>,
    cache: Cache,
}

impl Records {
    fn check_request(&self, request: &Request<Record>) -> Result<Edge, Status> {
        let headers = request.metadata().get_all(incoming::REPLICA);
        let mut pins = headers.iter();
        if pins.next() != Some(&self.pin) || pins.next().is_some() {
            return Err(Status::unavailable(incoming::WRONG_MEMBER));
        }
        let edge = validate(request.get_ref(), self.layout, self.member)?;
        if self.placement.route(&edge.0) != self.slot {
            return Err(Status::failed_precondition(
                "action belongs to another record shard",
            ));
        }
        Ok(edge)
    }
}

#[tonic::async_trait]
impl ActionRecords for Records {
    async fn fetch(&self, request: Request<Record>) -> Result<Response<Record>, Status> {
        let (key, size) = self.check_request(&request)?;
        if request.get_ref().data.is_some() {
            return Err(Status::invalid_argument(
                "action fetch must omit record data",
            ));
        }
        let layout = self.layout;
        let member = self.member;
        self.cache
            .run(move |db| {
                let data = db
                    .read()
                    .map_err(|_| Status::internal("action index unavailable"))?
                    .get_action(key, size)
                    .map_err(storage_error)?;
                // Store verified the complete record checksum. The edge decodes
                // and validates the saved graph before proving its dependencies.
                Ok(query(layout, member, (key, size), data))
            })
            .await
    }

    async fn commit(&self, request: Request<Record>) -> Result<Response<Record>, Status> {
        let (key, size) = self.check_request(&request)?;
        let mut ack = request.into_inner();
        let data = ack
            .data
            .take()
            .ok_or_else(|| Status::invalid_argument("missing action record data"))?;
        self.cache
            .run(move |db| {
                stored_dependencies(&data)
                    .map_err(|_| Status::invalid_argument("invalid action record"))?;
                db.write()
                    .map_err(|_| Status::internal("action index unavailable"))?
                    .put_action(key, size, &data)
                    .map_err(storage_error)?;
                // Preserve the request checksum. This acknowledgement names
                // the exact committed record without returning its payload.
                Ok(ack)
            })
            .await
    }
}

pub(in super::super) async fn run(layout: &Layout, port: u16, dir: &str) -> Result<()> {
    let mut shutdown = Shutdown::install()?;
    let (slot, &(_, member)) = layout
        .actions
        .iter()
        .enumerate()
        .find(|(_, (assigned, _))| *assigned == port)
        .ok_or("port is not assigned to an action shard")?;
    let placement = Placement::initial(layout.actions.len())?;
    let mut store = authority::open(layout, port, dir)?;
    let (uncertain, failure) = tokio::sync::oneshot::channel();
    store.on_commit_failure(move || {
        let _ = uncertain.send(());
    });

    let header = incoming::member_header(&member);
    let service = Records {
        layout: layout.digest,
        member,
        slot,
        placement: std::sync::Arc::new(placement),
        pin: MetadataValue::try_from(header.as_bytes())?,
        cache: Cache::new(store),
    };
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, port)).await?;
    let address = listener.local_addr()?;
    if shutdown.requested().await {
        return Ok(());
    }
    println!("{address}");

    let routes = Server::builder()
        .layer(incoming::AdmissionLayer::new(Some(header)))
        .layer(tower::util::MapRequestLayer::new(
            incoming::preserve_request_errors,
        ))
        .max_concurrent_streams(8)
        .initial_stream_window_size(128 * 1024)
        .initial_connection_window_size(1024 * 1024)
        .concurrency_limit_per_connection(8)
        .timeout(crate::RPC_TIMEOUT)
        .add_service(
            ActionRecordsServer::new(service)
                .max_decoding_message_size(MAX_WIRE)
                .max_encoding_message_size(MAX_WIRE),
        );
    tokio::select! {
        result = shutdown.run(|stop| {
            routes.serve_with_incoming_shutdown(incoming::bounded(listener), async {
                let _ = stop.await;
            })
        }) => result,
        Ok(()) = failure => Err("uncertain action record commit, restart required".into()),
    }
}
