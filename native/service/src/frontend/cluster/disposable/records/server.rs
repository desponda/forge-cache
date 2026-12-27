//! Local, pinned action metadata service. The edge proves the output closure
//! against CAS before publication and again before returning a public hit.
use super::super::ActionTurnover;
use super::{
    ActionRecords, ActionRecordsServer, Edge, Layout, MAX_WIRE, Placement, Record, Result,
    authority, query, validate,
};
use crate::{
    Cache,
    actions::{OutputProfile, stored_dependencies_with_profile},
    incoming,
    shutdown::Shutdown,
    storage_error,
};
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
    profile: OutputProfile,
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
        let profile = self.profile;
        self.cache
            .run(move |db| {
                stored_dependencies_with_profile(&data, profile)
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

pub(in super::super) async fn run(
    layout: &Layout,
    port: u16,
    dir: &str,
    turnover: Option<ActionTurnover>,
) -> Result<()> {
    let mut shutdown = Shutdown::install()?;
    let (slot, &(_, member)) = layout
        .actions
        .iter()
        .enumerate()
        .find(|(_, (assigned, _))| *assigned == port)
        .ok_or("port is not assigned to an action shard")?;
    let placement = Placement::initial(layout.actions.len())?;
    let mut store = authority::open(layout, port, dir)?;
    if let Some(turnover) = turnover {
        store.enable_action_turnover(turnover.max_actions, turnover.max_bytes)?;
    }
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
        profile: if layout.profile == super::super::layout::Profile::Large {
            OutputProfile::Large
        } else {
            OutputProfile::Standard
        },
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Store, api, cas_dir::Dir};
    use prost::Message;

    fn result(sizes: &[i64]) -> Vec<u8> {
        api::ActionResult {
            output_files: sizes
                .iter()
                .enumerate()
                .map(|(index, &size_bytes)| api::OutputFile {
                    path: format!("file-{index}"),
                    digest: Some(api::Digest {
                        hash: format!("{:02x}", index + 1).repeat(32),
                        size_bytes,
                    }),
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        }
        .encode_to_vec()
    }

    #[tokio::test]
    async fn record_commit_enforces_the_bound_output_profile() {
        const MIB: i64 = 1 << 20;
        let baseline = result(&[12]);
        let large = result(&[128 * MIB, 64 * MIB]);
        for profile in [OutputProfile::Standard, OutputProfile::Large] {
            let dir = Dir::new();
            let records = Records {
                layout: [7; 32],
                member: [9; 32],
                slot: 0,
                placement: std::sync::Arc::new(Placement::initial(2).unwrap()),
                pin: MetadataValue::try_from(incoming::member_header(&[9; 32]).as_bytes()).unwrap(),
                cache: Cache::new(Store::open(&dir.0, 1 << 20, 16, 16).unwrap()),
                profile,
            };
            let request = |bytes| {
                let mut request =
                    Request::new(query(records.layout, records.member, ([0; 32], 5), bytes));
                request
                    .metadata_mut()
                    .insert(incoming::REPLICA, records.pin.clone());
                request
            };

            records
                .commit(request(Some(baseline.clone())))
                .await
                .unwrap();
            let status = records.commit(request(Some(large.clone()))).await;
            let expected = match profile {
                OutputProfile::Large => {
                    assert!(status.unwrap().into_inner().data.is_none());
                    &large
                }
                OutputProfile::Standard => {
                    assert_eq!(status.unwrap_err().code(), tonic::Code::InvalidArgument);
                    &baseline
                }
            };
            for invalid in [result(&[128 * MIB + 1]), result(&[128 * MIB, 64 * MIB, 1])] {
                assert_eq!(
                    records
                        .commit(request(Some(invalid)))
                        .await
                        .unwrap_err()
                        .code(),
                    tonic::Code::InvalidArgument
                );
            }
            let visible = records.fetch(request(None)).await.unwrap().into_inner();
            assert_eq!(visible.data.as_deref(), Some(expected.as_slice()));
        }
    }
}
