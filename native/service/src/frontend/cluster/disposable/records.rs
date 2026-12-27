//! A shard stores canonical action records, never proof of availability.
//! Both local and remote readers must verify the record's closure on their
//! own pinned owner channels before returning a public action hit.
mod authority;
mod client;
mod server;

use super::{Frontend, Placement, Result, layout::Layout};
use crate::{
    Cache,
    action_record::Edge,
    storage_error,
    wire::forge::actions::v1::{
        Record,
        action_records_server::{ActionRecords, ActionRecordsServer},
    },
};
pub(super) use authority::bind;
pub(super) use server::run;
use sha2::{Digest, Sha256};
use std::sync::Arc;
use tonic::Status;

const MAX_RECORD: usize = forge_service::store::ACTION_LIMIT;
const MAX_WIRE: usize = MAX_RECORD + 512;

#[derive(Clone)]
pub(super) enum Records {
    Local(Cache),
    Remote(Arc<client::Client>),
}

impl Records {
    pub(super) fn remote(layout: &Layout) -> Result<Self> {
        Ok(Self::Remote(Arc::new(client::Client::new(layout)?)))
    }

    pub(super) async fn get(&self, edge: Edge) -> Result<prost::bytes::Bytes, Status> {
        let cache = match self {
            Self::Local(cache) => cache,
            Self::Remote(client) => return client.get(edge).await,
        };
        cache
            .run(move |store| {
                store
                    .read()
                    .map_err(|_| unavailable())?
                    .get_action(edge.0, edge.1)
                    .map_err(storage_error)?
                    .map(Into::into)
                    .ok_or_else(|| Status::not_found("missing action"))
            })
            .await
            .map(tonic::Response::into_inner)
    }

    pub(super) async fn put(&self, edge: Edge, data: Vec<u8>) -> Result<(), Status> {
        if data.len() > MAX_RECORD {
            return Err(Status::invalid_argument("action exceeds 1 MiB"));
        }
        match self {
            Self::Local(cache) => cache
                .run(move |store| {
                    store
                        .write()
                        .map_err(|_| unavailable())?
                        .put_action(edge.0, edge.1, &data)
                        .map_err(storage_error)
                })
                .await
                .map(tonic::Response::into_inner),
            Self::Remote(client) => client.put(edge, data).await,
        }
    }
}

fn unavailable() -> Status {
    Status::internal("action store unavailable")
}

fn invalid() -> Status {
    Status::data_loss("inconsistent action shard record")
}

// The address has fixed-width fields, followed by the exact stored bytes.
// This guards against crossed replies. Transport is trusted loopback.
fn checksum(layout: [u8; 32], member: [u8; 32], (key, size): Edge, data: &[u8]) -> [u8; 32] {
    Sha256::new()
        .chain_update(b"forge-action-record-v1\0")
        .chain_update(layout)
        .chain_update(member)
        .chain_update(key)
        .chain_update(size.to_le_bytes())
        .chain_update(data)
        .finalize()
        .into()
}

fn query(layout: [u8; 32], member: [u8; 32], edge: Edge, data: Option<Vec<u8>>) -> Record {
    let checksum = data.as_deref().map_or_else(Vec::new, |bytes| {
        checksum(layout, member, edge, bytes).to_vec()
    });
    Record {
        layout: layout.to_vec(),
        member: member.to_vec(),
        key: edge.0.to_vec(),
        size: edge.1,
        data: data.map(Into::into),
        checksum,
    }
}

fn validate(record: &Record, layout: [u8; 32], member: [u8; 32]) -> Result<Edge, Status> {
    if record.layout != layout || record.member != member || record.size > i64::MAX as u64 {
        return Err(invalid());
    }
    let key: [u8; 32] = record.key.as_slice().try_into().map_err(|_| invalid())?;
    let edge = (key, record.size);
    match record.data.as_deref() {
        Some(data)
            if data.len() <= MAX_RECORD
                && record.checksum == checksum(layout, member, edge, data) =>
        {
            Ok(edge)
        }
        None if record.checksum.is_empty() => Ok(edge),
        _ => Err(invalid()),
    }
}

fn check_ack(reply: &Record, expected: &Record) -> Result<(), Status> {
    if reply.data.is_some()
        || reply.checksum.len() != 32
        || reply.layout != expected.layout
        || reply.member != expected.member
        || reply.key != expected.key
        || reply.size != expected.size
        || reply.checksum != expected.checksum
    {
        return Err(invalid());
    }
    Ok(())
}
