//! Common loopback catalog fixture framing and bootstrap encoding.

use prost::Message;
use sha2::{Digest, Sha256};
use std::{
    convert::Infallible,
    task::{Context, Poll},
};
use tonic::{
    Request, Response, Status,
    body::Body,
    codegen::{BoxFuture, Service, http},
    server::{Grpc as ServerGrpc, NamedService, UnaryService},
};
use tonic_prost::ProstCodec;

pub(crate) const CLUSTER: u64 = 71;
pub(crate) const VOTERS: [u64; 3] = [91, 92, 93];

#[tonic::async_trait]
pub(crate) trait Endpoint: Clone + Send + Sync + 'static {
    type Input: Message + Default + Send + 'static;
    type Output: Message + Send + 'static;
    const SERVICE: &'static str;
    const PATH: &'static str;
    async fn reply(&self, request: Self::Input) -> Result<Self::Output, Status>;
}

#[derive(Clone)]
pub(crate) struct Unary<E>(pub(crate) E);

impl<E: Endpoint> NamedService for Unary<E> {
    const NAME: &'static str = E::SERVICE;
}

impl<E: Endpoint> UnaryService<E::Input> for Unary<E> {
    type Response = E::Output;
    type Future = BoxFuture<Response<Self::Response>, Status>;

    fn call(&mut self, request: Request<E::Input>) -> Self::Future {
        let endpoint = self.0.clone();
        Box::pin(async move {
            endpoint
                .reply(request.into_inner())
                .await
                .map(Response::new)
        })
    }
}

impl<E: Endpoint> Service<http::Request<Body>> for Unary<E> {
    type Response = http::Response<Body>;
    type Error = Infallible;
    type Future = BoxFuture<Self::Response, Self::Error>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: http::Request<Body>) -> Self::Future {
        let service = self.clone();
        Box::pin(async move {
            if request.uri().path() != E::PATH {
                return Ok(Status::unimplemented("unexpected fixture RPC").into_http());
            }
            let mut grpc = ServerGrpc::new(ProstCodec::<E::Output, E::Input>::default())
                .max_decoding_message_size(4096);
            Ok(grpc.unary(service, request).await)
        })
    }
}

pub(crate) fn seal(key: &[u8], value: &[u8]) -> Vec<u8> {
    let checksum = Sha256::new()
        .chain_update(b"forge-catalog-record\0\x01")
        .chain_update((key.len() as u64).to_be_bytes())
        .chain_update(key)
        .chain_update((value.len() as u64).to_be_bytes())
        .chain_update(value)
        .finalize();
    let mut record = vec![1];
    record.extend(checksum);
    record.extend(value);
    record
}

pub(crate) fn configuration(voters: [u16; 3], owners: [u16; 3], pins: [[u8; 32]; 3]) -> Vec<u8> {
    let mut bytes = b"forge-catalog-config-v1\0".to_vec();
    bytes.extend(CLUSTER.to_le_bytes());
    bytes.extend(1u64.to_le_bytes());
    for (id, port) in VOTERS.into_iter().zip(voters) {
        bytes.extend(id.to_le_bytes());
        bytes.extend(port.to_le_bytes());
    }
    bytes.push(1);
    for (port, pin) in owners.into_iter().zip(pins) {
        bytes.extend(port.to_le_bytes());
        bytes.extend(pin);
    }
    let checksum = Sha256::digest(&bytes);
    bytes.extend(checksum);
    bytes
}
