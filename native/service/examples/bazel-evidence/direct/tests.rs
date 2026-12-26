use super::*;
use crate::wire::{
    build::bazel::remote::execution::v2::{
        ServerCapabilities,
        capabilities_server::{Capabilities, CapabilitiesServer},
    },
    google::bytestream::{
        ReadResponse,
        byte_stream_server::{ByteStream, ByteStreamServer},
    },
};
use prost::bytes::Bytes;
use std::{
    net::Ipv4Addr,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering::Relaxed},
    },
};
use tokio::{
    net::TcpListener,
    task::{JoinSet, spawn_blocking},
};
use tokio_stream::{iter, wrappers::TcpListenerStream};
use tonic::{Response, Status, codegen::BoxStream, transport::Server};

const OUTPUTS: [&[u8]; 2] = [b"edited object", b"unchanged artifact"];
type Rpc<T> = std::result::Result<Response<T>, Status>;

fn artifact(data: &[u8]) -> Artifact {
    Artifact {
        bytes: data.len(),
        sha256: format!("{:x}", Sha256::digest(data)),
    }
}

#[derive(Clone, Copy)]
enum Reply {
    Complete,
    Data(&'static [u8]),
    LateFailure,
}

#[derive(Clone)]
struct Peer {
    pin: MetadataValue<Ascii>,
    reply: Reply,
    reads: Arc<[AtomicUsize; 2]>,
}

#[tonic::async_trait]
impl Capabilities for Peer {
    async fn get_capabilities(
        &self,
        _: Request<GetCapabilitiesRequest>,
    ) -> Rpc<ServerCapabilities> {
        let mut response = Response::new(ServerCapabilities::default());
        response.metadata_mut().insert(MEMBER, self.pin.clone());
        Ok(response)
    }
}

#[tonic::async_trait]
impl ByteStream for Peer {
    async fn read(&self, request: Request<ReadRequest>) -> Rpc<BoxStream<ReadResponse>> {
        if identity(request.metadata()).ok().as_ref() != Some(&self.pin) {
            return Err(Status::failed_precondition(
                "fixture requires its exact pin",
            ));
        }
        let request = request.into_inner();
        assert_eq!((request.read_offset, request.read_limit), (0, 0));
        let index = OUTPUTS
            .iter()
            .position(|data| {
                let file = artifact(data);
                request.resource_name == format!("blobs/{}/{}", file.sha256, file.bytes)
            })
            .ok_or_else(|| Status::not_found("unexpected fixture resource"))?;
        self.reads[index].fetch_add(1, Relaxed);
        let frame = |data: &'static [u8]| {
            Ok(ReadResponse {
                data: Bytes::from_static(data),
            })
        };
        let output = OUTPUTS[index];
        let frames = match self.reply {
            Reply::Complete => vec![frame(&output[..1]), frame(&output[1..])],
            Reply::Data(data) => vec![frame(data)],
            Reply::LateFailure => vec![
                frame(output),
                Err(Status::data_loss("late fixture failure")),
            ],
        };
        Ok(Response::new(Box::pin(iter(frames))))
    }
}

async fn serve(
    servers: &mut JoinSet<()>,
    digit: char,
    reply: Reply,
) -> (u16, Arc<[AtomicUsize; 2]>) {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let reads = Arc::new([AtomicUsize::new(0), AtomicUsize::new(0)]);
    let peer = Peer {
        pin: digit.to_string().repeat(64).parse().unwrap(),
        reply,
        reads: reads.clone(),
    };
    servers.spawn(async move {
        Server::builder()
            .add_service(CapabilitiesServer::new(peer.clone()))
            .add_service(ByteStreamServer::new(peer))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .unwrap();
    });
    (port, reads)
}

#[test]
fn only_one_standard_identity_can_pin_the_returning_owner() {
    let mut headers = MetadataMap::new();
    assert!(identity(&headers).is_err());
    for id in [
        "0".repeat(64),
        "f".repeat(63),
        "F".repeat(64),
        "a".repeat(65),
    ] {
        headers.insert(MEMBER, id.parse().unwrap());
        assert!(identity(&headers).is_err());
    }
    headers.insert(MEMBER, "9".repeat(64).parse().unwrap());
    let good = identity(&headers).unwrap();
    headers.append(MEMBER, good);
    assert!(identity(&headers).is_err());
}

#[tokio::test]
async fn a_repair_row_with_missing_or_incorrect_bytes_is_insufficient() {
    let mut servers = JoinSet::new();
    let valid = OUTPUTS[0];
    let (good, _) = serve(&mut servers, '1', Reply::Complete).await;
    let mut cases = Vec::new();
    for (reply, expected_error) in [
        (Reply::Data(&valid[..valid.len() - 1]), "reproduce"),
        (Reply::Data(b"edited objecT"), "reproduce"),
        (Reply::Data(b"edited object!"), "payload size"),
        (Reply::Data(b""), "payload size"),
        (Reply::LateFailure, "late fixture failure"),
    ] {
        let (port, _) = serve(&mut servers, '1', reply).await;
        cases.push((port, expected_error));
    }
    spawn_blocking(move || {
        let file = artifact(valid);
        Owner::capture(good).unwrap().verify(&[&file]).unwrap();
        for (port, expected_error) in cases {
            let error = Owner::capture(port).unwrap().verify(&[&file]).unwrap_err();
            assert!(error.contains(expected_error), "{error}");
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn changed_port_retains_pin_and_refuses_replacement_before_payload() {
    let mut servers = JoinSet::new();
    let (original, original_reads) = serve(&mut servers, '1', Reply::Complete).await;
    let (returned, returned_reads) = serve(&mut servers, '1', Reply::Complete).await;
    let (replacement, replacement_reads) = serve(&mut servers, '2', Reply::Complete).await;
    spawn_blocking(move || {
        let file = artifact(OUTPUTS[0]);
        let owner = Owner::capture(original).unwrap();
        assert!(Owner::pinned(0, &owner.pin().unwrap()).is_err());
        let returned = Owner::pinned(returned, &owner.pin().unwrap()).unwrap();
        assert_eq!(owner.pin().unwrap(), "1".repeat(64));
        assert_eq!(returned.pin().unwrap(), owner.pin().unwrap());
        let oversized = Artifact {
            bytes: LIMIT + 1,
            sha256: file.sha256.clone(),
        };
        assert!(returned.verify(&[]).unwrap_err().contains("1 through 16"));
        assert!(
            returned
                .verify(&[&file; 17])
                .unwrap_err()
                .contains("1 through 16")
        );
        assert!(
            returned
                .verify(&[&oversized])
                .unwrap_err()
                .contains("direct read limit")
        );
        returned.verify(&[&file; 16]).unwrap();

        let replacement = Owner::pinned(replacement, &owner.pin().unwrap()).unwrap();
        assert_eq!(
            replacement.verify(&[&file]).unwrap_err(),
            "owner changed identity"
        );
    })
    .await
    .unwrap();
    assert_eq!(original_reads[0].load(Relaxed), 0);
    assert_eq!(returned_reads[0].load(Relaxed), 16);
    assert_eq!(replacement_reads[0].load(Relaxed), 0);
}

#[tokio::test]
async fn group_reads_both_outputs_from_each_distinct_pinned_owner() {
    let mut servers = JoinSet::new();
    let (first, first_reads) = serve(&mut servers, '1', Reply::Complete).await;
    let (second, second_reads) = serve(&mut servers, '2', Reply::Complete).await;
    let (third, third_reads) = serve(&mut servers, '3', Reply::Complete).await;
    let (duplicate, duplicate_reads) = serve(&mut servers, '1', Reply::Complete).await;
    let (damaged, damaged_reads) = serve(&mut servers, '3', Reply::LateFailure).await;
    spawn_blocking(move || {
        let [a, b] = OUTPUTS.map(artifact);
        let owners = [first, second, third].map(|port| Owner::capture(port).unwrap());
        verify_group(&owners, &[&a, &b]).unwrap();

        let [owner, peer, last] = owners;
        let faulty = [
            Owner::pinned(first, &owner.pin().unwrap()).unwrap(),
            Owner::pinned(second, &peer.pin().unwrap()).unwrap(),
            Owner::pinned(damaged, &last.pin().unwrap()).unwrap(),
        ];
        let error = verify_group(&faulty, &[&a, &b]).unwrap_err();
        assert!(error.contains("late fixture failure"), "{error}");

        let duplicate = [owner, peer, Owner::capture(duplicate).unwrap()];
        let error = verify_group(&duplicate, &[&a, &b]).unwrap_err();
        assert!(error.contains("three distinct owner identities"), "{error}");
    })
    .await
    .unwrap();
    for (reads, expected) in [
        (first_reads, [2, 2]),
        (second_reads, [2, 2]),
        (third_reads, [1, 1]),
        (damaged_reads, [1, 0]),
        (duplicate_reads, [0, 0]),
    ] {
        assert_eq!(reads.each_ref().map(|count| count.load(Relaxed)), expected);
    }
}
