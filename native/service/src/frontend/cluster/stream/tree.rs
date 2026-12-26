use super::{Cluster, Code, Plan, ReadAttempt, Status};

const MAX_TREE_BYTES: u64 = 1 << 20;

impl Cluster {
    /// Fetch the authenticated descriptor and, for publication, verify the
    /// remaining replicas. The caller records debt before storing the action.
    pub(in crate::frontend::cluster) async fn verified_tree(
        &self,
        key: [u8; 32],
        size: u64,
        publish: bool,
    ) -> Result<(Vec<u8>, bool), Status> {
        if size > MAX_TREE_BYTES {
            return Err(Status::resource_exhausted("Tree exceeds 1 MiB"));
        }
        let group = self.shard(&key);
        let peers = &self.shards[group];
        if peers.iter().any(|peer| peer.replica.is_none()) {
            return Err(Status::failed_precondition("Tree requires pinned owners"));
        }
        let _permit = self.stream_permit().await?;
        let whole = Plan::whole(key, size);
        if !publish {
            return Ok((self.fetch_verified(&whole, None).await?, false));
        }

        let verify = Plan::verify_only(key, size, self.verify_mutations_at_owner());
        let mut tree = None;
        let mut scratch = Vec::with_capacity(size as usize);
        let mut skipped = false;
        for member in 0..peers.len() {
            let capture = tree.is_none();
            let plan = if capture { &whole } else { &verify };
            let read = self.read_candidate(group, member, plan, &mut scratch, None);
            match self.mirror(group, member, &mut skipped, read).await {
                Ok(Some(ReadAttempt::Verified)) if capture => {
                    // Only a completed full read may supply the descriptor.
                    // Subsequent checks cannot overwrite its buffer.
                    tree = Some(std::mem::take(&mut scratch));
                }
                Ok(Some(ReadAttempt::Deferred)) => {
                    return Err(Status::internal("Tree read unexpectedly deferred"));
                }
                Ok(_) => {}
                Err(error) if self.tolerate_one && !skipped && error.code() == Code::NotFound => {
                    skipped = true;
                }
                Err(error) => return Err(error),
            }
        }
        let tree = tree.ok_or_else(|| Status::not_found("missing Tree descriptor"))?;
        Ok((tree, skipped))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        frontend::cluster::{Authority, Placement, connect, rotation},
        incoming::{REPLICA, member_header},
        wire::google::bytestream::byte_stream_server::ByteStreamServer,
    };
    use std::{
        net::Ipv4Addr,
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
    };
    use tokio::{net::TcpListener, task::JoinSet};
    use tokio_stream::{iter, wrappers::TcpListenerStream};
    use tonic::{Request, Response, codegen::BoxStream, transport::Server};

    use super::super::{ByteStream, Bytes, ReadRequest, ReadResponse, Sha256, blob_name};
    use sha2::Digest;

    // An encoded Tree with an explicit empty root.
    const TREE: &[u8] = &[0x0a, 0];
    const WRONG: &[u8] = &[0x0a, 1];
    type Reply = Result<&'static [u8], Code>;

    struct Peer {
        slot: usize,
        reply: Reply,
        visits: Arc<AtomicUsize>,
    }

    #[tonic::async_trait]
    impl ByteStream for Peer {
        async fn read(
            &self,
            request: Request<ReadRequest>,
        ) -> Result<Response<BoxStream<ReadResponse>>, Status> {
            let pin = member_header(&[self.slot as u8 + 1; 32]);
            assert_eq!(
                request.metadata().get(REPLICA).unwrap().as_encoded_bytes(),
                pin.as_bytes()
            );
            let request = request.into_inner();
            assert_eq!((request.read_offset, request.read_limit), (0, 0));
            assert_eq!(
                request.resource_name,
                blob_name(Sha256::digest(TREE).into(), TREE.len() as u64)
            );
            self.visits.fetch_add(1, Ordering::Relaxed);
            let data = Bytes::from_static(self.reply.map_err(|code| Status::new(code, "fixture"))?);
            Ok(Response::new(Box::pin(iter([Ok(ReadResponse { data })]))))
        }
    }

    async fn fixture(
        replies: [Reply; 3],
        tolerate_one: bool,
        local_verify: bool,
    ) -> (Cluster, JoinSet<()>, Arc<AtomicUsize>) {
        let visits = Arc::new(AtomicUsize::new(0));
        let mut servers = JoinSet::new();
        let mut ports = [0; 3];
        for (slot, reply) in replies.into_iter().enumerate() {
            let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
            ports[slot] = listener.local_addr().unwrap().port();
            let peer = Peer {
                slot,
                reply,
                visits: visits.clone(),
            };
            servers.spawn(async move {
                Server::builder()
                    .add_service(ByteStreamServer::new(peer))
                    .serve_with_incoming(TcpListenerStream::new(listener))
                    .await
                    .unwrap();
            });
        }
        let mut shards = connect(vec![ports]).unwrap();
        for (slot, peer) in shards[0].iter_mut().enumerate() {
            peer.replica = Some(member_header(&[slot as u8 + 1; 32]));
        }
        let cluster = Cluster {
            staging: None,
            ledger_generation: None,
            spool: None,
            actions: Authority::Remote(Arc::new(shards[0][0].clone())),
            shards: Arc::new(shards),
            debt: None,
            tolerate_one,
            early_fallback: false,
            local_verify,
            ram: None,
            proofs: Arc::default(),
            waves: None,
            rotation: Arc::new(rotation::Rotation::new(1)),
            placement: Arc::new(Placement::initial(1).unwrap()),
            metrics: None,
        };
        (cluster, servers, visits)
    }

    #[tokio::test]
    async fn publication_keeps_verified_bytes_and_counts_at_most_one_missing_copy() {
        let good = Ok(TREE);
        let miss = Err(Code::NotFound);
        for (replies, tolerate_one, expected, calls) in [
            ([good, good, good], false, Ok(false), 3),
            ([miss, good, good], true, Ok(true), 3),
            ([good, good, miss], true, Ok(true), 3),
            ([good, good, miss], false, Err(Code::NotFound), 3),
            ([good, miss, miss], true, Err(Code::NotFound), 3),
            ([good, good, Ok(WRONG)], true, Err(Code::DataLoss), 3),
        ] {
            let (cluster, _servers, visits) = fixture(replies, tolerate_one, false).await;
            let result = cluster
                .verified_tree(Sha256::digest(TREE).into(), TREE.len() as u64, true)
                .await
                .map(|(bytes, skipped)| {
                    assert_eq!(bytes, TREE);
                    skipped
                })
                .map_err(|error| error.code());
            assert_eq!(result, expected);
            assert_eq!(visits.load(Ordering::Relaxed), calls);
        }
    }

    #[tokio::test]
    async fn lookup_requires_descriptor_bytes_even_with_owner_local_verification() {
        let (cluster, _servers, visits) = fixture([Ok(TREE); 3], false, true).await;
        let key = Sha256::digest(TREE).into();
        assert_eq!(
            cluster
                .verified_tree(key, MAX_TREE_BYTES + 1, false)
                .await
                .unwrap_err()
                .code(),
            Code::ResourceExhausted
        );
        assert_eq!(visits.load(Ordering::Relaxed), 0);
        assert_eq!(
            cluster
                .verified_tree(key, TREE.len() as u64, false)
                .await
                .unwrap(),
            (TREE.to_vec(), false)
        );
        assert_eq!(visits.load(Ordering::Relaxed), 1);
    }
}
