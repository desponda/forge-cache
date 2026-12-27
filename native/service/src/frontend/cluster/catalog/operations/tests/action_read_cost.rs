//! A single-output action hit, then a whole download, repeated serially.
//! Count owner payload reads, fresh owner proofs and bytes separately from
//! the bytes delivered to the client. These are logical work counters.

use super::*;
use crate::{
    Cache as OwnerCache, api,
    api::action_cache_server::ActionCache,
    bytestream::Budget,
    cas_dir::Dir,
    frontend::{
        cluster::{Cluster, catalog::base_router},
        ram::{Admission, Cache as RouterCache},
        spool_lease::SpoolLease,
    },
    incoming::{AdmissionLayer, member_header},
    local_verify::Verifier,
    wire::{
        forge::migration::v1::{
            Entry,
            content_verifier_server::{ContentVerifier, ContentVerifierServer},
        },
        google::bytestream::{
            ReadRequest, ReadResponse,
            byte_stream_server::{ByteStream, ByteStreamServer},
        },
    },
};
use forge_service::store::{OBJECT_LIMIT, Store};
use std::{
    io::Cursor,
    sync::atomic::{AtomicUsize, Ordering::Relaxed},
    time::Duration,
};
use tokio_stream::StreamExt;
use tonic::codegen::BoxStream;

const SMALL: usize = 4096;
const LARGE: usize = OBJECT_LIMIT + 1;
const ROUNDS: usize = 3;

struct MeteredOwner {
    owner: OwnerCache,
    supplied: Arc<AtomicUsize>,
    resource: Arc<str>,
}

#[tonic::async_trait]
impl ByteStream for MeteredOwner {
    async fn read(
        &self,
        request: Request<ReadRequest>,
    ) -> Result<Response<BoxStream<ReadResponse>>, Status> {
        let read = request.get_ref();
        assert_eq!(read.resource_name, self.resource.as_ref());
        assert_eq!((read.read_offset, read.read_limit), (0, 0));
        let supplied = self.supplied.clone();
        let response = self.owner.read(request).await?;
        Ok(response.map(|body| -> BoxStream<ReadResponse> {
            Box::pin(body.map(move |frame| {
                if let Ok(frame) = &frame {
                    supplied.fetch_add(frame.data.len(), Relaxed);
                }
                frame
            }))
        }))
    }
}

struct MeteredVerifier {
    verifier: Verifier,
    blob: Blob,
    verified: Arc<AtomicUsize>,
}

#[tonic::async_trait]
impl ContentVerifier for MeteredVerifier {
    async fn verify(&self, request: Request<Entry>) -> Result<Response<Entry>, Status> {
        assert_eq!(request.get_ref().digest.as_slice(), &self.blob.0);
        assert_eq!(request.get_ref().size, self.blob.1);
        // Count only successful calls through the actual pinned verifier,
        // which freshly authenticates the stored object before returning.
        let reply = self.verifier.verify(request).await?;
        self.verified.fetch_add(1, Relaxed);
        Ok(reply)
    }
}

async fn download(router: &Cluster, resource: &str, expected: &[u8]) {
    let mut frames = router
        .read(Request::new(ReadRequest {
            resource_name: resource.to_owned(),
            read_offset: 0,
            read_limit: 0,
        }))
        .await
        .unwrap()
        .into_inner();
    let mut offset = 0;
    while let Some(frame) = frames.next().await {
        let frame = frame.unwrap();
        let end = offset + frame.data.len();
        assert!(!frame.data.is_empty());
        assert_eq!(expected.get(offset..end), Some(frame.data.as_ref()));
        offset = end;
    }
    assert_eq!(offset, expected.len());
}

async fn exercise(large: bool) {
    let size = if large { LARGE } else { SMALL };
    let mut payload = vec![7; size];
    payload[size - 1] = 9;
    let hash = Sha256::digest(&payload);
    let resource: Arc<str> = format!("blobs/{hash:x}/{size}").into();
    let blob = (hash.into(), size as u64);
    let result = api::ActionResult {
        output_files: vec![api::OutputFile {
            path: "out".into(),
            digest: Some(api::Digest {
                hash: format!("{hash:x}"),
                size_bytes: size as i64,
            }),
            ..Default::default()
        }],
        ..Default::default()
    };
    let request = api::GetActionResultRequest {
        action_digest: Some(api::Digest {
            hash: format!("{:x}", sha2::digest::Output::<Sha256>::from(ACTION)),
            size_bytes: 0,
        }),
        digest_function: 1,
        ..Default::default()
    };

    let owner_dirs: [_; 3] = std::array::from_fn(|_| Dir::new());
    let scratch_dirs: [_; 3] = std::array::from_fn(|_| Dir::new());
    let mut serving = JoinSet::new();
    let mut ports = [0; 3];
    let mut pins = Vec::with_capacity(3);
    let mut origins = Vec::with_capacity(3);
    let supplied = Arc::new(AtomicUsize::new(0));
    let verified = Arc::new(AtomicUsize::new(0));
    for (slot, port) in ports.iter_mut().enumerate() {
        let dir = &owner_dirs[slot].0;
        let mut store = if large {
            let mut store = Store::open_large(dir, 32 << 20, 4, 256, false).unwrap();
            store
                .put_large(blob.0, blob.1, Cursor::new(&payload))
                .unwrap();
            store
        } else {
            let mut store = Store::open(dir, 32 << 20, 4, 256).unwrap();
            store.put(blob.0, &payload).unwrap();
            store
        };
        let pin = store.ensure_member_id().unwrap();
        pins.push(pin);
        let mut owner = OwnerCache::new(store);
        let identity = member_header(&pin);
        let mut admission = AdmissionLayer::new(Some(identity.clone()));
        if large {
            owner.staging = Some(Budget::open_with_floor(&scratch_dirs[slot].0, 0).unwrap());
            admission = admission.for_large_owner();
        }
        origins.push(owner.flights.clone());
        let verifier = large.then(|| MeteredVerifier {
            verifier: Verifier::new_large(owner.clone(), identity),
            blob,
            verified: verified.clone(),
        });
        let witness = MeteredOwner {
            owner,
            supplied: supplied.clone(),
            resource: resource.clone(),
        };
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        *port = listener.local_addr().unwrap().port();
        serving.spawn(async move {
            Server::builder()
                .layer(admission)
                .add_service(ByteStreamServer::new(witness))
                .add_optional_service(verifier.map(|service| {
                    ContentVerifierServer::new(service)
                        .max_decoding_message_size(64)
                        .max_encoding_message_size(64)
                }))
                .serve_with_incoming(TcpListenerStream::new(listener))
                .await
        });
    }

    let fixture = Fixture::start_roster([0; 3], true, large, vec![ports], pins).await;
    let catalog = &fixture.catalog;
    // Seed just the honest baseline. The workload measures successful hits,
    // without counting publication's mandatory all-replica proof.
    catalog.publish(&[blob]).await.unwrap();
    let revision = catalog.snapshot(&[]).await.unwrap().epoch.revision;
    assert!(
        catalog
            .put_action_at(ACTION, 0, &result.encode_to_vec(), Some(revision))
            .await
            .unwrap()
    );
    let snapshot = || {
        let totals = origins.iter().map(|owner| owner.counts()).fold(
            (0, 0),
            |(origins, joined), (next_origins, next_joined)| {
                (origins + next_origins, joined + next_joined)
            },
        );
        assert_eq!(totals.1, 0, "serialized reads cannot join an owner flight");
        (totals.0, supplied.load(Relaxed), verified.load(Relaxed))
    };

    let modes: &[(bool, bool)] = if large {
        &[(false, false), (true, false), (true, true)]
    } else {
        &[(false, false), (true, false)]
    };
    for &(hot, compact) in modes {
        // Keep the transaction loop guard scoped to one measured arm.
        // Setup writes are excluded and every arm must be read-only.
        fixture.ledger().calls = Calls::default();
        let initial = snapshot();
        let dir = Dir::new();
        let mut serving_catalog = Catalog::new(&catalog.base).unwrap();
        if compact {
            serving_catalog.local_verify = true;
        }
        let mut router = base_router(Arc::new(serving_catalog)).unwrap();
        assert!(
            !router.local_verify,
            "compact proofs are exclusive to shared large action hits"
        );
        let lease = large.then(|| SpoolLease::open(&dir.0, 1, size as u64).unwrap());
        let startup_files = lease.as_ref().map(SpoolLease::files_created);
        router.spool = lease.clone();
        router.ram = if hot {
            RouterCache::configured(32 << 20, Admission::FirstHit, true).unwrap()
        } else {
            None
        };

        let mut action_reads = 0;
        for round in 0..ROUNDS {
            let before_reads = fixture.ledger().calls.reads;
            let before = snapshot();
            let hit = router
                .get_action_result(Request::new(request.clone()))
                .await
                .unwrap()
                .into_inner();
            assert_eq!(hit, result);
            let after_lookup = snapshot();
            let reads = fixture.ledger().calls.reads - before_reads;
            assert_eq!(
                reads,
                if round == 0 { 3 } else { 2 },
                "cold receipt query or warmed joint read, then final CONFIG"
            );
            action_reads += reads;
            let expected_lookup = if compact {
                (before.0, before.1, before.2 + 1)
            } else {
                (before.0 + 1, before.1 + size, before.2)
            };
            assert_eq!(
                after_lookup, expected_lookup,
                "cold and repeated hits must verify"
            );
            assert_eq!(
                lease.as_ref().map(SpoolLease::files_created),
                startup_files.map(|files| files + round),
                "action verification does not spool the downloaded bytes"
            );

            download(&router, &resource, &payload).await;
            let downloaded = usize::from(large || !hot || round == 0);
            let after_download = snapshot();
            assert_eq!(
                after_download,
                (
                    after_lookup.0 + downloaded as u64,
                    after_lookup.1 + downloaded * size,
                    after_lookup.2,
                ),
                "large={large} hot={hot} compact={compact} round={round}"
            );
        }

        assert_eq!(fixture.ledger().calls.writes, [0; 3]);
        assert_eq!(action_reads, 2 * ROUNDS + 1);
        let final_counts = snapshot();
        eprintln!(
            "action-read-cost size={size} router_ram={hot} compact={compact} pairs={ROUNDS} owner_origins={} owner_payload_bytes={} owner_verify_rpcs={} client_payload_bytes={} action_voter_reads={action_reads}",
            final_counts.0 - initial.0,
            final_counts.1 - initial.1,
            final_counts.2 - initial.2,
            ROUNDS * size
        );
        if let Some(ram) = &router.ram {
            let ram = ram.snapshot().unwrap();
            assert_eq!(
                (ram.resident_keys, ram.resident_bytes, ram.counts.hits),
                if large {
                    (0, 0, 0)
                } else {
                    (1, size, (ROUNDS - 1) as u64)
                }
            );
        }
        if let Some(lease) = &lease {
            assert_eq!(lease.files_created(), startup_files.unwrap() + ROUNDS);
            assert!(lease.reserve(size as u64).is_ok());
        }
    }
    serving.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn repeated_action_hits_and_downloads_charge_separate_owner_work() {
    tokio::time::timeout(Duration::from_secs(65), async {
        exercise(false).await;
        exercise(true).await;
    })
    .await
    .expect("bounded action read amplification fixture");
}
