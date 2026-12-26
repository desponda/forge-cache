//! One bounded candidate copy page under an already-held replacement fence.

use super::super::{Frontend, Placement, reconcile, repair, stream, union};
use crate::{
    api::{GetCapabilitiesRequest, ServerCapabilities},
    frontend::{completion, stream::Upload},
    incoming::{REPLICA, member_header},
};
use forge_service::store::ReplacementPlan;
use std::{error::Error, sync::Arc, time::Duration};
use tonic::{Code, Status};

type Key = [u8; 32];
type Result<T> = std::result::Result<T, Box<dyn Error>>;
const PAGE_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Debug, Default, PartialEq, Eq)]
pub(in crate::frontend::cluster) struct CopyPage {
    pub(in crate::frontend::cluster) scanned: usize,
    pub(in crate::frontend::cluster) verified: usize,
    pub(in crate::frontend::cluster) copied: usize,
    pub(in crate::frontend::cluster) copied_bytes: u64,
    pub(super) survivor_copies: u64,
    /// Exclusive input to the next call. None means this walk is exhausted.
    pub(in crate::frontend::cluster) next: Option<Key>,
}

/// The caller holds the durable replacement fence through this call and
/// binds the candidate to the intent's port. Provide the two original
/// survivors in slot order, and share the authority's transport pools with
/// the candidate. Any error leaves the caller's cursor unchanged. Earlier
/// writes may be durable and can be verified again on retry.
#[cfg(all(test, not(feature = "guest-lab")))]
async fn copy_page(
    plan: &ReplacementPlan,
    placement: &Placement,
    survivors: [&Frontend; 2],
    candidate: &Frontend,
    after: Option<Key>,
    max_rows: usize,
) -> Result<CopyPage> {
    walk_page(plan, placement, survivors, candidate, after, max_rows, None).await
}

pub(super) async fn copy_closure_page(
    plan: &ReplacementPlan,
    placement: &Placement,
    previous: &[Placement],
    survivors: [&Frontend; 2],
    candidate: &Frontend,
    after: Option<Key>,
) -> Result<CopyPage> {
    walk_page(
        plan,
        placement,
        survivors,
        candidate,
        after,
        8,
        Some(previous),
    )
    .await
}

#[cfg(test)]
mod budget_tests;

// Each row costs up to seven payloads of background pacing. A full
// eight-row page at 16 MiB otherwise spends 28 s of its 30 s budget
// before any network or storage work. Preserve the exclusive cursor
// through historical rows, which do not require a transfer.
fn page_prefix(rows: &[union::ObservedRow], include: impl Fn(&Key) -> bool) -> usize {
    let mut remaining = 32u64 << 20;
    for (index, (key, size, _)) in rows.iter().enumerate() {
        if include(key) {
            let Some(left) = remaining.checked_sub(*size) else {
                return index;
            };
            remaining = left;
        }
    }
    rows.len()
}

async fn walk_page(
    plan: &ReplacementPlan,
    placement: &Placement,
    survivors: [&Frontend; 2],
    candidate: &Frontend,
    after: Option<Key>,
    max_rows: usize,
    previous: Option<&[Placement]>,
) -> Result<CopyPage> {
    let group = usize::from(plan.group);
    let slot = usize::from(plan.slot);
    if group >= placement.weights().len()
        || slot >= plan.members.len()
        || plan.candidate == [0; 32]
        || plan.members.contains(&plan.candidate)
        || !(1..=union::ROWS).contains(&max_rows)
    {
        return Err("invalid replacement copy page or plan".into());
    }
    let original = plan.members.iter().enumerate().filter(|&(i, _)| i != slot);
    if survivors
        .iter()
        .zip(original)
        .any(|(peer, (_, id))| peer.replica.as_ref() != Some(&member_header(id)))
        || candidate.replica.as_ref() != Some(&member_header(&plan.candidate))
        || [survivors[0], survivors[1], candidate].iter().any(|peer| {
            peer.owner.is_masked()
                || !Arc::ptr_eq(&survivors[0].unary, &peer.unary)
                || !Arc::ptr_eq(&survivors[0].transfers, &peer.transfers)
                || !Arc::ptr_eq(&survivors[0].read_bodies, &peer.read_bodies)
                || !Arc::ptr_eq(&survivors[0].upload_bodies, &peer.upload_bodies)
        })
    {
        return Err(
            "replacement copy requires the exact pins and shared authority transport pools".into(),
        );
    }

    tokio::time::timeout(PAGE_TIMEOUT, async {
        confirm_candidate(candidate).await?;
        let inventory = union::survivors(survivors, after, max_rows).await?;
        let scanned = page_prefix(&inventory.rows, |key| placement.route(key) == group);
        let mut page = CopyPage {
            scanned,
            ..CopyPage::default()
        };
        if inventory.more || scanned < inventory.rows.len() {
            page.next = Some(
                inventory.rows[..scanned]
                    .last()
                    .ok_or("replacement copy did not advance")?
                    .0,
            );
        }
        for (key, size, presence) in inventory.rows.into_iter().take(scanned) {
            if placement.route(&key) != group {
                if previous.is_some_and(|history| !history.iter().any(|p| p.route(&key) == group)) {
                    return Err(Status::data_loss("unassigned replacement inventory row").into());
                }
                continue;
            }
            if previous.is_some() {
                // A source read, two target checks and up to two uploads with readback.
                reconcile::pace(size * 7).await;
            }
            let (copied, survivor_copy) = copy_row(
                survivors,
                candidate,
                key,
                size,
                presence,
                previous.is_some(),
            )
            .await?;
            page.survivor_copies += u64::from(survivor_copy);
            page.verified += 1;
            if copied {
                page.copied += 1;
                page.copied_bytes += size;
            }
        }
        Ok(page)
    })
    .await
    .map_err(|_| Status::deadline_exceeded("replacement copy page timed out"))?
}

async fn confirm_candidate(peer: &Frontend) -> std::result::Result<(), Status> {
    let invalid = || Status::data_loss("invalid replacement candidate identity or capabilities");
    let expected = peer.replica.as_ref().ok_or_else(invalid)?;
    let mut grpc = tonic::client::Grpc::new(peer.unary_channel()?).max_decoding_message_size(4096);
    grpc.ready()
        .await
        .map_err(|_| Status::unavailable("replacement candidate unavailable"))?;
    let reply = grpc
        .server_streaming(
            tonic::Request::new(GetCapabilitiesRequest::default()),
            hyper::http::uri::PathAndQuery::from_static(
                "/build.bazel.remote.execution.v2.Capabilities/GetCapabilities",
            ),
            tonic_prost::ProstCodec::<GetCapabilitiesRequest, ServerCapabilities>::default(),
        )
        .await?;
    let pins = reply.metadata().get_all(REPLICA);
    let mut pins = pins.iter();
    if pins.next().map(|pin| pin.as_encoded_bytes()) != Some(expected.as_bytes())
        || pins.next().is_some()
    {
        return Err(invalid());
    }
    let mut body = completion::body(reply)?;
    let caps = body
        .message()
        .await?
        .and_then(|caps| caps.cache_capabilities)
        .ok_or_else(invalid)?;
    if caps.max_cas_blob_size_bytes != forge_service::store::OBJECT_LIMIT as i64
        || !caps.digest_functions.contains(&1)
        || body
            .message()
            .await
            .map_err(completion::after_evidence)?
            .is_some()
        || completion::finish(&mut body)
            .await
            .map_err(completion::after_evidence)?
            .contains_key(REPLICA)
    {
        return Err(invalid());
    }
    Ok(())
}

async fn copy_row(
    survivors: [&Frontend; 2],
    candidate: &Frontend,
    key: Key,
    size: u64,
    presence: [Option<bool>; 3],
    close_survivors: bool,
) -> std::result::Result<(bool, bool), Status> {
    // The union has already bounded size and observed both original pins.
    let (source, verify_other) = match presence {
        [Some(true), Some(second), None] => (0, second),
        [Some(false), Some(true), None] => (1, false),
        _ => return Err(Status::data_loss("invalid replacement survivor evidence")),
    };
    let permit = repair::background_permit(&survivors[0].transfers)
        .ok_or_else(|| Status::resource_exhausted("replacement copy transfer budget exhausted"))?;
    let mut bytes = Vec::with_capacity(size as usize);
    stream::read_peer(survivors[source], key, size, &mut bytes)
        .await
        .map_err(completion::after_evidence)?;
    if verify_other {
        stream::check_peer(survivors[1], key, size, false)
            .await
            .map_err(completion::after_evidence)?;
    }
    let candidate_missing = match stream::check_peer(candidate, key, size, false).await {
        Ok(()) => false,
        Err(error) if error.code() == Code::NotFound => true,
        Err(error) => return Err(error),
    };
    // Inventory alone does not certify a miss at write time. A concurrent
    // bridge write may already have supplied the second survivor.
    let other = survivors[1 - source];
    let survivor_missing = if close_survivors && !verify_other {
        match stream::check_peer(other, key, size, false).await {
            Ok(()) => false,
            Err(error) if error.code() == Code::NotFound => true,
            Err(error) => return Err(error),
        }
    } else {
        false
    };
    if !candidate_missing && !survivor_missing {
        return Ok((false, false));
    }

    let upload = Arc::new(Upload {
        bytes,
        _transfer: permit,
    });
    let name = format!("uploads/replacement/{}", stream::blob_name(key, size));
    for (peer, missing) in [(other, survivor_missing), (candidate, candidate_missing)] {
        if missing {
            stream::write_peer(peer, name.clone(), &upload).await?;
            stream::check_peer(peer, key, size, false)
                .await
                .map_err(completion::after_evidence)?;
        }
    }
    Ok((candidate_missing, survivor_missing))
}

#[cfg(all(test, not(feature = "guest-lab")))]
pub(super) mod tests {
    use super::*;
    use crate::{
        Cache, Store,
        api::capabilities_server::CapabilitiesServer,
        cas_dir::Dir,
        frontend::cluster::connect_owner,
        incoming::AdmissionLayer,
        migration::Catalog,
        wire::{
            forge::migration::v1::migration_server::MigrationServer,
            google::bytestream::byte_stream_server::ByteStreamServer,
        },
    };
    use sha2::{Digest, Sha256};
    use std::{
        fs,
        net::Ipv4Addr,
        os::unix::fs::FileExt,
        sync::atomic::{AtomicUsize, Ordering::Relaxed},
    };
    use tokio::{net::TcpListener, task::JoinSet};
    use tokio_stream::wrappers::TcpListenerStream;
    use tonic::transport::Server;

    const MEMBERS: [Key; 3] = [[1; 32], [2; 32], [3; 32]];
    pub(in crate::frontend::cluster::replacement) const CANDIDATE: Key = [4; 32];

    fn hash(bytes: &[u8]) -> Key {
        Sha256::digest(bytes).into()
    }

    pub(in crate::frontend::cluster::replacement) struct Lab {
        servers: JoinSet<()>,
        dirs: [Dir; 3],
        pub(in crate::frontend::cluster::replacement) peers: [Frontend; 3],
        pub(in crate::frontend::cluster::replacement) plan: ReplacementPlan,
        candidate_writes: Arc<AtomicUsize>,
    }

    impl Lab {
        pub(in crate::frontend::cluster::replacement) async fn start(
            rows: [&[&[u8]]; 3],
            candidate_cap: u64,
            candidate_identity: Key,
        ) -> Self {
            let dirs = std::array::from_fn::<_, 3, _>(|_| Dir::new());
            let mut servers = JoinSet::new();
            let mut peers = Vec::<Frontend>::new();
            let mut candidate_port = 0;
            let candidate_writes = Arc::new(AtomicUsize::new(0));
            for (index, (dir, rows)) in dirs.iter().zip(rows).enumerate() {
                let cap = if index == 2 { candidate_cap } else { 1 << 20 };
                let mut store = Store::open(&dir.0, cap, 32, 32).unwrap();
                for bytes in rows {
                    store.put(hash(bytes), bytes).unwrap();
                }
                let cache = Cache::new(store);
                let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
                let port = listener.local_addr().unwrap().port();
                let pin = member_header(&[MEMBERS[0], MEMBERS[2], candidate_identity][index]);
                let writes = (index == 2).then(|| candidate_writes.clone());
                servers.spawn(async move {
                    Server::builder()
                        .layer(AdmissionLayer::new(Some(pin)))
                        .layer(tower::util::MapRequestLayer::new(
                            move |request: hyper::Request<tonic::body::Body>| {
                                if let Some(writes) = &writes
                                    && request.uri().path() == "/google.bytestream.ByteStream/Write"
                                {
                                    writes.fetch_add(1, Relaxed);
                                }
                                crate::incoming::preserve_request_errors(request)
                            },
                        ))
                        .add_service(CapabilitiesServer::new(cache.clone()))
                        .add_service(MigrationServer::new(Catalog::new(
                            cache.clone(),
                            crate::migration::Profile::Standard,
                        )))
                        .add_service(ByteStreamServer::new(cache))
                        .serve_with_incoming(TcpListenerStream::new(listener))
                        .await
                        .unwrap();
                });
                let owner = connect_owner(port).unwrap();
                let mut peer = match peers.first() {
                    None => Frontend::new(owner, false),
                    Some(first) => Frontend {
                        owner,
                        ..first.clone()
                    },
                };
                peer.replica = Some(member_header(&[MEMBERS[0], MEMBERS[2], CANDIDATE][index]));
                if index == 2 {
                    candidate_port = port;
                }
                peers.push(peer);
            }
            Self {
                servers,
                dirs,
                peers: peers.try_into().ok().unwrap(),
                candidate_writes,
                plan: ReplacementPlan {
                    current: (1, [10; 32]),
                    next: (2, [20; 32]),
                    group: 0,
                    slot: 1,
                    port: candidate_port,
                    members: MEMBERS,
                    candidate: CANDIDATE,
                },
            }
        }

        async fn page(
            &self,
            placement: &Placement,
            after: Option<Key>,
            rows: usize,
        ) -> Result<CopyPage> {
            copy_page(
                &self.plan,
                placement,
                [&self.peers[0], &self.peers[1]],
                &self.peers[2],
                after,
                rows,
            )
            .await
        }

        pub(in crate::frontend::cluster::replacement) fn payload(&self, member: usize) -> Vec<u8> {
            fs::read(self.dirs[member].0.join("payload.v1.seg")).unwrap()
        }

        pub(in crate::frontend::cluster::replacement) async fn finish(mut self) {
            self.servers.shutdown().await;
        }
    }

    #[tokio::test]
    async fn replacement_copy_pages_advance_past_history_and_retry_without_rewriting() {
        let historical = b"history".as_slice();
        let existing = &[17][..];
        let needed = b"needed".as_slice();
        let cursors = [hash(historical), hash(existing), hash(needed)];
        // The two-group initial map uses the low bit of the first digest
        // byte. The independent fixture has one off-group row first.
        assert_eq!(cursors.map(|key| key[0] & 1), [1, 0, 0]);
        assert!(cursors.windows(2).all(|pair| pair[0] < pair[1]));
        let lab = Lab::start(
            [&[historical, existing], &[existing, needed], &[existing]],
            1 << 20,
            CANDIDATE,
        )
        .await;
        let map = Placement::initial(2).unwrap();
        assert_eq!(
            lab.page(&map, None, 1).await.unwrap(),
            CopyPage {
                scanned: 1,
                next: Some(cursors[0]),
                ..CopyPage::default()
            }
        );
        assert_eq!(
            lab.page(&map, Some(cursors[0]), 1).await.unwrap(),
            CopyPage {
                scanned: 1,
                verified: 1,
                next: Some(cursors[1]),
                ..CopyPage::default()
            }
        );
        assert_eq!(lab.payload(2), existing);
        assert_eq!(lab.candidate_writes.load(Relaxed), 0);
        assert_eq!(
            lab.page(&map, Some(cursors[1]), 1).await.unwrap(),
            CopyPage {
                scanned: 1,
                verified: 1,
                copied: 1,
                copied_bytes: needed.len() as u64,
                survivor_copies: 0,
                next: None,
            }
        );
        let candidate_bytes = [existing, needed].concat();
        assert_eq!(lab.payload(2), candidate_bytes);
        assert_eq!(lab.candidate_writes.load(Relaxed), 1);
        assert_eq!(
            lab.page(&map, Some(cursors[1]), 1).await.unwrap(),
            CopyPage {
                scanned: 1,
                verified: 1,
                ..CopyPage::default()
            }
        );
        assert_eq!(lab.payload(2), candidate_bytes);
        assert_eq!(lab.candidate_writes.load(Relaxed), 1);
        assert_eq!(lab.payload(0), [historical, existing].concat());
        assert_eq!(lab.payload(1), [existing, needed].concat());
        lab.finish().await;
    }

    async fn refused(lab: &Lab, code: Code) {
        let error = lab
            .page(&Placement::initial(1).unwrap(), None, 8)
            .await
            .unwrap_err();
        assert_eq!(
            error.downcast_ref::<Status>().unwrap().code(),
            code,
            "{error}"
        );
        assert!(lab.payload(2).is_empty());
    }

    #[tokio::test]
    async fn replacement_copy_refuses_a_corrupt_reported_survivor_even_with_a_good_source() {
        let bytes = b"shared survivor data".as_slice();
        let lab = Lab::start([&[bytes], &[bytes], &[]], 1 << 20, CANDIDATE).await;
        let file = fs::OpenOptions::new()
            .write(true)
            .open(lab.dirs[1].0.join("payload.v1.seg"))
            .unwrap();
        file.write_all_at(b"x", bytes.len() as u64 - 1).unwrap();
        refused(&lab, Code::DataLoss).await;
        assert_eq!(lab.candidate_writes.load(Relaxed), 0);
        lab.finish().await;
    }

    #[tokio::test]
    async fn replacement_copy_refuses_wrong_candidate_and_pressure_without_a_candidate_write() {
        let bytes = b"only one survivor lists this row".as_slice();
        let wrong = Lab::start([&[bytes], &[], &[]], 1 << 20, [9; 32]).await;
        refused(&wrong, Code::Unavailable).await;
        assert_eq!(wrong.candidate_writes.load(Relaxed), 0);
        wrong.finish().await;

        let full = Lab::start([&[bytes], &[], &[]], 1, CANDIDATE).await;
        refused(&full, Code::ResourceExhausted).await;
        assert_eq!(full.candidate_writes.load(Relaxed), 1);
        full.finish().await;

        let busy = Lab::start([&[bytes], &[], &[]], 1 << 20, CANDIDATE).await;
        let foreground = busy.peers[0]
            .transfers
            .clone()
            .try_acquire_many_owned(3)
            .unwrap();
        refused(&busy, Code::ResourceExhausted).await;
        assert_eq!(busy.candidate_writes.load(Relaxed), 0);
        assert_eq!(busy.peers[0].transfers.available_permits(), 1);
        drop(foreground);
        busy.finish().await;
    }
}
