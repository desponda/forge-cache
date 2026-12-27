//! Interrupt the selected real owner after forwarding a bounded read prefix.
use super::*;
use crate::restart_ports::{release, reserve};
use http_body_util::{BodyStream, StreamBody};
use redb::{Database, TableDefinition};
use std::{
    convert::Infallible,
    net::Ipv4Addr,
    os::unix::process::ExitStatusExt,
    sync::{Arc, Mutex},
};
use tokio::{net::TcpListener, sync::oneshot, task::JoinHandle};
use tokio_stream::{StreamExt, wrappers::TcpListenerStream};
use tonic::{Status, body::Body, codegen::http as wire_http, transport::Server};
use tower::{ServiceExt, service_fn};

const PREFIX: usize = 256 << 10;
const GATE: Duration = Duration::from_secs(5);
const READ: &str = "/google.bytestream.ByteStream/Read";

type Hold = (oneshot::Sender<usize>, oneshot::Receiver<()>);

struct Relay {
    port: u16,
    upstream: Arc<Mutex<Option<SocketAddrV4>>>,
    hold: Arc<Mutex<Option<Hold>>>,
    task: JoinHandle<()>,
}

impl Relay {
    async fn start(upstream: SocketAddrV4) -> Self {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let upstream = Arc::new(Mutex::new(Some(upstream)));
        let hold = Arc::new(Mutex::new(None::<Hold>));
        let (target, pending) = (upstream.clone(), hold.clone());
        let proxy = service_fn(move |call: wire_http::Request<Body>| {
            let target = *target.lock().unwrap();
            let hold = if call.uri().path() == READ {
                pending.lock().unwrap().take()
            } else {
                None
            };
            async move {
                let Some(target) = target else {
                    return Ok::<_, Infallible>(
                        Status::unavailable("fixture owner offline").into_http(),
                    );
                };
                let endpoint = Endpoint::from_shared(format!("http://{target}"))
                    .unwrap()
                    .connect_timeout(GATE);
                let reply = match endpoint.connect_lazy().oneshot(call).await {
                    Ok(reply) => reply,
                    Err(_) => {
                        return Ok::<_, Infallible>(
                            Status::unavailable("fixture owner offline").into_http(),
                        );
                    }
                };
                let Some(hold) = hold else {
                    return Ok(reply);
                };
                Ok(reply.map(|body| {
                    let mut hold = Some(hold);
                    let mut forwarded = 0;
                    let frames = BodyStream::new(body).then(move |frame| {
                        let pause = if forwarded >= PREFIX {
                            hold.take().map(|hold| (hold, forwarded))
                        } else {
                            None
                        };
                        if let Some(data) = frame.as_ref().ok().and_then(|frame| frame.data_ref()) {
                            forwarded += data.len();
                        }
                        async move {
                            if let Some(((arrived, cut), prefix)) = pause {
                                let _ = arrived.send(prefix);
                                timeout(GATE, cut)
                                    .await
                                    .map_err(|_| {
                                        Status::deadline_exceeded("fixture gate timed out")
                                    })?
                                    .map_err(|_| Status::cancelled("fixture gate dropped"))?;
                                // The test reaps the owner before cutting this
                                // response. Drop any buffered frame and trailers.
                                return Err(Status::unavailable("fixture lost owner during reply"));
                            }
                            frame
                        }
                    });
                    Body::new(StreamBody::new(frames))
                }))
            }
        });
        let task = tokio::spawn(async move {
            Server::builder()
                .concurrency_limit_per_connection(4)
                .serve_with_incoming(proxy, TcpListenerStream::new(listener))
                .await
                .expect("serve fixture relay");
        });
        Self {
            port,
            upstream,
            hold,
            task,
        }
    }

    fn arm(&self) -> (oneshot::Receiver<usize>, oneshot::Sender<()>) {
        let (arrived, wait) = oneshot::channel();
        let (cut, release) = oneshot::channel();
        assert!(
            self.hold
                .lock()
                .unwrap()
                .replace((arrived, release))
                .is_none()
        );
        (wait, cut)
    }

    fn set_owner(&self, owner: Option<&Service>) {
        *self.upstream.lock().unwrap() = owner.map(|owner| owner.ready.address);
    }
}

impl Drop for Relay {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn seed(client: &mut Streams, size: usize) -> String {
    let digest = large_digest(size);
    let blob = format!("blobs/{}/{}", digest.hash, digest.size_bytes);
    let upload = format!("uploads/loss-with-ram/{blob}");
    check_status(client, None, &upload, None).await;
    let response = timeout(
        RPC,
        client.write(request(upload_frames(upload.clone(), size), None)),
    )
    .await
    .expect("mirrored seed deadline")
    .expect("strict seed acknowledgement");
    assert_eq!(response.into_inner().committed_size, digest.size_bytes);
    check_status(client, None, &upload, Some(digest.size_bytes)).await;
    blob
}

fn full_read(blob: &str) -> Request<ReadRequest> {
    request(
        ReadRequest {
            resource_name: blob.to_owned(),
            read_offset: 0,
            read_limit: 0,
        },
        None,
    )
}

async fn exercise_large_read_loss(size: usize) {
    const SMALL: usize = 37;
    const HITS: &str = "forge_cache_frontend_ram_hits_total";
    const KEYS: &str = "forge_cache_frontend_ram_resident_keys";
    const BYTES: &str = "forge_cache_frontend_ram_resident_bytes";
    const FILLS: &str = "forge_cache_frontend_ram_verified_fills_total";
    const MISSES: &str = "forge_cache_frontend_ram_misses_total";
    let root = TestRoot::new().unwrap();
    let actions = root.store("authority").unwrap();
    let scratch = root.store("scratch").unwrap().canonicalize().unwrap();
    let dirs = std::array::from_fn::<_, 3, _>(|i| root.store(&format!("owner-{i}")).unwrap());
    let max_bytes = if size == MAX_SIZE {
        256 << 20
    } else {
        64 << 20
    };
    let [first, mut lost, third] = dirs
        .each_ref()
        .map(|dir| owner(&root, dir, 0, max_bytes, false));
    let relays = [
        Relay::start(first.ready.address).await,
        Relay::start(lost.ready.address).await,
        Relay::start(third.ready.address).await,
    ];
    let ports = relays.each_ref().map(|relay| relay.port);
    let mut command = root.router(&actions, 0, &[ports]);
    command
        .env("FORGE_CLUSTER_SPOOL_DIR", &scratch)
        .env("FORGE_MIRROR_ACKS", "3")
        .env("FORGE_FRONTEND_RAM_BYTES", (32 << 20).to_string())
        .env("FORGE_INVENTORY_PORT", "0");
    let router = root
        .start(command, START)
        .expect("start large router with RAM");
    let inventory = router.ready.inventory.unwrap();
    let channel = connect(router.ready.address).await;
    if size == MAX_SIZE {
        check_router_limit(channel.clone()).await;
    }
    let mut client = Streams::new(channel).max_decoding_message_size(READ_FRAME + 16);
    let hot = seed(&mut client, SMALL).await;
    let large = seed(&mut client, size).await;

    // First owner serves the initial fill, and the next read is a RAM hit.
    // The next owner selection therefore starts at the relayed member.
    for _ in 0..2 {
        read_exact(&mut client, None, &hot, 0, 0, SMALL).await;
    }
    let warm = http::scrape_while_busy(inventory).await;
    assert_eq!(counter(&warm, HITS), 1);
    assert_eq!(counter(&warm, KEYS), 1);
    assert_eq!(counter(&warm, BYTES), SMALL as u64);

    let (prefix, cut) = relays[1].arm();
    {
        let reading = client.read(full_read(&large));
        tokio::pin!(reading);
        let prefix = tokio::select! {
            result = &mut reading => panic!("large response opened before the held owner prefix: {result:?}"),
            result = timeout(GATE, prefix) => result.expect("owner prefix deadline").expect("owner prefix"),
        };
        assert!((PREFIX..size).contains(&prefix), "partial owner response");
        assert!(
            timeout(Duration::from_millis(150), &mut reading)
                .await
                .is_err(),
            "router exposed an unverified owner response"
        );
        assert_eq!(
            lost.crash(GATE)
                .expect("reap selected owner")
                .status
                .signal(),
            Some(9)
        );
        relays[1].set_owner(None);
        cut.send(()).expect("relay still holding partial reply");
        let mut stream = timeout(RPC, reading)
            .await
            .expect("failover deadline")
            .expect("same request must use a verified surviving replica")
            .into_inner();
        timeout(RPC, verify_frames(&mut stream, 0, size))
            .await
            .unwrap();
    }
    let failover = http::scrape_while_busy(inventory).await;
    let peer = |report: &str, family: &str, member| {
        counter(
            report,
            &format!("forge_mirror_{family}_total{{group=\"0\",peer=\"{member}\"}}"),
        )
    };
    assert_eq!(
        peer(&failover, "read_attempts", 1) - peer(&warm, "read_attempts", 1),
        1
    );
    assert_eq!(
        peer(&failover, "read_selected_items", 1),
        peer(&warm, "read_selected_items", 1)
    );
    let selections: u64 = [0, 2]
        .into_iter()
        .map(|member| {
            peer(&failover, "read_selected_items", member)
                - peer(&warm, "read_selected_items", member)
        })
        .sum();
    assert_eq!(
        selections, 1,
        "one verified survivor supplied the whole result"
    );

    stop(first);
    stop(third);
    relays[0].set_owner(None);
    relays[2].set_owner(None);
    let error = timeout(RPC, client.read(full_read(&large)))
        .await
        .expect("all owners offline deadline")
        .expect_err("a fresh large read must fail before returning a stream");
    assert_eq!(error.code(), Code::Unavailable, "{error}");
    read_exact(&mut client, None, &hot, 0, 0, SMALL).await;

    // Keep the authority's endpoint and volume pin fixed without racing
    // another test for a released backend port.
    let reopened = owner(&root, &dirs[1], 0, max_bytes, true);
    relays[1].set_owner(Some(&reopened));
    read_exact(&mut client, None, &large, 0, 0, size).await;
    let recovered = http::scrape_while_busy(inventory).await;
    assert_eq!(
        peer(&recovered, "read_selected_items", 1),
        peer(&failover, "read_selected_items", 1) + 1
    );
    assert_eq!(counter(&recovered, HITS), counter(&warm, HITS) + 1);
    for name in [KEYS, BYTES, FILLS, MISSES] {
        assert_eq!(counter(&recovered, name), counter(&warm, name), "{name}");
    }
    assert_empty_spool(&scratch);
    drop(client);
    stop(router);
    stop(reopened);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn large_read_retries_a_lost_owner_without_using_warm_ram() {
    exercise_large_read_loss(DEFAULT_SIZE).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn large_cluster_refuses_a_reconnected_standard_owner_with_the_same_id() {
    const SIZE: usize = 37;
    const QUOTA: usize = 64 << 20;
    let root = TestRoot::new().unwrap();
    let [router_listener] = reserve::<1>().expect("reserve the restartable router port");
    let authority = root.store("authority").unwrap();
    let spool = root.store("scratch").unwrap().canonicalize().unwrap();
    let dirs = std::array::from_fn::<_, 3, _>(|i| root.store(&format!("owner-{i}")).unwrap());
    let [first, second, third] = dirs
        .each_ref()
        .map(|dir| owner(&root, dir, 0, QUOTA, false));
    let relay = Relay::start(third.ready.address).await;
    let peers = [
        first.ready.address.port(),
        second.ready.address.port(),
        relay.port,
    ];
    let cluster = router(
        &root,
        &authority,
        &spool,
        release(router_listener),
        peers,
        false,
    );
    stop(third);

    // Copy only the valid identity row into a separately initialized standard
    // store. This fixture keeps the pin equal and varies only the profile.
    let ordinary_dir = root.store("standard-replacement").unwrap();
    drop(forge_service::store::Store::open(&ordinary_dir, QUOTA as u64, 1024, 8192).unwrap());
    {
        type Key = [u8; 32];
        const MEMBER: TableDefinition<u8, (&Key, &Key)> = TableDefinition::new("member.v1");
        let large_index = Database::open(dirs[2].join("index.large.v1.redb")).unwrap();
        let large_tx = large_index.begin_read().unwrap();
        let large_members = large_tx.open_table(MEMBER).unwrap();
        let identity = large_members.get(0).unwrap().unwrap();
        let ordinary_index = Database::open(ordinary_dir.join("index.v1.redb")).unwrap();
        let tx = ordinary_index.begin_write().unwrap();
        tx.open_table(MEMBER)
            .unwrap()
            .insert(0, identity.value())
            .unwrap();
        tx.commit().unwrap();
    }
    let mut command = root.owner(&ordinary_dir, 0);
    command.env("FORGE_REQUIRE_EXISTING_STORE", "1");
    let standard = root.start(command, START).unwrap();
    relay.set_owner(Some(&standard));

    let digest = large_digest(SIZE);
    let blob = format!("blobs/{}/{}", digest.hash, digest.size_bytes);
    let upload = format!("uploads/profile-binding/{blob}");
    let address = cluster.ready.address;
    let channel = connect(address).await;
    let mut client = Streams::new(channel.clone());
    let error = timeout(
        RPC,
        client.write(request(upload_frames(upload.clone(), SIZE), None)),
    )
    .await
    .expect("routed write deadline")
    .expect_err("a standard replacement must not acknowledge a large profile write");
    assert_eq!(error.code(), Code::Unavailable);
    assert_eq!(error.message(), "wrong storage member");
    let direct = connect(standard.ready.address).await;
    check_presence(direct.clone(), None, &digest, false).await;
    let mut cas =
        api::content_addressable_storage_client::ContentAddressableStorageClient::new(channel);
    let error = cas
        .find_missing_blobs(request(
            api::FindMissingBlobsRequest {
                blob_digests: vec![digest.clone()],
                digest_function: 1,
                ..Default::default()
            },
            None,
        ))
        .await
        .expect_err("a profile mismatch must not appear absent");
    assert_eq!(error.code(), Code::Unavailable);
    assert_eq!(error.message(), "wrong storage member");
    let error = client
        .query_write_status(request(
            QueryWriteStatusRequest {
                resource_name: upload.clone(),
            },
            None,
        ))
        .await
        .expect_err("a profile mismatch must not report a completed or missing write");
    assert_eq!(error.code(), Code::Unavailable);
    assert_eq!(error.message(), "wrong storage member");

    // The replacement must also be refused when it has the requested
    // bytes. Use an object that neither of the valid owners has received.
    let direct_size = SIZE + 1;
    let direct_digest = large_digest(direct_size);
    let direct_blob = format!("blobs/{}/{}", direct_digest.hash, direct_digest.size_bytes);
    let direct_upload = format!("uploads/profile-binding/{direct_blob}");
    let mut direct = Streams::new(direct);
    let missing = direct
        .read(full_read(&direct_blob))
        .await
        .expect_err("unseeded standard owner returns a miss");
    assert_eq!(missing.code(), Code::NotFound);
    let error = client
        .read(full_read(&direct_blob))
        .await
        .expect_err("a wrong-profile miss cannot become a routed miss");
    assert_eq!(error.code(), Code::Unavailable);
    assert_eq!(error.message(), "wrong storage member");

    let receipt = direct
        .write(request(upload_frames(direct_upload, direct_size), None))
        .await
        .expect("standard owner accepts an ordinary direct write")
        .into_inner();
    assert_eq!(receipt.committed_size, direct_digest.size_bytes);
    read_exact(&mut direct, None, &direct_blob, 0, 0, direct_size).await;
    let error = client
        .read(full_read(&direct_blob))
        .await
        .expect_err("a verified digest does not make a wrong-profile owner a hit");
    assert_eq!(error.code(), Code::Unavailable);
    assert_eq!(error.message(), "wrong storage member");

    drop(client);
    stop(cluster);
    let members = authority.join("members.v1");
    let membership = fs::read(&members).unwrap();
    let mut reopen = root.router(&authority, address.port(), &[peers]);
    reopen
        .env("FORGE_MIRROR_ACKS", "3")
        .env("FORGE_CLUSTER_SPOOL_DIR", &spool)
        .env("FORGE_REQUIRE_EXISTING_STORE", "1");
    let Err(error) = root.start(reopen, START) else {
        panic!("strict reopen treated the live wrong-profile owner as offline");
    };
    assert!(error.cleanup_error.is_none(), "{error}");
    let exit = error.exit.expect("reopen must exit before readiness");
    assert_eq!(exit.status.code(), Some(1), "{exit:?}");
    assert!(exit.stdout.is_empty(), "{exit:?}");
    assert!(exit.stderr.contains("wrong storage member"), "{exit:?}");
    assert_eq!(fs::read(&members).unwrap(), membership);
    stop(standard);

    let third = owner(&root, &dirs[2], 0, QUOTA, true);
    relay.set_owner(Some(&third));
    let cluster = router(&root, &authority, &spool, address.port(), peers, true);
    let mut client = Streams::new(connect(address).await);
    let reply = timeout(
        RPC,
        client.write(request(upload_frames(upload, SIZE), None)),
    )
    .await
    .unwrap()
    .expect("original owner must accept retry");
    assert_eq!(reply.into_inner().committed_size, digest.size_bytes);
    read_exact(&mut client, None, &blob, 0, 0, SIZE).await;
    assert_eq!(fs::read(&members).unwrap(), membership);
    stop(cluster);
    [first, second, third].into_iter().for_each(stop);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires an isolated ext4 test volume for three 128 MiB copies and scratch"]
async fn exact_128_mib_read_recovers_from_owner_loss() {
    exercise_large_read_loss(MAX_SIZE).await;
}
