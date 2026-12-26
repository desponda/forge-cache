//! Verify a large dependency directly on its pinned owner with a metadata-only reply.
use super::{
    Code, DEFAULT_SIZE, PIN_HEADER, Pin, RPC, START, Service, SocketAddrV4, Streams, TestRoot,
    check_status, connect, fill, large_digest, owner_pin, request, stop, timeout, upload_frames,
    wire::forge::migration::v1::{Entry, ListRequest, migration_client::MigrationClient},
};
use prost::{Message, bytes::Bytes};
use std::{fs::OpenOptions, os::unix::fs::FileExt, path::Path};
use tokio::{net::TcpStream, task::JoinSet};
use tonic::codegen::http;

const VERIFY: &str = "/forge.migration.v1.ContentVerifier/Verify";
const INVENTORY_HEADER: &str = "x-forge-large-inventory-v1";

fn start(root: &TestRoot, volume: &Path, verify: bool, strict: bool) -> Service {
    let mut command = root.owner(volume, 0);
    command
        .env("TOKIO_WORKER_THREADS", "2")
        .env("FORGE_LARGE_BLOBS", "1")
        .env("FORGE_LARGE_INVENTORY", "1")
        .env("FORGE_LOCAL_VERIFY", if verify { "1" } else { "0" })
        .env(
            "FORGE_REQUIRE_EXISTING_STORE",
            if strict { "1" } else { "0" },
        )
        .env("FORGE_MAX_BYTES", (64 << 20).to_string())
        .env("FORGE_MAX_PARTS", "8192");
    root.start(command, START).unwrap_or_else(|error| {
        panic!("start large owner (verify={verify}, strict={strict}): {error}")
    })
}

fn typed(pin: &Pin) -> Pin {
    format!("large-v1.{}", pin.to_str().unwrap())
        .parse()
        .unwrap()
}

async fn indexed(address: SocketAddrV4, pin: &Pin, entry: &Entry) {
    let channel = connect(address).await;
    let mut query = request(ListRequest::default(), Some(pin));
    query
        .metadata_mut()
        .insert(INVENTORY_HEADER, Pin::from_static("1"));
    let page = MigrationClient::new(channel)
        .max_decoding_message_size(8192)
        .list_cas(query)
        .await
        .expect("pinned large inventory");
    assert_eq!(
        page.metadata().get(INVENTORY_HEADER),
        Some(&Pin::from_static("1"))
    );
    let page = page.into_inner();
    assert!(!page.more);
    assert_eq!(page.entries.as_slice(), std::slice::from_ref(entry));
}

async fn verify(address: SocketAddrV4, entry: &Entry, pins: &[&Pin], expected: Code) {
    timeout(RPC, async {
        let message = entry.encode_to_vec();
        let mut frame = vec![0];
        frame.extend_from_slice(&(message.len() as u32).to_be_bytes());
        frame.extend_from_slice(&message);

        let socket = TcpStream::connect(address).await.unwrap();
        let (sender, connection) = h2::client::Builder::new()
            .initial_window_size(128)
            .handshake(socket)
            .await
            .unwrap();

        let mut call = http::Request::post(format!("http://{address}{VERIFY}"))
            .header("content-type", "application/grpc")
            .header("te", "trailers");
        for pin in pins {
            call = call.header(PIN_HEADER, pin.to_str().unwrap());
        }
        let (reply, mut outbound) = sender
            .ready()
            .await
            .unwrap()
            .send_request(call.body(()).unwrap(), false)
            .unwrap();
        outbound
            .send_data(Bytes::copy_from_slice(&frame), true)
            .unwrap();
        // Queue the complete small unary request before polling the
        // connection. A header-only refusal may otherwise close the stream
        // before send_data runs on a second runtime thread.
        let mut drivers = JoinSet::new();
        drivers.spawn(connection);
        let (head, mut body) = reply
            .await
            .expect("verification response headers")
            .into_parts();
        assert_eq!(head.status, http::StatusCode::OK);

        // Require the exact one uncompressed Entry frame on success and
        // zero DATA bytes on refusal. A second message or payload byte fails.
        let expected_data = if expected == Code::Ok {
            frame.as_slice()
        } else {
            &[]
        };
        let mut remaining = expected_data;
        while let Some(data) = body.data().await {
            let data = data.expect("verification response DATA");
            remaining = remaining
                .strip_prefix(data.as_ref())
                .expect("response must contain only the exact metadata frame");
        }
        assert!(remaining.is_empty(), "short verification response");
        let trailers = body
            .trailers()
            .await
            .expect("verification response trailers");
        let mut statuses = head.headers.get_all("grpc-status").iter().chain(
            trailers
                .iter()
                .flat_map(|headers| headers.get_all("grpc-status").into_iter()),
        );
        let code = statuses.next().expect("terminal gRPC status");
        assert_eq!(Code::from_bytes(code.as_bytes()), expected, "{head:?}");
        assert!(statuses.next().is_none(), "conflicting gRPC status");
        let mut echoed = head.headers.get_all(PIN_HEADER).iter();
        if expected == Code::Ok {
            assert!(!head.headers.contains_key("grpc-status"));
            assert_eq!(
                echoed.next().map(http::HeaderValue::as_bytes),
                Some(pins[0].as_encoded_bytes())
            );
        }
        assert!(echoed.next().is_none(), "unexpected receipt identity");
        assert!(
            trailers
                .as_ref()
                .is_none_or(|headers| !headers.contains_key(PIN_HEADER)),
            "receipt identity in terminal trailers"
        );
    })
    .await
    .expect("pinned verification deadline");
}

fn corrupt_last_byte(volume: &Path, size: u64) {
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(volume.join("payload.v1.seg"))
        .unwrap();
    // Only the large fixture was written. Its distinct chunks occupy the
    // segment in upload order, so this byte is in the far end of the object.
    assert_eq!(file.metadata().unwrap().len(), size);
    let mut actual = [0];
    let mut expected = [0];
    fill((size - 1) as usize, &mut expected);
    file.read_exact_at(&mut actual, size - 1).unwrap();
    assert_eq!(actual, expected);
    file.write_all_at(&[actual[0] ^ 1], size - 1).unwrap();
    file.sync_data().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn large_owner_verifies_only_healthy_pinned_content_when_enabled() {
    let root = TestRoot::new().unwrap();
    let volume = root.store("large-owner-local").unwrap();
    let digest = large_digest(DEFAULT_SIZE);
    let entry = Entry {
        digest: digest
            .hash
            .as_bytes()
            .as_chunks::<2>()
            .0
            .iter()
            .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
            .collect(),
        size: DEFAULT_SIZE as u64,
    };
    let upload = format!(
        "uploads/owner-local/blobs/{}/{}",
        digest.hash, digest.size_bytes
    );

    let owner = start(&root, &volume, true, false);
    let address = owner.ready.address;
    let channel = connect(address).await;
    let pin = owner_pin(channel.clone(), None).await;
    let typed_pin = typed(&pin);
    verify(address, &entry, &[&typed_pin], Code::NotFound).await;

    let mut streams = Streams::new(channel);
    let write = streams
        .write(request(
            upload_frames(upload.clone(), DEFAULT_SIZE),
            Some(&pin),
        ))
        .await
        .expect("large owner upload acknowledgement")
        .into_inner();
    assert_eq!(write.committed_size, digest.size_bytes);
    check_status(&mut streams, Some(&pin), &upload, Some(digest.size_bytes)).await;
    indexed(address, &pin, &entry).await;
    verify(address, &entry, &[&typed_pin], Code::Ok).await;

    let mut wrong = pin.to_str().unwrap().to_owned();
    wrong.replace_range(..1, if wrong.starts_with('0') { "1" } else { "0" });
    let wrong_pin = typed(&wrong.parse().unwrap());
    verify(address, &entry, &[&wrong_pin], Code::Unavailable).await;
    verify(address, &entry, &[&pin], Code::Unavailable).await;
    verify(
        address,
        &entry,
        &[&typed_pin, &typed_pin],
        Code::Unavailable,
    )
    .await;
    verify(address, &entry, &[], Code::FailedPrecondition).await;

    let mut wrong_size = entry.clone();
    wrong_size.size += 1;
    verify(address, &wrong_size, &[&typed_pin], Code::NotFound).await;
    let mut missing = entry.clone();
    missing.digest[0] ^= 1;
    verify(address, &missing, &[&typed_pin], Code::NotFound).await;
    drop(streams);
    stop(owner);

    let disabled = start(&root, &volume, false, true);
    let address = disabled.ready.address;
    owner_pin(connect(address).await, Some(&pin)).await;
    indexed(address, &pin, &entry).await;
    verify(address, &entry, &[&typed_pin], Code::Unimplemented).await;
    stop(disabled);

    corrupt_last_byte(&volume, entry.size);
    let damaged = start(&root, &volume, true, true);
    let address = damaged.ready.address;
    owner_pin(connect(address).await, Some(&pin)).await;
    indexed(address, &pin, &entry).await;
    verify(address, &entry, &[&typed_pin], Code::DataLoss).await;
    stop(damaged);
}
