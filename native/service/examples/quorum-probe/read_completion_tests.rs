//! Replay must prove stream completion as well as the exact payload.
use super::*;
use prost::Message as _;
use tokio::net::TcpListener;
use tonic::codegen::{Bytes, http};

async fn replay(header: bool, codes: &'static [&'static str]) -> Result<()> {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let blob = Record::new(0).output;
    let data = blob.data.clone();
    let server = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let mut connection = h2::server::handshake(socket).await.unwrap();
        let (request, mut send) = connection.accept().await.unwrap().unwrap();
        assert_eq!(request.uri().path(), "/google.bytestream.ByteStream/Read");
        let mut reply = http::Response::builder().header("content-type", "application/grpc");
        if header {
            reply = reply.header("grpc-status", "0");
        }
        let mut stream = send.send_response(reply.body(()).unwrap(), false).unwrap();
        let bytes = ReadResponse { data: data.into() }.encode_to_vec();
        let mut frame = vec![0];
        frame.extend_from_slice(&(bytes.len() as u32).to_be_bytes());
        frame.extend_from_slice(&bytes);
        stream.send_data(Bytes::from(frame), false).unwrap();
        let mut trailers = http::HeaderMap::new();
        for code in codes {
            trailers.append("grpc-status", http::HeaderValue::from_static(code));
        }
        stream.send_trailers(trailers).unwrap();
        // Keep the connection alive through delivery, with no second RPC.
        let _ = std::future::poll_fn(|cx| connection.poll_closed(cx)).await;
    });
    let mut client = Client::connect(port).await.unwrap();
    let result = client.verify_whole_read(&blob).await;
    drop(client);
    server.await.unwrap();
    result
}

#[tokio::test]
async fn replay_requires_one_terminal_success_after_exact_bytes() {
    timeout(Duration::from_secs(8), async {
        replay(false, &["0"]).await.unwrap();
        for (header, codes) in [
            (false, &["0", "15"][..]),
            (false, &["0", "0"][..]),
            (true, &["0"][..]),
        ] {
            let error = replay(header, codes).await.unwrap_err();
            assert_eq!(
                error.downcast_ref::<Status>().unwrap().code(),
                Code::DataLoss
            );
        }
    })
    .await
    .expect("completion fixture timed out");
}
