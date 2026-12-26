// Reuse the existing deterministic payload and pin-aware read/status oracle.
// This upload needs its terminal status because the transport is interrupted.
include!("../large_two_ack/protocol.rs");

pub(super) async fn interrupted_write(
    client: &mut Client,
    blob: &Blob,
) -> Result<i64, tonic::Status> {
    let mut name = blob.upload();
    let (size, seed) = (blob.size, blob.seed);
    let frames = tokio_stream::iter((0..size).step_by(FRAME).map(move |offset| {
        let mut data = vec![0; FRAME.min(size - offset)];
        fill(seed, offset, &mut data);
        WriteRequest {
            resource_name: std::mem::take(&mut name),
            write_offset: offset as i64,
            finish_write: offset + data.len() == size,
            data,
        }
    }));
    timeout(RPC, client.write(request(frames, None)))
        .await
        .expect("interrupted write must return a gRPC outcome")
        .map(|reply| reply.into_inner().committed_size)
}
