//! One fixed-size request on a local abstract socket. The CLI keeps the
//! stream open. EOF before the publication barrier cancels copying.
use super::{Coordinator, Ports, Result, layout, repair_status};
use std::{io, path::Path, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{UnixListener, UnixStream},
    time::timeout,
};

const HANDSHAKE: Duration = Duration::from_secs(3);
const LIMIT: u64 = 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Request {
    pub(super) generation: u64,
    pub(super) weight: u16,
    pub(super) ports: Ports,
}

impl Request {
    fn encode(self) -> [u8; 16] {
        let mut frame = [0; 16];
        frame[..8].copy_from_slice(&self.generation.to_le_bytes());
        frame[8..10].copy_from_slice(&self.weight.to_le_bytes());
        for (chunk, value) in frame[10..]
            .as_chunks_mut::<2>()
            .0
            .iter_mut()
            .zip(self.ports)
        {
            chunk.copy_from_slice(&value.to_le_bytes());
        }
        frame
    }

    fn decode(frame: [u8; 16]) -> Result<Self> {
        let generation = u64::from_le_bytes(frame[..8].try_into()?);
        let weight = u16::from_le_bytes(frame[8..10].try_into()?);
        let ports =
            std::array::from_fn(|i| u16::from_le_bytes([frame[10 + i * 2], frame[11 + i * 2]]));
        if generation == 0 || !(1..=256).contains(&weight) {
            return Err("expected a committed generation and weight 1 through 256".into());
        }
        Ok(Self {
            generation,
            weight,
            ports,
        })
    }
}

pub(crate) async fn grow_live(dir: &str, generation: u64, weight: u16, triple: &str) -> Result<()> {
    let ports = layout(&[triple.to_owned()], 0)?[0];
    let frame = Request {
        generation,
        weight,
        ports,
    }
    .encode();
    Request::decode(frame)?;
    let (addr, uid) = repair_status::local_endpoint(Path::new(dir), "grow")?;
    let mut socket = timeout(HANDSHAKE, UnixStream::connect_addr(&addr))
        .await?
        .map_err(|err| {
            io::Error::new(
                err.kind(),
                format!("cannot reach strict live authority: {err}"),
            )
        })?;
    if socket.peer_cred()?.uid() != uid {
        return Err("unexpected action authority UID".into());
    }
    timeout(HANDSHAKE, socket.write_all(&frame)).await??;
    let mut reply = Vec::new();
    socket.take(LIMIT + 1).read_to_end(&mut reply).await?;
    if reply.is_empty() || reply.len() as u64 > LIMIT {
        return Err("incomplete live growth reply; check committed membership".into());
    }
    let message = std::str::from_utf8(&reply[1..])?;
    match reply[0] {
        0 if !message.is_empty() => {
            println!("{message}");
            Ok(())
        }
        1 => Err(message.to_owned().into()),
        _ => Err("unknown live growth result; check committed membership".into()),
    }
}

async fn respond(stream: &mut UnixStream, result: Result<String>) {
    let (status, message) = match result {
        Ok(message) => (0, message),
        Err(error) => (1, format!("live growth refused: {error}")),
    };
    let mut frame = vec![status];
    if message.len() < LIMIT as usize {
        frame.extend_from_slice(message.as_bytes());
    } else {
        frame[0] = 1;
        frame.extend_from_slice(b"live growth reply too large; check committed membership");
    }
    let _ = timeout(HANDSHAKE, stream.write_all(&frame)).await;
}

async fn receive(stream: &mut UnixStream) -> Result<Request> {
    let mut bytes = [0; 16];
    timeout(HANDSHAKE, stream.read_exact(&mut bytes)).await??;
    Request::decode(bytes)
}

pub(super) struct Socket {
    pub(super) listener: UnixListener,
    pub(super) uid: u32,
}

impl Socket {
    pub(super) fn bind(root: &Path) -> Result<Self> {
        let (addr, uid) = repair_status::local_endpoint(root, "grow")?;
        Ok(Self {
            listener: UnixListener::bind_addr(&addr)?,
            uid,
        })
    }
}

pub(in crate::frontend::cluster) async fn serve(coordinator: Option<Coordinator>) -> Result<()> {
    let Some(Coordinator {
        socket,
        state: mut coordinator,
    }) = coordinator
    else {
        return std::future::pending().await;
    };
    loop {
        let (mut stream, _) = socket.listener.accept().await?;
        if !stream.peer_cred().is_ok_and(|p| p.uid() == socket.uid) {
            continue;
        }
        let request = match receive(&mut stream).await {
            Ok(request) => request,
            Err(error) => {
                respond(&mut stream, Err(error)).await;
                continue;
            }
        };
        let result = {
            let growth = coordinator.execute(request, &mut stream);
            tokio::pin!(growth);
            loop {
                tokio::select! {
                    result=&mut growth=>break result?,
                    Ok((mut extra,_))=socket.listener.accept()=>{
                        respond(&mut extra,Err("a live growth operation is already running".into())).await;
                    }
                }
            }
        };
        respond(&mut stream, result).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn request_is_fixed_width_and_rejects_invalid_epoch_or_weight() {
        let request = Request {
            generation: 9876543210,
            weight: 256,
            ports: [1, 2, u16::MAX],
        };
        assert_eq!(Request::decode(request.encode()).unwrap(), request);
        for (generation, weight) in [(0, 4), (1, 0), (1, 257)] {
            assert!(
                Request::decode(
                    Request {
                        generation,
                        weight,
                        ..request
                    }
                    .encode()
                )
                .is_err()
            );
        }
    }
}
