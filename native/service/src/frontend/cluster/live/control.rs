//! One framed operation on a same-UID local abstract socket. Growth and
//! replacement resume keep the request write half open during copying.
use super::{Coordinator, Ports, Result, layout, repair_status};
use std::{future::Future, io, path::Path, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{UnixListener, UnixStream},
    time::timeout,
};

mod replacement;
pub(crate) use replacement::replace_live;
pub(super) use replacement::{Change, Operation};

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
    let message = exchange(dir, &frame, Kind::Growth, false, None).await?;
    println!("{message}");
    Ok(())
}

#[derive(Clone, Copy)]
enum Kind {
    Growth,
    Replacement,
}

impl Kind {
    fn name(self) -> &'static str {
        match self {
            Self::Growth => "live growth",
            Self::Replacement => "live replacement",
        }
    }
}

async fn exchange(
    dir: &str,
    frame: &[u8],
    kind: Kind,
    finish_request: bool,
    deadline: Option<Duration>,
) -> Result<String> {
    let (addr, uid) = repair_status::local_endpoint(Path::new(dir), "grow")?;
    let mut socket = timeout(HANDSHAKE, UnixStream::connect_addr(&addr))
        .await?
        .map_err(|err| io::Error::new(err.kind(), format!("cannot reach live authority: {err}")))?;
    if socket.peer_cred()?.uid() != uid {
        return Err("unexpected action authority UID".into());
    }
    // A short replacement command uses write EOF to mark the exact end of
    // its frame. Copying commands leave the write half open for cancellation.
    timeout(HANDSHAKE, async {
        socket.write_all(frame).await?;
        if finish_request {
            socket.shutdown().await?;
        }
        Ok::<(), io::Error>(())
    })
    .await??;
    let mut reply = Vec::new();
    let mut reader = socket.take(LIMIT + 1);
    let read = reader.read_to_end(&mut reply);
    if let Some(deadline) = deadline {
        timeout(deadline, read)
            .await
            .map_err(|_| "live replacement reply timed out; retry with the same attempt")??;
    } else {
        read.await?;
    }
    reply_message(&reply, kind)
}

fn reply_message(reply: &[u8], kind: Kind) -> Result<String> {
    if reply.is_empty() || reply.len() as u64 > LIMIT {
        return Err(format!(
            "incomplete {} reply; check committed membership",
            kind.name()
        )
        .into());
    }
    let message = std::str::from_utf8(&reply[1..])?;
    match reply[0] {
        0 if !message.is_empty() => Ok(message.to_owned()),
        1 => Err(message.to_owned().into()),
        _ => Err(format!("unknown {} result; check committed membership", kind.name()).into()),
    }
}

async fn respond(stream: &mut UnixStream, kind: Kind, result: Result<String>) {
    let name = kind.name();
    let (status, message) = match result {
        Ok(message) => (0, message),
        Err(error) => (1, format!("{name} refused: {error}")),
    };
    let mut frame = vec![status];
    if message.len() < LIMIT as usize {
        frame.extend_from_slice(message.as_bytes());
    } else {
        frame[0] = 1;
        frame.extend_from_slice(
            format!("{name} reply too large; check committed membership").as_bytes(),
        );
    }
    let _ = timeout(HANDSHAKE, stream.write_all(&frame)).await;
}

#[derive(Debug, PartialEq, Eq)]
enum Incoming {
    Grow(Request),
    Replace(Change),
}

async fn receive(stream: &mut UnixStream, kind: &mut Kind) -> Result<Incoming> {
    timeout(HANDSHAKE, async {
        let mut prefix = [0; 16];
        stream.read_exact(&mut prefix).await?;
        if prefix[..8] != [0; 8] {
            return Ok(Incoming::Grow(Request::decode(prefix)?));
        }
        *kind = Kind::Replacement;
        if prefix != replacement::PREFIX {
            return Err("nonzero replacement prefix reservation".into());
        }
        let mut frame = [0; replacement::FRAME];
        stream.read_exact(&mut frame[prefix.len()..]).await?;
        let change = Change::decode(&frame)?;
        let mut extra = [0];
        if change.operation == Operation::Resume {
            // Resume needs a live writer so the coordinator can observe EOF
            // during copying. Any bytes already queued beyond the frame are
            // invalid. The coordinator handles subsequent EOF or extra input.
            match stream.try_read(&mut extra) {
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => (),
                Err(error) => return Err(error.into()),
                Ok(0) => return Err("replacement resume client disconnected".into()),
                Ok(_) => return Err("extra bytes after replacement request".into()),
            }
        } else if stream.read(&mut extra).await? != 0 {
            return Err("extra bytes after replacement request".into());
        }
        Ok(Incoming::Replace(change))
    })
    .await?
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

    fn authorized(&self, stream: &UnixStream) -> bool {
        stream.peer_cred().is_ok_and(|peer| peer.uid() == self.uid)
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
        if !socket.authorized(&stream) {
            continue;
        }
        let mut kind = Kind::Growth;
        let request = match receive(&mut stream, &mut kind).await {
            Ok(request) => request,
            Err(error) => {
                respond(&mut stream, kind, Err(error)).await;
                continue;
            }
        };
        let result = while_busy(&socket, kind, async {
            match request {
                Incoming::Grow(request) => coordinator.execute(request, &mut stream).await,
                Incoming::Replace(change) => coordinator.replace(change, &mut stream).await,
            }
        })
        .await?;
        respond(&mut stream, kind, result).await;
    }
}

async fn while_busy(
    socket: &Socket,
    kind: Kind,
    operation: impl Future<Output = Result<Result<String>>>,
) -> Result<Result<String>> {
    tokio::pin!(operation);
    loop {
        let (mut extra, _) = tokio::select! {
            biased;
            result = &mut operation => return result,
            next = socket.listener.accept() => next?,
        };
        if socket.authorized(&extra) {
            let busy = Err(format!("a {} operation is already running", kind.name()).into());
            // Bound the refusal without parking the active operation behind
            // another client's socket or accumulating response tasks.
            tokio::select! {
                biased;
                result = &mut operation => return result,
                () = respond(&mut extra, kind, busy) => (),
            }
        }
    }
}

#[cfg(test)]
mod tests;
