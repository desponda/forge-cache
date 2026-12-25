//! Observe selected server HTTP/2 frames without decoding their header blocks.
//! Hyper owns framing, connection state, decoding and flow control.
use std::{
    io,
    pin::Pin,
    task::{Context, Poll},
};
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    net::TcpStream,
    sync::watch,
};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct Observation {
    pub(super) settings: bool,
    pub(super) upload_credit: usize,
    pub(super) upload_headers: bool,
    pub(super) upload_reset: bool,
    pub(super) goaway: Option<(u32, u32)>,
}

pub(super) struct Observed {
    socket: TcpStream,
    parser: Frames,
    observed: watch::Sender<Observation>,
}

impl Observed {
    pub(super) fn new(socket: TcpStream) -> (Self, watch::Receiver<Observation>) {
        let (observed, rx) = watch::channel(Observation::default());
        (
            Self {
                socket,
                observed,
                parser: Frames::default(),
            },
            rx,
        )
    }
}

impl AsyncRead for Observed {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let before = buf.filled().len();
        let result = Pin::new(&mut self.socket).poll_read(cx, buf);
        if matches!(result, Poll::Ready(Ok(()))) {
            self.parser.feed(&buf.filled()[before..]);
            let next = self.parser.observation;
            self.observed.send_if_modified(|prev| {
                if *prev == next {
                    return false;
                }
                *prev = next;
                true
            });
        }
        result
    }
}

impl AsyncWrite for Observed {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.socket).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.socket).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.socket).poll_shutdown(cx)
    }
}

#[derive(Default)]
struct Frames {
    header: [u8; 9],
    header_used: usize,
    prefix: [u8; 8],
    payload_used: usize,
    observation: Observation,
}

impl Frames {
    fn feed(&mut self, mut bytes: &[u8]) {
        while !bytes.is_empty() {
            let header_count = bytes.len().min(self.header.len() - self.header_used);
            self.header[self.header_used..self.header_used + header_count]
                .copy_from_slice(&bytes[..header_count]);
            self.header_used += header_count;
            bytes = &bytes[header_count..];
            if self.header_used != self.header.len() {
                return;
            }
            let length =
                u32::from_be_bytes([0, self.header[0], self.header[1], self.header[2]]) as usize;
            let count = bytes.len().min(length - self.payload_used);
            let keep = count.min(self.prefix.len().saturating_sub(self.payload_used));
            if keep != 0 {
                self.prefix[self.payload_used..self.payload_used + keep]
                    .copy_from_slice(&bytes[..keep]);
            }
            self.payload_used += count;
            bytes = &bytes[count..];
            if self.payload_used == length {
                self.finish(length);
                self.header_used = 0;
                self.payload_used = 0;
            }
        }
    }

    fn finish(&mut self, length: usize) {
        let stream = u32::from_be_bytes(self.header[5..].try_into().unwrap()) & 0x7fff_ffff;
        let word = u32::from_be_bytes(self.prefix[..4].try_into().unwrap());
        match (self.header[3], stream, length) {
            (1, 1, _) => self.observation.upload_headers = true,
            (3, 1, 4) => self.observation.upload_reset = true,
            (4, 0, _) if self.header[4] & 1 == 0 => self.observation.settings = true,
            (7, 0, 8..) if self.observation.goaway.is_none() => {
                let error = u32::from_be_bytes(self.prefix[4..].try_into().unwrap());
                self.observation.goaway = Some((word & 0x7fff_ffff, error));
            }
            (8, 1, 4) => {
                self.observation.upload_credit = self
                    .observation
                    .upload_credit
                    .saturating_add((word & 0x7fff_ffff) as usize);
            }
            _ => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn observes_fragmented_frames_without_counting_connection_credit() {
        let frames = [
            0, 0, 0, 4, 0, 0, 0, 0, 0, // SETTINGS
            0, 0, 4, 8, 0, 0, 0, 0, 0, 0, 2, 0, 0, // connection WINDOW_UPDATE
            0, 0, 4, 8, 0, 0, 0, 0, 1, 0, 1, 0, 0, // stream WINDOW_UPDATE
            0, 0, 8, 7, 0, 0, 0, 0, 0, 127, 255, 255, 255, 0, 0, 0, 0, // GOAWAY
        ];
        for size in 1..=frames.len() {
            let mut parser = Frames::default();
            for chunk in frames.chunks(size) {
                parser.feed(chunk);
            }
            assert_eq!(
                parser.observation,
                Observation {
                    settings: true,
                    upload_credit: 65536,
                    goaway: Some((0x7fff_ffff, 0)),
                    ..Observation::default()
                }
            );
        }
    }
}
