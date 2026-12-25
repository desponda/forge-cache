//! Observe bounded HTTP/2 frame metadata without consuming or rewriting traffic.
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

// The pressure fixture sends fewer than 48 client-initiated streams per connection.
const SLOTS: usize = 48;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct Stream {
    pub headers: u8,
    pub data: usize,
    pub end: bool,
    pub reset: Option<u32>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Flow {
    pub ack: bool,
    pub initial_window: Option<u32>,
    pub open: bool,
    pub streams: [Stream; SLOTS],
}

impl Default for Flow {
    fn default() -> Self {
        Self {
            ack: false,
            initial_window: None,
            open: true,
            streams: [Stream::default(); SLOTS],
        }
    }
}

struct Parse {
    flow: Flow,
    preface: usize,
    header: [u8; 9],
    header_len: usize,
    prefix: [u8; 60],
    used: usize,
}

impl Parse {
    fn new(client: bool) -> Self {
        Self {
            flow: Flow::default(),
            preface: if client { 24 } else { 0 },
            header: [0; 9],
            header_len: 0,
            prefix: [0; 60],
            used: 0,
        }
    }

    fn feed(&mut self, mut bytes: &[u8]) -> bool {
        let skip = self.preface.min(bytes.len());
        self.preface -= skip;
        bytes = &bytes[skip..];
        let mut changed = false;
        while !bytes.is_empty() {
            let take = (self.header.len() - self.header_len).min(bytes.len());
            self.header[self.header_len..self.header_len + take].copy_from_slice(&bytes[..take]);
            self.header_len += take;
            bytes = &bytes[take..];
            if self.header_len != self.header.len() {
                break;
            }
            let len =
                u32::from_be_bytes([0, self.header[0], self.header[1], self.header[2]]) as usize;
            let take = (len - self.used).min(bytes.len());
            let keep = take.min(self.prefix.len().saturating_sub(self.used));
            if keep != 0 {
                self.prefix[self.used..self.used + keep].copy_from_slice(&bytes[..keep]);
            }
            self.used += take;
            bytes = &bytes[take..];
            if self.used == len {
                changed |= self.complete(len);
                self.header_len = 0;
                self.used = 0;
            }
        }
        changed
    }

    fn complete(&mut self, len: usize) -> bool {
        let kind = self.header[3];
        let flags = self.header[4];
        let id = u32::from_be_bytes(self.header[5..].try_into().unwrap()) & 0x7fff_ffff;
        if id == 0 && kind == 4 {
            if flags == 1 && len == 0 {
                self.flow.ack = true;
            } else if flags == 0 {
                assert!(len <= self.prefix.len() && len.is_multiple_of(6));
                for setting in &self.prefix.as_chunks::<6>().0[..len / 6] {
                    if setting[..2] == [0, 4] {
                        self.flow.initial_window =
                            Some(u32::from_be_bytes(setting[2..].try_into().unwrap()));
                    }
                }
            }
            return true;
        }
        if id % 2 == 0 {
            return false;
        }
        let stream = self
            .flow
            .streams
            .get_mut((id / 2) as usize)
            .expect("bounded fixture stream ID");
        match kind {
            0 => stream.data += len,
            1 => stream.headers += 1,
            3 if len == 4 => {
                stream.reset = Some(u32::from_be_bytes(self.prefix[..4].try_into().unwrap()))
            }
            _ => return false,
        }
        if kind <= 1 {
            stream.end |= flags & 1 != 0;
        }
        true
    }
}

struct Direction {
    parse: Parse,
    update: watch::Sender<Flow>,
}

impl Direction {
    fn new(client: bool) -> (Self, watch::Receiver<Flow>) {
        let parse = Parse::new(client);
        let (update, receiver) = watch::channel(parse.flow.clone());
        (Self { parse, update }, receiver)
    }

    fn bytes(&mut self, bytes: &[u8]) {
        if self.parse.feed(bytes) {
            self.update.send_replace(self.parse.flow.clone());
        }
    }

    fn close(&mut self) {
        self.parse.flow.open = false;
        self.update.send_replace(self.parse.flow.clone());
    }
}

pub(super) struct Trace {
    pub sent: watch::Receiver<Flow>,
    pub received: watch::Receiver<Flow>,
}

pub(super) struct Observed {
    socket: TcpStream,
    sent: Direction,
    received: Direction,
}

impl Observed {
    pub(super) fn new(socket: TcpStream, client: bool) -> (Self, Trace) {
        let (sent, tx) = Direction::new(client);
        let (received, rx) = Direction::new(!client);
        (
            Self {
                socket,
                sent,
                received,
            },
            Trace {
                sent: tx,
                received: rx,
            },
        )
    }
}

impl AsyncRead for Observed {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        dst: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let before = dst.filled().len();
        let had_space = dst.remaining() != 0;
        let result = Pin::new(&mut self.socket).poll_read(cx, dst);
        match result {
            Poll::Ready(Ok(())) if dst.filled().len() != before => {
                self.received.bytes(&dst.filled()[before..])
            }
            Poll::Ready(Ok(())) if had_space => self.received.close(),
            Poll::Ready(Err(_)) => self.received.close(),
            _ => {}
        }
        result
    }
}

impl AsyncWrite for Observed {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        let result = Pin::new(&mut self.socket).poll_write(cx, bytes);
        if let Poll::Ready(Ok(written)) = result {
            self.sent.bytes(&bytes[..written]);
        }
        result
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.socket).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.socket).poll_shutdown(cx)
    }
}

impl Drop for Observed {
    fn drop(&mut self) {
        self.received.close();
        self.sent.close();
    }
}

#[test]
fn observer_keeps_wire_credit_data_and_reset_on_their_streams() {
    let wire = [
        &b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n"[..],
        &[0, 0, 6, 4, 0, 0, 0, 0, 0, 0, 4, 0, 0, 0, 0], // initial credit zero
        &[0, 0, 0, 4, 1, 0, 0, 0, 0],                   // SETTINGS ack
        &[0, 0, 1, 1, 4, 0, 0, 0, 1, 6],                // HEADERS without END_STREAM
        &[0, 0, 3, 0, 1, 0, 0, 0, 3, 7, 8, 9],          // DATA with END_STREAM
        &[0, 0, 4, 3, 0, 0, 0, 0, 1, 0, 0, 0, 8],       // CANCEL
    ]
    .concat();
    for width in 1..=wire.len() {
        let mut parse = Parse::new(true);
        for part in wire.chunks(width) {
            parse.feed(part);
        }
        assert!(parse.flow.ack);
        assert_eq!(parse.flow.initial_window, Some(0));
        assert_eq!(
            parse.flow.streams[0],
            Stream {
                headers: 1,
                reset: Some(8),
                ..Default::default()
            }
        );
        assert_eq!(
            parse.flow.streams[1],
            Stream {
                data: 3,
                end: true,
                ..Default::default()
            }
        );
    }
}
