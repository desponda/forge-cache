//! Count selected HTTP/2 frames at the socket, independently of Hyper callbacks.

pub(super) const SLOTS: usize = 8;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct Stream {
    pub data_bytes: usize,
    pub data_frames: usize,
    pub headers: usize,
    pub end: bool,
    pub reset: Option<u32>,
    pub window_updates: usize,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct Side {
    pub settings_ack: bool,
    pub streams: [Stream; SLOTS],
}

#[derive(Default)]
pub(super) struct Frames {
    pub side: Side,
    preface: usize,
    header: [u8; 9],
    header_used: usize,
    prefix: [u8; 4],
    payload_used: usize,
}

impl Frames {
    pub(super) fn outbound() -> Self {
        // The client connection preface precedes the first frame on this side.
        Self {
            preface: 24,
            ..Self::default()
        }
    }

    pub(super) fn feed(&mut self, mut data: &[u8]) {
        let preface = self.preface.min(data.len());
        self.preface -= preface;
        data = &data[preface..];
        while !data.is_empty() {
            let count = data.len().min(self.header.len() - self.header_used);
            self.header[self.header_used..self.header_used + count].copy_from_slice(&data[..count]);
            self.header_used += count;
            data = &data[count..];
            if self.header_used < self.header.len() {
                return;
            }
            let length =
                u32::from_be_bytes([0, self.header[0], self.header[1], self.header[2]]) as usize;
            let count = data.len().min(length - self.payload_used);
            let keep = count.min(self.prefix.len().saturating_sub(self.payload_used));
            if keep != 0 {
                self.prefix[self.payload_used..self.payload_used + keep]
                    .copy_from_slice(&data[..keep]);
            }
            self.payload_used += count;
            data = &data[count..];
            if self.payload_used == length {
                self.complete(length);
                self.header_used = 0;
                self.payload_used = 0;
            }
        }
    }

    fn complete(&mut self, length: usize) {
        let kind = self.header[3];
        let flags = self.header[4];
        let id = u32::from_be_bytes(self.header[5..].try_into().unwrap()) & 0x7fff_ffff;
        if id == 0 && kind == 4 && flags == 1 && length == 0 {
            self.side.settings_ack = true;
        }
        // Client-initiated streams are odd. Only the first eight are part
        // of a pressure wave. Probe retries need no per-stream state.
        if id % 2 != 1 {
            return;
        }
        let Some(stream) = self.side.streams.get_mut((id / 2) as usize) else {
            return;
        };
        match kind {
            0 => {
                stream.data_bytes = stream.data_bytes.saturating_add(length);
                stream.data_frames = stream.data_frames.saturating_add(1);
                stream.end |= flags & 1 != 0;
            }
            1 => {
                stream.headers = stream.headers.saturating_add(1);
                stream.end |= flags & 1 != 0;
            }
            3 if length == 4 => stream.reset = Some(u32::from_be_bytes(self.prefix)),
            8 if length == 4 => stream.window_updates = stream.window_updates.saturating_add(1),
            _ => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fragmented_frames_track_only_their_direction_and_stream() {
        let preface = *b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";
        let frames = [
            0, 0, 0, 4, 1, 0, 0, 0, 0, // SETTINGS ACK
            0, 0, 3, 0, 0, 0, 0, 0, 1, 4, 5, 6, // DATA on stream 1
            0, 0, 0, 1, 1, 0, 0, 0, 3, // terminal HEADERS on stream 3
            0, 0, 4, 3, 0, 0, 0, 0, 1, 0, 0, 0, 8, // RST_STREAM CANCEL
            0, 0, 4, 8, 0, 0, 0, 0, 0, 0, 0, 4, 0, // connection credit
            0, 0, 4, 8, 0, 0, 0, 0, 3, 0, 0, 4, 0, // stream 3 credit
            0, 0, 3, 0, 0, 0, 0, 0, 17, 7, 8, 9, // outside observed wave
        ];
        let bytes = [&preface[..], &frames].concat();
        let mut expected = Side {
            settings_ack: true,
            ..Side::default()
        };
        expected.streams[0] = Stream {
            data_bytes: 3,
            data_frames: 1,
            reset: Some(8),
            ..Stream::default()
        };
        expected.streams[1] = Stream {
            headers: 1,
            end: true,
            window_updates: 1,
            ..Stream::default()
        };
        for size in 1..=bytes.len() {
            let mut parser = Frames::outbound();
            for chunk in bytes.chunks(size) {
                parser.feed(chunk);
            }
            assert_eq!(parser.side, expected);
        }
    }
}
