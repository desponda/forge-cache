//! Check register frames before Prost allocates their digest messages.
use super::register::FRAME_ITEMS;
use crate::{api::RegisterChunkMappingRequest, batch_codec};
use prost::{
    Message,
    bytes::Buf as _,
    encoding::{DecodeContext, WireType, decode_key, skip_field},
};
use std::any::TypeId;
use tonic::{
    Status,
    codec::{Codec, DecodeBuf, Decoder},
};

const FRAME_BYTES: usize = 16 << 10;

// All other methods use the unchanged batch codec. The shared CAS service
// still imposes tonic's outer message limit on raw HTTP/2 receive buffering.
#[derive(Default)]
pub(crate) struct BatchCodec<T, U>(batch_codec::BatchCodec<T, U>);

pub(crate) struct Checked<U>(batch_codec::BatchDecoder<U>);

impl<T, U> Codec for BatchCodec<T, U>
where
    T: Message + 'static,
    U: Message + Default + 'static,
{
    type Encode = T;
    type Decode = U;
    type Encoder = <batch_codec::BatchCodec<T, U> as Codec>::Encoder;
    type Decoder = Checked<U>;

    fn encoder(&mut self) -> Self::Encoder {
        self.0.encoder()
    }

    fn decoder(&mut self) -> Self::Decoder {
        Checked(self.0.decoder())
    }
}

impl<U: Message + Default + 'static> Decoder for Checked<U> {
    type Item = U;
    type Error = Status;

    fn decode(&mut self, src: &mut DecodeBuf<'_>) -> Result<Option<U>, Status> {
        if TypeId::of::<U>() == TypeId::of::<RegisterChunkMappingRequest>() {
            if src.chunk().len() != src.remaining() {
                return Err(Status::internal("fragmented protobuf frame"));
            }
            check(src.chunk())?;
        }
        self.0.decode(src)
    }
}

fn check(mut wire: &[u8]) -> Result<(), Status> {
    if wire.len() > FRAME_BYTES {
        return Err(Status::resource_exhausted("mapping frame exceeds 16 KiB"));
    }
    let malformed = |_: prost::DecodeError| Status::internal("invalid protobuf frame");
    let mut remaining = FRAME_ITEMS;
    while !wire.is_empty() {
        let (tag, kind) = decode_key(&mut wire).map_err(malformed)?;
        if tag == 3 && kind == WireType::LengthDelimited {
            remaining = remaining
                .checked_sub(1)
                .ok_or_else(|| Status::resource_exhausted("mapping frame digest limit exceeded"))?;
        }
        skip_field(kind, tag, &mut wire, DecodeContext::default()).map_err(malformed)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tonic::Code;

    #[test]
    fn wire_limits_include_empty_entries_and_ignore_other_fields() {
        let mut wire = [0x1a, 0].repeat(FRAME_ITEMS);
        // A later header is opaque here, even if its bytes resemble digest tags.
        wire.extend([0x12, 2, 0x1a, 0]);
        check(&wire).unwrap();
        wire.extend([0x1a, 0]);
        assert_eq!(check(&wire).unwrap_err().code(), Code::ResourceExhausted);

        // 16 KiB exactly is valid, including tag and length delimiter.
        let mut wire = vec![0x3a];
        prost::encode_length_delimiter(FRAME_BYTES - 3, &mut wire).unwrap();
        wire.resize(FRAME_BYTES, 0);
        check(&wire).unwrap();
        wire.push(0);
        assert_eq!(check(&wire).unwrap_err().code(), Code::ResourceExhausted);
    }

    #[test]
    fn wire_truncation_fails_before_decode() {
        assert_eq!(check(&[0x1a, 3, 0]).unwrap_err().code(), Code::Internal);
    }
}
