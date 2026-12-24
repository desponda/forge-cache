use crate::{ITEMS, api};
use prost::{
    Message,
    bytes::Buf,
    encoding::{DecodeContext, WireType, decode_key, skip_field},
};
use std::any::TypeId;
use tonic::{
    Status,
    codec::{Codec, DecodeBuf, Decoder},
};
use tonic_prost::{ProstCodec, ProstDecoder, ProstEncoder};

#[derive(Default)]
pub(crate) struct BatchCodec<T, U>(ProstCodec<T, U>);

pub(crate) struct BatchDecoder<U>(ProstDecoder<U>);

impl<T, U> Codec for BatchCodec<T, U>
where
    T: Message + 'static,
    U: Message + Default + 'static,
{
    type Encode = T;
    type Decode = U;
    type Encoder = ProstEncoder<T>;
    type Decoder = BatchDecoder<U>;

    fn encoder(&mut self) -> Self::Encoder {
        self.0.encoder()
    }

    fn decoder(&mut self) -> Self::Decoder {
        BatchDecoder(self.0.decoder())
    }
}

impl<U: Message + Default + 'static> Decoder for BatchDecoder<U> {
    type Item = U;
    type Error = Status;

    fn decode(&mut self, src: &mut DecodeBuf<'_>) -> Result<Option<U>, Status> {
        // Tonic's DecodeBuf currently wraps one contiguous, length-limited BytesMut.
        if src.chunk().len() != src.remaining() {
            return Err(Status::internal("fragmented protobuf frame"));
        }
        preflight::<U>(src.chunk())?;
        self.0.decode(src)
    }
}

// Two bytes can encode an empty repeated message. Limit top-level entries
// before Prost expands them into a vector. Other RPCs have unrelated schemas.
fn preflight<U: 'static>(mut wire: &[u8]) -> Result<(), Status> {
    if ![
        TypeId::of::<api::FindMissingBlobsRequest>(),
        TypeId::of::<api::BatchReadBlobsRequest>(),
        TypeId::of::<api::BatchUpdateBlobsRequest>(),
    ]
    .contains(&TypeId::of::<U>())
    {
        return Ok(());
    }
    let malformed = |_: prost::DecodeError| Status::internal("invalid protobuf frame");
    let mut count = 0;
    while !wire.is_empty() {
        let (tag, kind) = decode_key(&mut wire).map_err(malformed)?;
        skip_field(kind, tag, &mut wire, DecodeContext::default()).map_err(malformed)?;
        if tag == 2 && kind == WireType::LengthDelimited {
            count += 1;
            if count > ITEMS {
                return Err(Status::resource_exhausted("too many entries"));
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tonic::Code;

    #[test]
    fn empty_entries_count_against_each_cas_limit() {
        let mut wire = [0x12, 0].repeat(ITEMS);
        preflight::<api::BatchReadBlobsRequest>(&wire).unwrap();
        wire.extend([0x12, 0]);
        for result in [
            preflight::<api::FindMissingBlobsRequest>(&wire),
            preflight::<api::BatchReadBlobsRequest>(&wire),
            preflight::<api::BatchUpdateBlobsRequest>(&wire),
        ] {
            assert_eq!(result.unwrap_err().code(), Code::ResourceExhausted);
        }
        preflight::<api::GetCapabilitiesRequest>(&wire).unwrap();
    }

    #[test]
    fn unknown_fields_groups_and_nested_bytes_do_not_count() {
        let message = api::BatchUpdateBlobsRequest {
            requests: vec![api::batch_update_blobs_request::Request {
                data: [0x12, 0].repeat(ITEMS + 1),
                ..Default::default()
            }],
            ..Default::default()
        };
        let mut wire = message.encode_to_vec();
        // Unknown field 7, including a group containing field 2.
        wire.extend([0x38, 1, 0x3a, 2, 0x12, 0, 0x3b, 0x12, 0, 0x3c]);
        preflight::<api::BatchUpdateBlobsRequest>(&wire).unwrap();
        assert_eq!(
            api::BatchUpdateBlobsRequest::decode(wire.as_slice()).unwrap(),
            message
        );
    }

    #[test]
    fn malformed_keys_lengths_and_groups_fail_closed() {
        for wire in [&[0u8][..], &[0x80], &[0x12, 2, 0], &[0x3b, 0x4c]] {
            let result = preflight::<api::BatchReadBlobsRequest>(wire);
            assert_eq!(result.unwrap_err().code(), Code::Internal);
        }
    }
}
