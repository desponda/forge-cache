use crate::{ITEMS, api};
use prost::{
    Message,
    bytes::Buf,
    encoding::{DecodeContext, WireType, decode_key, decode_varint, skip_field},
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

// An empty message costs only two wire bytes. Charge repeated entries before
// Prost allocates them, sharing one budget across merged singular messages.
#[derive(Clone, Copy)]
enum Schema {
    CasBatch,
    BatchRead,
    BatchReply,
    GetAction,
    UpdateAction,
    Result,
    File,
    Symlink,
    Properties,
    Metadata,
}

pub(crate) fn preflight<U: 'static>(wire: &[u8]) -> Result<(), Status> {
    let ty = TypeId::of::<U>();
    let schema = if ty == TypeId::of::<api::GetActionResultRequest>() {
        Schema::GetAction
    } else if ty == TypeId::of::<api::UpdateActionResultRequest>() {
        Schema::UpdateAction
    } else if ty == TypeId::of::<api::ActionResult>() {
        Schema::Result
    } else if ty == TypeId::of::<api::BatchReadBlobsRequest>() {
        Schema::BatchRead
    } else if [
        TypeId::of::<api::FindMissingBlobsRequest>(),
        TypeId::of::<api::FindMissingBlobsResponse>(),
        TypeId::of::<api::BatchUpdateBlobsRequest>(),
    ]
    .contains(&ty)
    {
        Schema::CasBatch
    } else if ty == TypeId::of::<api::BatchReadBlobsResponse>()
        || ty == TypeId::of::<api::BatchUpdateBlobsResponse>()
    {
        Schema::BatchReply
    } else {
        return Ok(());
    };
    let mut remaining = ITEMS;
    scan(schema, wire, &mut remaining)
}

fn charge(remaining: &mut usize) -> Result<(), Status> {
    *remaining = remaining
        .checked_sub(1)
        .ok_or_else(|| Status::resource_exhausted("too many entries"))?;
    Ok(())
}

// Keep packed enum parsing out of the loop over ordinary digest entries.
#[inline(never)]
fn charge_packed(mut packed: &[u8], remaining: &mut usize) -> Result<(), Status> {
    while !packed.is_empty() {
        decode_varint(&mut packed).map_err(|_| Status::internal("invalid protobuf frame"))?;
        charge(remaining)?;
    }
    Ok(())
}

// Only descend through known REAPI message fields. The schema below is acyclic.
fn scan(schema: Schema, mut wire: &[u8], remaining: &mut usize) -> Result<(), Status> {
    let malformed = |_: prost::DecodeError| Status::internal("invalid protobuf frame");
    // BatchReadBlobs has one top-level enum list. Packed and unpacked values
    // can interleave, and neither should reduce the allowed digest count.
    let mut compressors = ITEMS;
    while !wire.is_empty() {
        let (tag, kind) = decode_key(&mut wire).map_err(malformed)?;
        if kind != WireType::LengthDelimited {
            if matches!(
                (schema, tag, kind),
                (Schema::BatchRead, 3, WireType::Varint)
            ) {
                charge(&mut compressors)?;
            }
            skip_field(kind, tag, &mut wire, DecodeContext::default()).map_err(malformed)?;
            continue;
        }
        let len = prost::decode_length_delimiter(&mut wire).map_err(malformed)?;
        let (value, rest) = wire
            .split_at_checked(len)
            .ok_or_else(|| Status::internal("truncated protobuf field"))?;
        wire = rest;
        let (repeated, child) = match (schema, tag) {
            (Schema::BatchRead, 3) => {
                charge_packed(value, &mut compressors)?;
                continue;
            }
            (Schema::BatchReply, 1)
            | (Schema::BatchRead, 2)
            | (Schema::CasBatch, 2)
            | (Schema::GetAction, 5)
            | (Schema::Result, 3)
            | (Schema::Properties, 1)
            | (Schema::Metadata, 11) => (true, None),
            (Schema::UpdateAction, 3) => (false, Some(Schema::Result)),
            (Schema::Result, 2) => (true, Some(Schema::File)),
            (Schema::Result, 10..=12) => (true, Some(Schema::Symlink)),
            (Schema::Result, 9) => (false, Some(Schema::Metadata)),
            (Schema::File, 7) | (Schema::Symlink, 4) => (false, Some(Schema::Properties)),
            _ => continue,
        };
        if repeated {
            charge(remaining)?;
        }
        if let Some(child) = child {
            scan(child, value, remaining)?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tonic::Code;

    #[test]
    fn owner_replies_obey_the_same_item_limit_before_allocation() {
        let mut wire = [0x0a, 0].repeat(ITEMS);
        preflight::<api::BatchReadBlobsResponse>(&wire).unwrap();
        wire.extend([0x0a, 0]);
        for result in [
            preflight::<api::BatchReadBlobsResponse>(&wire),
            preflight::<api::BatchUpdateBlobsResponse>(&wire),
            preflight::<api::FindMissingBlobsResponse>(&[0x12, 0].repeat(ITEMS + 1)),
        ] {
            assert_eq!(result.unwrap_err().code(), Code::ResourceExhausted);
        }
    }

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

    // All tags used by these fixtures fit in a one-byte protobuf field key.
    fn field(tag: u8, value: &[u8]) -> Vec<u8> {
        let mut bytes = vec![tag << 3 | 2];
        prost::encode_length_delimiter(value.len(), &mut bytes).unwrap();
        bytes.extend_from_slice(value);
        bytes
    }

    #[test]
    fn compressors_share_a_limit_across_encodings_separate_from_digests() {
        let check = preflight::<api::BatchReadBlobsRequest>;
        let mut wire = field(2, &[]).repeat(ITEMS);
        wire.extend(field(3, &vec![0; ITEMS - 3]));
        wire.extend([0x18, 0x80, 1]); // Unpacked unknown enum value 128.
        wire.extend(field(3, &[]));
        wire.extend(field(3, &[1, 0xac, 2]));
        wire.extend(field(7, &vec![0; ITEMS + 1])); // Unknown field.
        check(&wire).unwrap();
        let decoded = api::BatchReadBlobsRequest::decode(wire.as_slice()).unwrap();
        assert_eq!(decoded.digests.len(), ITEMS);
        assert_eq!(&decoded.acceptable_compressors[ITEMS - 3..], &[128, 1, 300]);
        for extra in [field(3, &[0]), vec![0x18, 0]] {
            let mut over = wire.clone();
            over.extend(extra);
            assert_eq!(check(&over).unwrap_err().code(), Code::ResourceExhausted);
        }
    }

    #[test]
    fn malformed_compressor_varints_cannot_cross_field_boundaries() {
        for wire in [
            vec![0x18, 0x80],
            vec![0x1a, 1, 0x80, 0x18, 0],
            field(3, &[0xff; 10]),
        ] {
            let result = preflight::<api::BatchReadBlobsRequest>(&wire);
            assert_eq!(result.unwrap_err().code(), Code::Internal);
        }
    }

    #[test]
    fn inline_paths_have_a_separate_request_limit() {
        let mut wire = field(5, b"x").repeat(ITEMS);
        wire.extend(field(7, &wire));
        preflight::<api::GetActionResultRequest>(&wire).unwrap();
        wire.extend(field(5, b""));
        assert_eq!(
            preflight::<api::GetActionResultRequest>(&wire)
                .unwrap_err()
                .code(),
            Code::ResourceExhausted
        );
    }

    #[test]
    fn merged_action_results_share_one_nested_budget() {
        // OutputDirectory entries leave room for an output and one property.
        let prefix = field(3, &field(3, &[]).repeat(ITEMS - 2));
        for (output, properties) in [(2, 7), (10, 4), (11, 4), (12, 4)] {
            let property = field(properties, &field(1, &[]));
            let mut wire = prefix.clone();
            wire.extend(field(3, &field(output, &property)));
            preflight::<api::UpdateActionResultRequest>(&wire).unwrap();
            // Execution metadata is singular, but its auxiliary_metadata is repeated.
            wire.extend(field(3, &field(9, &field(11, &[]))));
            assert_eq!(
                preflight::<api::UpdateActionResultRequest>(&wire)
                    .unwrap_err()
                    .code(),
                Code::ResourceExhausted
            );
        }
    }

    #[test]
    fn opaque_output_bytes_are_not_protobuf_submessages() {
        let raw = field(2, &[]).repeat(ITEMS + 1);
        let mut result = field(5, &raw);
        result.extend(field(2, &field(5, &raw)));
        result.extend(field(9, &field(11, &field(2, &raw))));
        result.extend(field(15, &raw));
        let wire = field(3, &result);
        preflight::<api::UpdateActionResultRequest>(&wire).unwrap();
        api::UpdateActionResultRequest::decode(wire.as_slice()).unwrap();
    }
}
