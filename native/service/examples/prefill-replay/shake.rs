//! SHAKE256 for the historical synthetic corpus. Labels fit in one rate block.
use super::OBJECT_BYTES;

const RATE: usize = 136;
const ROUND: [u64; 24] = [
    0x1,
    0x8082,
    0x8000_0000_0000_808a,
    0x8000_0000_8000_8000,
    0x808b,
    0x8000_0001,
    0x8000_0000_8000_8081,
    0x8000_0000_0000_8009,
    0x8a,
    0x88,
    0x8000_8009,
    0x8000_000a,
    0x8000_808b,
    0x8000_0000_0000_008b,
    0x8000_0000_0000_8089,
    0x8000_0000_0000_8003,
    0x8000_0000_0000_8002,
    0x8000_0000_0000_0080,
    0x800a,
    0x8000_0000_8000_000a,
    0x8000_0000_8000_8081,
    0x8000_0000_0000_8080,
    0x8000_0001,
    0x8000_0000_8000_8008,
];
const ROTATE: [u32; 25] = [
    0, 1, 62, 28, 27, 36, 44, 6, 55, 20, 3, 10, 43, 25, 39, 41, 45, 15, 21, 8, 18, 2, 61, 56, 14,
];

fn permute(state: &mut [u64; 25]) {
    for rc in ROUND {
        let parity: [u64; 5] = std::array::from_fn(|x| {
            state[x] ^ state[x + 5] ^ state[x + 10] ^ state[x + 15] ^ state[x + 20]
        });
        let mut rotated = [0; 25];
        for (index, word) in state.iter().enumerate() {
            let (x, y) = (index % 5, index / 5);
            let delta = parity[(x + 4) % 5] ^ parity[(x + 1) % 5].rotate_left(1);
            rotated[y + 5 * ((2 * x + 3 * y) % 5)] = (word ^ delta).rotate_left(ROTATE[index]);
        }
        for (row, source) in state
            .as_chunks_mut::<5>()
            .0
            .iter_mut()
            .zip(rotated.as_chunks::<5>().0)
        {
            for (x, word) in row.iter_mut().enumerate() {
                *word = source[x] ^ (!source[(x + 1) % 5] & source[(x + 2) % 5]);
            }
        }
        state[0] ^= rc;
    }
}

pub(super) fn digest(label: &[u8]) -> Vec<u8> {
    assert!(label.len() < RATE);
    let mut block = [0; RATE];
    block[..label.len()].copy_from_slice(label);
    block[label.len()] = 0x1f;
    block[RATE - 1] |= 0x80;
    let mut state = [0; 25];
    for (lane, bytes) in state.iter_mut().zip(block.as_chunks::<8>().0) {
        *lane = u64::from_le_bytes(*bytes);
    }
    let mut result = vec![0; OBJECT_BYTES];
    for chunk in result.chunks_mut(RATE) {
        permute(&mut state);
        for (lane, dest) in state.iter().zip(chunk.chunks_mut(8)) {
            dest.copy_from_slice(&lane.to_le_bytes()[..dest.len()]);
        }
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn historical_label_matches_independent_xof_vector() {
        let bytes = digest(b"forge-prefill-impact-v1/0");
        assert_eq!(bytes.len(), 65_536);
        assert_eq!(bytes[..8], [24, 254, 74, 220, 240, 116, 143, 243]);
        assert_eq!(bytes[132..140], [174, 7, 217, 233, 102, 40, 133, 152]);
        assert_eq!(bytes[65_528..], [28, 72, 139, 65, 188, 0, 84, 144]);
    }
}
