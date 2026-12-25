//! Fixed SHAKE256 corpus for the legacy stagger workload.
use super::{Blob, Result, check};

pub(super) const PAYLOAD_BYTES: usize = 4096;
const RATE: usize = 136;
const ROTATE: [u32; 25] = [
    0, 1, 62, 28, 27, 36, 44, 6, 55, 20, 3, 10, 43, 25, 39, 41, 45, 15, 21, 8, 18, 2, 61, 56, 14,
];
const ROUND: [u64; 24] = [
    0x0000000000000001,
    0x0000000000008082,
    0x800000000000808a,
    0x8000000080008000,
    0x000000000000808b,
    0x0000000080000001,
    0x8000000080008081,
    0x8000000000008009,
    0x000000000000008a,
    0x0000000000000088,
    0x0000000080008009,
    0x000000008000000a,
    0x000000008000808b,
    0x800000000000008b,
    0x8000000000008089,
    0x8000000000008003,
    0x8000000000008002,
    0x8000000000000080,
    0x000000000000800a,
    0x800000008000000a,
    0x8000000080008081,
    0x8000000000008080,
    0x0000000080000001,
    0x8000000080008008,
];

fn permute(state: &mut [u64; 25]) {
    for round in ROUND {
        let columns: [u64; 5] = std::array::from_fn(|x| {
            state[x] ^ state[x + 5] ^ state[x + 10] ^ state[x + 15] ^ state[x + 20]
        });
        let mut moved = [0; 25];
        for y in 0..5 {
            for x in 0..5 {
                let i = x + 5 * y;
                let parity = columns[(x + 4) % 5] ^ columns[(x + 1) % 5].rotate_left(1);
                moved[y + 5 * ((2 * x + 3 * y) % 5)] = (state[i] ^ parity).rotate_left(ROTATE[i]);
            }
        }
        for y in 0..5 {
            for x in 0..5 {
                let row = 5 * y;
                state[row + x] =
                    moved[row + x] ^ (!moved[row + (x + 1) % 5] & moved[row + (x + 2) % 5]);
            }
        }
        state[0] ^= round;
    }
}

// FIPS 202 SHAKE256 absorbs little-endian lanes at a 1088-bit rate.
// Every workload label fits one block. The output may span multiple blocks.
fn shake256(input: &[u8], output: &mut [u8]) {
    assert!(input.len() < RATE);
    let mut block = [0; RATE];
    block[..input.len()].copy_from_slice(input);
    block[input.len()] = 0x1f;
    block[RATE - 1] |= 0x80;
    let mut state = [0; 25];
    for (lane, bytes) in state.iter_mut().zip(block.chunks_exact(8)) {
        *lane = u64::from_le_bytes(bytes.try_into().unwrap());
    }
    for block in output.chunks_mut(RATE) {
        permute(&mut state);
        for (lane, chunk) in state.iter().zip(block.chunks_mut(8)) {
            chunk.copy_from_slice(&lane.to_le_bytes()[..chunk.len()]);
        }
    }
}

pub(super) fn fixture(group: usize, label: &str) -> Result<Blob> {
    check!(
        group < 4 && label.len() < 32,
        "invalid stagger fixture label"
    );
    for salt in 0..128 {
        let mut bytes = vec![0; PAYLOAD_BYTES];
        shake256(
            format!("forge-stagger-v1/{group}/{label}/{salt}").as_bytes(),
            &mut bytes,
        );
        let item = Blob::new(bytes);
        if usize::from(u8::from_str_radix(&item.id.hash[..2], 16)?) % 4 == group {
            return Ok(item);
        }
    }
    Err(format!("fixture could not reach group {group}").into())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn standard_shake256_and_multiblock_workload_vectors() {
        let mut answer = [0; 64];
        shake256(b"", &mut answer);
        let hex: String = answer.iter().map(|byte| format!("{byte:02x}")).collect();
        assert_eq!(
            hex,
            "46b9dd2b0ba88d13233b3feb743eeb243fcd52ea62b81b82b50c27646ed5762fd75dc4ddd8c0f200cb05019d67b592f6fc821c49479ab48640292eacb3b7c4be",
        );
        for (group, label, expected) in [
            (
                0,
                "hot",
                "d0432fa5a1e8174b006ff00617e1868c119a420d066bbcfc28f0c5f3d0f19503",
            ),
            (
                1,
                "hot",
                "61555dbb084280b0b11066737caf4666671c4a86dc8a8b88ad08180b643a1e07",
            ),
            (
                2,
                "hot",
                "92017779cfe7fea80f8abaf15cd2277d35bdc00aae0e10a8ed0f0d938a453d34",
            ),
            (
                3,
                "hot",
                "037271c4e607c72c6f73ba9eb0420b14178bcaddd06dd82bc6ec75ae686c1436",
            ),
            (
                0,
                "write/1",
                "4cbb43ce271e6ac6c4334d4e5a044dac5512864c81fd3b2b9e7331152803a8db",
            ),
            (
                2,
                "write/127",
                "8ae870bdaa2c0be27c4772dd67132ab94d479e1f0ce5dd95fd135fa0fa0d4c63",
            ),
            (
                3,
                "write/428",
                "6b23122aee1c3fca39bac1d531dc968969a890ca200458992d837f64420d4105",
            ),
        ] {
            assert_eq!(fixture(group, label).unwrap().id.hash, expected);
        }
    }
}
