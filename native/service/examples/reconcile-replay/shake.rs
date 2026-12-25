//! Fixed SHAKE256 fixture bytes. The FIPS 202 permutation is copied from
//! replica-reads/shake.rs, whose workload-specific entrypoint is private.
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
pub(super) fn shake256(input: &[u8], output: &mut [u8]) {
    assert!(input.len() < RATE);
    let mut block = [0; RATE];
    block[..input.len()].copy_from_slice(input);
    block[input.len()] = 0x1f;
    block[RATE - 1] |= 0x80;
    let mut state = [0; 25];
    for (lane, bytes) in state.iter_mut().zip(block.as_chunks::<8>().0) {
        *lane = u64::from_le_bytes(*bytes);
    }
    for block in output.chunks_mut(RATE) {
        permute(&mut state);
        for (lane, chunk) in state.iter().zip(block.chunks_mut(8)) {
            chunk.copy_from_slice(&lane.to_le_bytes()[..chunk.len()]);
        }
    }
}
