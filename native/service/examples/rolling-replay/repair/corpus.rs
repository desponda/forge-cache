use super::{Blob, WRITE_BYTES};

// Same FIPS 202 fixture primitive as replica-reads/shake.rs. Keep the
// legacy one-block labels and regenerate the bounded output on demand.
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

pub(super) fn fixture(label: &str) -> Blob {
    let mut bytes = vec![0; WRITE_BYTES];
    shake256(
        format!("forge-repair-load-v1/{label}").as_bytes(),
        &mut bytes,
    );
    Blob::new(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn original_repair_fixture_digests() {
        for (label, expected) in [
            (
                "file",
                "4d349f6870e1c548dc9e45ed53ac29d47d2163422cfcb7b700437edb8b847845",
            ),
            (
                "stdout",
                "d7b6ed8a11f1d3c5688441c8cd564d58f89d18d3b245005fa9a1059f8e16a27d",
            ),
            (
                "write/0/0",
                "4b4984ae9b40d36de28b91f840875679221917dd7f991358c491ef35c5984e1e",
            ),
            (
                "write/1/479",
                "d71fd43e095610baed155409297e782c4420a1864829397227dc875d58bcb8b6",
            ),
        ] {
            let blob = fixture(label);
            assert_eq!(blob.id.size_bytes, 8192);
            assert_eq!(blob.id.hash, expected);
        }
    }
}
