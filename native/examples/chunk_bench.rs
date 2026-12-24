use forge_storage::split;
use std::hint::black_box;
use std::time::Instant;

// Reference values from src/store.mjs, counting the final tail.
const EXPECTED: (usize, u64) = (99, 1_111_276_905_320);
const REPS: usize = 16;

fn check(data: &[u8]) -> (usize, u64) {
    split(black_box(data)).fold((0, 0), |(count, sum), chunk| {
        let len = chunk.len() as u64;
        (count + 1, sum + len * len)
    })
}

fn main() {
    let mut state = 42_u32;
    let mut data = vec![0_u8; 8 * 1024 * 1024];
    for byte in &mut data {
        state = state.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
        *byte = (state >> 24) as u8;
    }

    assert_eq!(check(&data), EXPECTED);
    let mut trials = [0_u128; 5];
    for ns in &mut trials {
        let mut results = [(0, 0); REPS];
        let start = Instant::now();
        for result in &mut results {
            *result = black_box(check(&data));
        }
        *ns = start.elapsed().as_nanos();
        assert_eq!(results, [EXPECTED; REPS]);
    }
    println!(
        "seed=42 bytes={} warmup=1 reps={REPS} chunks={} sum_squared_lengths={} trials_ns={trials:?}",
        data.len(),
        EXPECTED.0,
        EXPECTED.1
    );
}
