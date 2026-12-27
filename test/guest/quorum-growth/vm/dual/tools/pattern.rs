//! Deterministic fixture bytes shared by the host writer and the Linux client.

pub fn mix(word: u64) -> u64 {
    let word = (word ^ (word >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
    let word = (word ^ (word >> 27)).wrapping_mul(0x94d049bb133111eb);
    word ^ (word >> 31)
}

pub fn fill(seed: u64, mut offset: usize, mut output: &mut [u8]) {
    while !output.is_empty() {
        let base = offset % 8;
        let count = output.len().min(8 - base);
        let word = mix(((offset / 8) as u64).wrapping_add(seed << 32)).to_le_bytes();
        output[..count].copy_from_slice(&word[base..base + count]);
        offset += count;
        output = &mut output[count..];
    }
}
