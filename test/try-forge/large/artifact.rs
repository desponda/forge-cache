// Deterministic, non-sparse fixture emitted with a single 64 KiB buffer.
use std::{
    env,
    fs::OpenOptions,
    io::{self, Write},
    path::Path,
};

const FRAME: usize = 64 * 1024;
const SIZE: usize = 128 * 1024 * 1024;
const SEED: u64 = 0x3a9c_1431_fd35_21eb;
const COMPANION: &[u8] = b"forge-large-cache-companion-v1\n";

fn output(path: &Path) -> io::Result<std::fs::File> {
    OpenOptions::new().write(true).create_new(true).open(path)
}

fn artifact(mut out: impl Write, frames: usize) -> io::Result<()> {
    let mut state = SEED;
    let mut bytes = [0; FRAME];
    for _ in 0..frames {
        for word in bytes.chunks_exact_mut(8) {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            word.copy_from_slice(&state.to_le_bytes());
        }
        out.write_all(&bytes)?;
    }
    out.flush()
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = env::args_os().collect();
    if args.len() != 3 {
        return Err("usage: artifact LARGE_OUTPUT COMPANION_OUTPUT".into());
    }
    artifact(output(Path::new(&args[1]))?, SIZE / FRAME)?;
    output(Path::new(&args[2]))?.write_all(COMPANION)?;
    Ok(())
}
