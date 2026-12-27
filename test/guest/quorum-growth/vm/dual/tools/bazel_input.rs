//! Standalone host writer for the large action's output. Staging verifies
//! the resulting file against the independent size and SHA-256 pins.
#![forbid(unsafe_code)]
mod pattern;

use std::{env, fs::File, io, io::Write};

fn main() -> io::Result<()> {
    let mut args = env::args_os().skip(1);
    let Some(path) = args.next().filter(|_| args.next().is_none()) else {
        return Err(io::Error::other("usage: bazel-input NEW_FILE"));
    };
    let mut file = File::create_new(path)?;
    let mut buffer = [0; 64 << 10];
    let size = (16 << 20) + 37;
    for offset in (0..size).step_by(buffer.len()) {
        let len = buffer.len().min(size - offset);
        pattern::fill(2, offset, &mut buffer[..len]);
        file.write_all(&buffer[..len])?;
    }
    file.flush()
}
