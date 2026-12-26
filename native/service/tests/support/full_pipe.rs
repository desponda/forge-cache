//! Start a supervised CLI with a blocked report sink.
use rustix::{
    fs::{OFlags, fcntl_getfl, fcntl_setfl},
    io::{Errno, write},
};
use std::io;

pub(crate) fn full_pipe() -> (io::PipeReader, io::PipeWriter, usize) {
    let (read, write_end) = io::pipe().unwrap();
    let flags = fcntl_getfl(&write_end).unwrap();
    fcntl_setfl(&write_end, flags | OFlags::NONBLOCK).unwrap();
    // Single-byte writes at the tail ensure that no report could
    // fit even if the pipe's capacity is not divisible by the block size.
    let block = [b'x'; 4096];
    let mut filled = 0;
    for bytes in [&block[..], &block[..1]] {
        loop {
            match write(&write_end, bytes) {
                Ok(count) => {
                    filled += count;
                    assert!(count != 0 && filled <= 1 << 20);
                }
                Err(Errno::AGAIN) => break,
                Err(error) => panic!("fill readiness pipe: {error}"),
            }
        }
    }
    assert!(filled > 0);
    fcntl_setfl(&write_end, flags).unwrap();
    (read, write_end, filled)
}
