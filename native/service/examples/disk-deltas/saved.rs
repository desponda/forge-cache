//! Saved device snapshots and build receipts are regular local files.
use std::{
    fs::{self, File},
    io,
    path::Path,
};

// The offline Bazel trial compiles this utility using rustc and std alone
// on both Linux runners. The Cargo build-pair test checks these Linux ABI
// values against rustix. Other Unix builds take the flags from rustix.
#[cfg(unix)]
pub(super) fn input_flags() -> i32 {
    #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
    let nofollow = 0o400000;
    #[cfg(all(target_os = "linux", target_arch = "aarch64"))]
    let nofollow = 0o100000;
    #[cfg(all(
        target_os = "linux",
        any(target_arch = "x86_64", target_arch = "aarch64")
    ))]
    let flags = 0o4000 | nofollow; // O_NONBLOCK | O_NOFOLLOW
    #[cfg(not(all(
        target_os = "linux",
        any(target_arch = "x86_64", target_arch = "aarch64")
    )))]
    let flags = (rustix::fs::OFlags::NONBLOCK | rustix::fs::OFlags::NOFOLLOW).bits() as i32;
    flags
}

pub(super) fn open(path: &Path, expected: &'static str) -> io::Result<File> {
    if !fs::symlink_metadata(path)?.is_file() {
        return Err(io::Error::new(io::ErrorKind::InvalidData, expected));
    }
    let mut options = File::options();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(input_flags());
    }
    let file = options.open(path)?;
    if !file.metadata()?.is_file() {
        return Err(io::Error::new(io::ErrorKind::InvalidData, expected));
    }
    Ok(file)
}
