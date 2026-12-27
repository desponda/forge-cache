use std::{
    fs::{self, File, Metadata},
    io::{self, Read},
    path::Path,
};

const LIMIT: u64 = 128 << 10;

pub(super) fn read(path: &Path) -> Result<Vec<u8>, String> {
    let read_error = |error| format!("cannot read build I/O evidence: {error}");
    // Avoid opening known special files, then check the opened descriptor
    // as well. The nonblocking no-follow Unix open covers a replaced leaf.
    if !regular_file(&fs::symlink_metadata(path).map_err(read_error)?) {
        return Err("build I/O evidence must be a regular file".into());
    }
    let file = open(path).map_err(read_error)?;
    if !regular_file(&file.metadata().map_err(read_error)?) {
        return Err("build I/O evidence must be a regular file".into());
    }
    let mut bytes = Vec::new();
    file.take(LIMIT + 1)
        .read_to_end(&mut bytes)
        .map_err(read_error)?;
    if bytes.len() as u64 > LIMIT {
        return Err("build I/O evidence exceeds 128 KiB".into());
    }
    Ok(bytes)
}

fn regular_file(metadata: &Metadata) -> bool {
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x400;
        if metadata.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
            return false;
        }
    }
    metadata.is_file()
}

#[cfg(unix)]
fn open(path: &Path) -> io::Result<File> {
    use rustix::fs::{Mode, OFlags, open};
    let flags =
        OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NONBLOCK | OFlags::NOFOLLOW | OFlags::NOCTTY;
    Ok(File::from(open(path, flags, Mode::empty())?))
}

#[cfg(windows)]
fn open(path: &Path) -> io::Result<File> {
    use std::os::windows::fs::OpenOptionsExt;
    const FILE_FLAG_OPEN_REPARSE_POINT: u32 = 0x0020_0000;
    File::options()
        .read(true)
        .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT)
        .open(path)
}

#[cfg(not(any(unix, windows)))]
fn open(_: &Path) -> io::Result<File> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "safe capture file opening is unavailable on this platform",
    ))
}

#[cfg(all(test, any(unix, windows)))]
mod tests {
    use super::*;
    use std::{
        fs::DirBuilder,
        path::PathBuf,
        sync::atomic::{AtomicU64, Ordering},
    };

    struct Scratch(PathBuf);

    impl Scratch {
        fn new() -> Self {
            static NEXT: AtomicU64 = AtomicU64::new(0);
            let path = std::env::temp_dir().join(format!(
                "forge-build-io-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            let mut builder = DirBuilder::new();
            #[cfg(unix)]
            {
                use std::os::unix::fs::DirBuilderExt;
                builder.mode(0o700);
            }
            builder.create(&path).unwrap();
            Self(path)
        }
    }

    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn regular_file_is_read_exactly_at_the_limit() {
        let dir = Scratch::new();
        let file = dir.0.join("build-io.tsv");
        let mut bytes = vec![b'0'; LIMIT as usize];
        bytes[0] = 0xff;
        bytes[LIMIT as usize - 1] = b'\n';
        fs::write(&file, &bytes).unwrap();
        assert_eq!(read(&file).unwrap(), bytes);
        bytes.push(b'x');
        fs::write(&file, bytes).unwrap();
        assert!(read(&file).unwrap_err().contains("exceeds 128 KiB"));
    }

    #[test]
    fn directory_is_rejected() {
        let dir = Scratch::new();
        assert!(read(&dir.0).unwrap_err().contains("regular file"));
    }

    #[cfg(unix)]
    #[test]
    fn symlink_and_following_the_replaced_leaf_are_refused() {
        let dir = Scratch::new();
        let target = dir.0.join("capture");
        let link = dir.0.join("symlink");
        fs::write(&target, b"capture\n").unwrap();
        std::os::unix::fs::symlink(&target, &link).unwrap();
        assert!(read(&link).unwrap_err().contains("regular file"));
        assert!(
            open(&link).is_err(),
            "descriptor open must not follow links"
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn fifo_is_refused_without_a_writer() {
        use rustix::fs::{CWD, Mode, mkfifoat};
        let dir = Scratch::new();
        let pipe = dir.0.join("fifo");
        mkfifoat(CWD, &pipe, Mode::RUSR | Mode::WUSR).unwrap();
        assert!(read(&pipe).unwrap_err().contains("regular file"));

        // Check the descriptor flag independently of the path precheck,
        // without an open that would hang if NONBLOCK were removed.
        let target = dir.0.join("capture");
        fs::write(&target, b"capture\n").unwrap();
        let flags = rustix::fs::fcntl_getfl(open(&target).unwrap()).unwrap();
        assert!(flags.contains(rustix::fs::OFlags::NONBLOCK));
    }
}
