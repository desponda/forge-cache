//! Minimal independent projection of the REAPI ActionResult wire message.
use prost::Message;

#[derive(Message)]
struct ActionResult {
    #[prost(message, repeated, tag = "2")]
    files: Vec<OutputFile>,
    #[prost(message, repeated, tag = "3")]
    directories: Vec<Unsupported>,
    #[prost(message, optional, tag = "6")]
    stdout: Option<Digest>,
    #[prost(message, optional, tag = "8")]
    stderr: Option<Digest>,
    #[prost(message, repeated, tag = "10")]
    file_symlinks: Vec<Unsupported>,
    #[prost(message, repeated, tag = "11")]
    directory_symlinks: Vec<Unsupported>,
    #[prost(message, repeated, tag = "12")]
    symlinks: Vec<Unsupported>,
}

#[derive(Message)]
struct Unsupported {}

#[derive(Message)]
struct OutputFile {
    #[prost(message, optional, tag = "2")]
    digest: Option<Digest>,
}

#[derive(Message)]
struct Digest {
    #[prost(string, tag = "1")]
    hash: String,
    #[prost(int64, tag = "2")]
    size: i64,
}

pub(super) fn available(bytes: &[u8], contains: impl Fn(&str, u64) -> bool) -> bool {
    let Ok(action) = ActionResult::decode(bytes) else {
        return false;
    };
    if !action.directories.is_empty()
        || !action.file_symlinks.is_empty()
        || !action.directory_symlinks.is_empty()
        || !action.symlinks.is_empty()
        || action.files.len() > 4096
    {
        return false;
    }
    let available = |digest: &Digest| {
        let Ok(size) = u64::try_from(digest.size) else {
            return false;
        };
        digest.hash.len() == 64
            && digest
                .hash
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
            && contains(&digest.hash, size)
    };
    action
        .files
        .iter()
        .all(|file| file.digest.as_ref().is_some_and(available))
        && action.stdout.as_ref().is_none_or(available)
        && action.stderr.as_ref().is_none_or(available)
}

#[cfg(test)]
mod tests {
    use super::*;

    const KEY: &str = "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad";

    #[test]
    fn checks_each_referenced_output_and_log() {
        let digest = |size| Digest {
            hash: KEY.to_owned(),
            size,
        };
        let mut result = ActionResult {
            files: vec![OutputFile {
                digest: Some(digest(3)),
            }],
            stdout: Some(digest(3)),
            stderr: Some(digest(3)),
            ..Default::default()
        };
        let present = |hash: &str, size| hash == KEY && size == 3;
        assert!(available(&result.encode_to_vec(), present));
        result.stderr = Some(digest(-1));
        assert!(!available(&result.encode_to_vec(), present));
        result.stderr = None;
        result.stdout = Some(digest(4));
        assert!(!available(&result.encode_to_vec(), present));
        result.stdout = None;
        result.files[0].digest = None;
        assert!(!available(&result.encode_to_vec(), present));
    }

    #[test]
    fn rejects_malformed_and_unsupported_results() {
        for bytes in [&b"\x12\xff"[..], b"\x1a\0", b"\x52\0", b"\x5a\0", b"\x62\0"] {
            assert!(!available(bytes, |_, _| true), "{bytes:?}");
        }
    }
}
