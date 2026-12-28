//! Bind a dedicated, disposable cycle store to one Pod incarnation.
use super::{
    PIN_ENV, Startup, check_directory, pinned_directory, print_pin, provision, serve_locked,
    validate_settings,
};
use crate::prepare_member::{pin_file, private_directory};
use rustix::fs::{Mode, OFlags, RenameFlags, mkdirat, openat, renameat_with};
use sha2::{Sha256, digest::Output};
use std::{
    fs::{self, File, Metadata},
    io::{self, Read, Write},
    os::unix::fs::MetadataExt,
    path::Path,
};

mod direct;
pub(crate) use direct::run as run_direct;

const STATE: &str = "pod-cycle.v1";
const STAGED: &str = ".pod-cycle.v1";
const STORE: &str = "store";
const MAX_RECORD: u64 = 512;

pub(crate) async fn run(args: &[String]) -> Startup<()> {
    if std::env::var_os(PIN_ENV).is_some() {
        return Err("pod cycle owners require the explicit command pin".into());
    }
    match args {
        [cmd, root, uid] if cmd == "pod-cycle-init" => init(Path::new(root), uid),
        [cmd, root, uid, pin, port] if cmd == "pod-cycle-owner" => {
            let pin = crate::parse_hash(pin)?;
            if pin == [0; 32] {
                return Err("expected a nonzero cycle member pin".into());
            }
            serve(Path::new(root), uid, pin, port.parse()?).await
        }
        _ => {
            Err("usage: pod-cycle-init ROOT POD_UID | pod-cycle-owner ROOT POD_UID PIN PORT".into())
        }
    }
}

fn check_uid(uid: &str) -> Startup<()> {
    if uid.len() != 36
        || !uid.bytes().enumerate().all(|(i, b)| {
            if matches!(i, 8 | 13 | 18 | 23) {
                b == b'-'
            } else {
                b.is_ascii_digit() || (b'a'..=b'f').contains(&b)
            }
        })
        || uid == "00000000-0000-0000-0000-000000000000"
    {
        return Err("expected a canonical nonzero Pod UID".into());
    }
    Ok(())
}

#[derive(Debug, PartialEq, Eq)]
struct Files([(u64, u64); 3]);

impl Files {
    fn inspect(store: &File) -> io::Result<Self> {
        let dir = store.metadata()?;
        let segment = pin_file(store, "payload.v1.seg", dir.uid())?.metadata()?;
        let index = pin_file(store, "index.cycle.v1.redb", dir.uid())?.metadata()?;
        if segment.dev() != dir.dev() || index.dev() != dir.dev() {
            return Err(io::Error::other("pod cycle store spans devices"));
        }
        Ok(Self([dir, segment, index].map(|m| (m.dev(), m.ino()))))
    }

    fn record(&self, uid: &str, pin: [u8; 32], [bytes, objects, parts]: [u64; 3]) -> String {
        let [(dev, dir), (_, segment), (_, index)] = self.0;
        format!(
            "pod-cycle-v1\n{uid}\n{:x}\n{bytes} {objects} {parts}\n{dev} {dir} {segment} {index}\n",
            Output::<Sha256>::from(pin)
        )
    }
}

fn init(path: &Path, uid: &str) -> Startup<()> {
    check_uid(uid)?;
    let limits = validate_settings(false)?;
    let (root, root_id) = private_directory(path)?;
    print_pin(init_held(path, uid, limits, &root, &root_id)?)
}

fn init_held(
    path: &Path,
    uid: &str,
    limits: [u64; 3],
    root: &File,
    root_id: &Metadata,
) -> Startup<[u8; 32]> {
    let root_path = pinned_directory(root);
    if fs::read_dir(&root_path)?.next().transpose()?.is_some() {
        return Err("pod cycle initialization requires an empty dedicated root".into());
    }
    mkdirat(root, STORE, Mode::from_raw_mode(0o700))?;
    root.sync_all()?;
    let store_path = root_path.join(STORE);
    let (store, store_id) = private_directory(&store_path)?;
    let owner = provision(&store, limits)?;
    let pin = owner.member_id();
    drop(owner);
    let files = Files::inspect(&store)?;
    let mut stage = File::from(openat(
        root,
        STAGED,
        OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::from_raw_mode(0o600),
    )?);
    stage.write_all(files.record(uid, pin, limits).as_bytes())?;
    stage.sync_all()?;
    check_directory(path, root_id)?;
    check_directory(&store_path, &store_id)?;
    renameat_with(root, STAGED, root, STATE, RenameFlags::NOREPLACE)?;
    root.sync_all()?;
    Ok(pin)
}

async fn serve(path: &Path, uid: &str, pin: [u8; 32], port: u16) -> Startup<()> {
    check_uid(uid)?;
    let limits = validate_settings(true)?;
    let (root, root_id) = private_directory(path)?;
    serve_held(path, uid, pin, port, limits, &root, &root_id).await
}

struct BoundStore {
    path: std::path::PathBuf,
    directory: File,
    metadata: Metadata,
    files: Files,
}

fn verify_bound(
    path: &Path,
    uid: &str,
    pin: [u8; 32],
    limits: [u64; 3],
    root: &File,
    root_id: &Metadata,
) -> Startup<BoundStore> {
    let root_path = pinned_directory(root);
    for entry in fs::read_dir(&root_path)? {
        if !matches!(entry?.file_name().to_str(), Some(STATE | STORE)) {
            return Err("unexpected entry in pod cycle root".into());
        }
    }
    let store_path = root_path.join(STORE);
    let (store, store_id) = private_directory(&store_path)?;
    let files = Files::inspect(&store)?;
    let expected = files.record(uid, pin, limits);
    let mut actual = Vec::new();
    pin_file(root, STATE, root_id.uid())?
        .take(MAX_RECORD + 1)
        .read_to_end(&mut actual)?;
    if actual != expected.as_bytes() {
        return Err("pod UID, cycle pin, quotas or store files changed".into());
    }
    check_directory(path, root_id)?;
    check_directory(&store_path, &store_id)?;
    Ok(BoundStore {
        path: store_path,
        directory: store,
        metadata: store_id,
        files,
    })
}

async fn serve_held(
    path: &Path,
    uid: &str,
    pin: [u8; 32],
    port: u16,
    limits: [u64; 3],
    root: &File,
    root_id: &Metadata,
) -> Startup<()> {
    let BoundStore {
        path: store_path,
        directory: store,
        metadata: store_id,
        files,
    } = verify_bound(path, uid, pin, limits, root, root_id)?;
    serve_locked(store, pin, port, limits, |current| {
        check_directory(path, root_id)?;
        check_directory(&store_path, &store_id)?;
        if Files::inspect(current)? != files {
            return Err(io::Error::other(
                "pod cycle store files changed during open",
            ));
        }
        Ok(())
    })
    .await
}
