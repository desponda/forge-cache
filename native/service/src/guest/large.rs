//! Fixed private topology for the persistent shared-large guest exercise.
use std::{
    env,
    error::Error,
    ffi::OsStr,
    fs::{self, File},
    io::Read as _,
    os::unix::fs::MetadataExt as _,
};

type Result<T> = std::result::Result<T, Box<dyn Error>>;

const DATA: &str = "/data";
const STORE: &str = "/data/store";
const CONFIG: &str = "/data/catalog.conf";
const COPY_SPOOL: &str = "/data/copy-spool";
const SPOOL_SETTING: &str = "FORGE_CLUSTER_SPOOL_DIR";
const DESTINATION: &str = "19104,19105,19106";
const MOUNTINFO_LIMIT: u64 = 64 << 10;

pub(crate) fn coordinator_spool(verb: &str) -> bool {
    matches!(verb, "guest-quorum-grow" | "guest-quorum-resume")
}

fn enabled(name: &str) -> bool {
    env::var_os(name).as_deref() == Some(OsStr::new("1"))
}

fn off(name: &str) -> bool {
    env::var_os(name).is_none_or(|value| value == "0")
}

pub(crate) fn large_owner(dir: &str, port: &str) -> Result<()> {
    if dir != STORE {
        return Err("large guest owner requires /data/store".into());
    }
    if !matches!(
        port,
        "19101" | "19102" | "19103" | "19104" | "19105" | "19106"
    ) {
        return Err("large guest owner requires port 19101 through 19106".into());
    }
    if !(enabled("FORGE_LARGE_BLOBS") && enabled("FORGE_LARGE_INVENTORY")) {
        return Err(
            "large guest owner requires FORGE_LARGE_BLOBS=1 and FORGE_LARGE_INVENTORY=1".into(),
        );
    }
    for setting in [
        "FORGE_LOCAL_VERIFY",
        "FORGE_PREFILL_SOURCE",
        "FORGE_CHUNK_MAPPING",
    ] {
        if !off(setting) {
            return Err(format!("{setting} must be off on a large guest owner").into());
        }
    }
    mount()?;
    directory(STORE)?;
    Ok(())
}

fn catalog_args(verb: &str, args: &[String]) -> Result<()> {
    let expected = match verb {
        "guest-quorum-init" | "guest-quorum-status" | "guest-quorum-health" => 1,
        "guest-quorum-prepare" | "guest-quorum-grow" => 4,
        "guest-quorum-abort" | "guest-quorum-resume" => 5,
        _ => return Err("unsupported large guest catalog role".into()),
    };
    if args.len() != expected {
        return Err("invalid large guest catalog arguments".into());
    }
    if args[0] != CONFIG {
        return Err("large guest catalog requires /data/catalog.conf".into());
    }
    if expected > 1 && (args[1] != "1" || args[3] != DESTINATION) {
        return Err(
            "large guest append requires generation 1 and destination 19104,19105,19106".into(),
        );
    }
    Ok(())
}

pub(crate) fn large_catalog(verb: &str, args: &[String]) -> Result<()> {
    catalog_args(verb, args)?;
    if env::var_os("FORGE_MIRROR_ACKS").as_deref() != Some(OsStr::new("2")) {
        return Err("large guest catalog requires FORGE_MIRROR_ACKS=2".into());
    }
    if !off("FORGE_LOCAL_VERIFY") {
        return Err("large guest catalog requires FORGE_LOCAL_VERIFY off".into());
    }
    let copying = coordinator_spool(verb);
    if copying && env::var_os(SPOOL_SETTING).as_deref() != Some(OsStr::new(COPY_SPOOL)) {
        return Err(
            "large guest copy worker requires FORGE_CLUSTER_SPOOL_DIR=/data/copy-spool".into(),
        );
    }
    mount()?;
    if verb != "guest-quorum-init" {
        let file = fs::symlink_metadata(CONFIG)?;
        if !file.is_file() || file.nlink() != 1 {
            return Err("large guest catalog requires a regular unaliased bootstrap".into());
        }
    }
    if copying {
        directory(COPY_SPOOL)?;
        if fs::read_dir(COPY_SPOOL)?.next().transpose()?.is_some() {
            return Err("large guest copy scratch must be empty".into());
        }
    }
    crate::guest::router(true);
    Ok(())
}

fn directory(path: &str) -> Result<()> {
    if !fs::symlink_metadata(path)?.is_dir() {
        return Err(format!("large guest requires a real directory at {path}").into());
    }
    Ok(())
}

fn mount() -> Result<()> {
    let mut info = String::new();
    File::open("/proc/self/mountinfo")?
        .take(MOUNTINFO_LIMIT + 1)
        .read_to_string(&mut info)?;
    if info.len() as u64 > MOUNTINFO_LIMIT || !private_volume(&info) {
        return Err("large guest requires a dedicated writable ext4 /dev/vda at /data".into());
    }
    directory(DATA)
}

fn private_volume(info: &str) -> bool {
    let mut mounts = 0;
    for line in info.lines() {
        let Some((left, right)) = line.split_once(" - ") else {
            return false;
        };
        let mut fields = left.split_ascii_whitespace().skip(3);
        let (Some(root), Some(path), Some(options)) = (fields.next(), fields.next(), fields.next())
        else {
            return false;
        };
        if path.starts_with("/data/") {
            return false;
        }
        if path != DATA {
            continue;
        }
        let mut device = right.split_ascii_whitespace();
        if root != "/"
            || !options.split(',').any(|option| option == "rw")
            || device.next() != Some("ext4")
            || device.next() != Some("/dev/vda")
        {
            return false;
        }
        mounts += 1;
    }
    mounts == 1
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn guest_large_mount_rejects_nested_or_aliased_roots() {
        const DATA: &str = "42 17 254:0 / /data rw,noatime - ext4 /dev/vda rw";
        assert!(private_volume(DATA));
        assert!(!private_volume(&format!("{DATA}\n{DATA}")));
        assert!(!private_volume(&format!(
            "{DATA}\n43 42 254:0 /owner /data/copy-spool rw - ext4 /dev/vda rw"
        )));
        assert!(!private_volume(
            &DATA.replace(" / /data ", " /foreign /data ")
        ));
        assert!(!private_volume(&DATA.replace("rw,noatime", "ro,noatime")));
        assert!(!private_volume(&DATA.replace("/dev/vda", "/dev/vdb")));
    }
}
