use super::*;
use crate::cas_dir::Dir;
use std::{
    fs,
    os::unix::fs::{PermissionsExt, symlink},
    sync::Barrier,
    thread,
};

fn list(first_port: u16, first_pin: u8, count: usize) -> String {
    (0..count)
        .map(|offset| {
            let port = first_port + offset as u16;
            let pin = format!("{:02x}", first_pin + offset as u8).repeat(32);
            format!("{port}={pin}")
        })
        .collect::<Vec<_>>()
        .join(",")
}

#[test]
fn layout_creation_does_not_publish_into_reserved_store_names() -> Result<()> {
    let dir = Dir::new();
    let blobs = list(19101, 1, 1);
    let actions = list(19081, 2, 2);
    for name in [
        "placement.v1",
        "members.v1",
        "members.pending",
        "disposable.pending",
        "index.v1.redb",
        "payload.v1.seg",
        "PLACEMENT.V1",
        "index.db",
        "members.serving",
        "prefill.cursor.pending",
        ".forge-disposable-layout-00.pending",
    ] {
        let path = dir.0.join(name);
        assert!(Layout::create(&path, &blobs, &actions).is_err(), "{name}");
        assert_eq!(fs::read_dir(&dir.0)?.count(), 0, "{name}");
    }
    let path = dir.0.join("shared.layout");
    Layout::create(&path, &blobs, &actions)?;
    let renamed = dir.0.join("renamed");
    fs::rename(path, &renamed)?;
    assert_eq!(Layout::load(&renamed)?.blobs, [(19101, [1; 32])]);
    Ok(())
}

#[test]
fn canonical_file_binds_both_ordered_rosters_and_whole_file_digest() -> Result<()> {
    let dir = Dir::new();
    let path = dir.0.join("layout");
    let blobs = list(19101, 1, 1);
    let actions = list(19081, 2, 2);
    Layout::create(&path, &blobs, &actions)?;
    let expected = format!(
        "forge-disposable-layout-v1\ncas {blobs}\nactions {actions}\nsha256 bfbbaca06e82c33c48b08f0d2fa6d08c0c467f56fdef2cad77c8411f2f01fba9\n"
    );
    assert_eq!(fs::read_to_string(&path)?, expected);
    assert_eq!(fs::metadata(&path)?.permissions().mode() & 0o077, 0);
    assert_eq!(fs::read_dir(&dir.0)?.count(), 1);
    let loaded = Layout::load(&path)?;
    assert_eq!(loaded.profile, Profile::Standard);
    assert_eq!(loaded.blobs, [(19101, [1; 32])]);
    assert_eq!(loaded.actions, [(19081, [2; 32]), (19082, [3; 32])]);
    assert_eq!(
        loaded.digest,
        crate::parse_hash("e2635b170ecbb9384c76a75ad000acbdb5706f1438030f2668c753ccd4ec5a3a")?
    );
    let reversed = actions.rsplit(',').collect::<Vec<_>>().join(",");
    let reversed = decode(&encode(MAGIC, &blobs, &reversed))?;
    assert_eq!(reversed.blobs, loaded.blobs);
    assert_eq!(reversed.actions, [(19082, [3; 32]), (19081, [2; 32])]);
    assert_ne!(reversed.digest, loaded.digest);

    let blobs = list(19101, 4, 2);
    let reversed = blobs.rsplit(',').collect::<Vec<_>>().join(",");
    let original = decode(&encode(MAGIC, &blobs, &actions))?;
    let reordered = decode(&encode(MAGIC, &reversed, &actions))?;
    let swapped = decode(&encode(MAGIC, &actions, &blobs))?;
    assert_eq!(reordered.blobs, [(19102, [5; 32]), (19101, [4; 32])]);
    assert_ne!(original.digest, reordered.digest);
    assert_ne!(original.digest, swapped.digest);
    Ok(())
}

#[test]
fn large_layout_is_sealed_separately_and_cannot_replace_standard() -> Result<()> {
    let dir = Dir::new();
    let standard_path = dir.0.join("layout");
    let large_path = dir.0.join("large.layout");
    let blobs = list(19101, 1, 1);
    let actions = list(19081, 2, 2);
    Layout::create(&standard_path, &blobs, &actions)?;
    Layout::create_large(&large_path, &blobs, &actions)?;
    assert!(Layout::create_large(&standard_path, &blobs, &actions).is_err());
    assert!(Layout::create(&large_path, &blobs, &actions).is_err());

    let expected = format!(
        "forge-disposable-large-layout-v1\ncas {blobs}\nactions {actions}\nsha256 da42516f4ca0fd92cf723d536d560c16e7ae53fcd436b6b7ab75a94ddfc237d7\n"
    );
    assert_eq!(fs::read_to_string(&large_path)?, expected);
    let standard = Layout::load(&standard_path)?;
    let large = Layout::load(&large_path)?;
    assert_eq!(standard.profile, Profile::Standard);
    assert_eq!(large.profile, Profile::Large);
    assert_eq!(large.blobs, standard.blobs);
    assert_eq!(large.actions, standard.actions);
    assert_ne!(large.digest, standard.digest);
    assert_eq!(
        large.digest,
        crate::parse_hash("5b801c5061a6135a2902b7fc71362e2041395554c94b6d6ed85705b751f11efd")?
    );

    assert!(decode(&expected.replacen(LARGE_MAGIC, MAGIC, 1)).is_err());
    let standard_bytes = fs::read_to_string(&standard_path)?;
    assert!(decode(&standard_bytes.replacen(MAGIC, LARGE_MAGIC, 1)).is_err());
    let unknown = encode("forge-disposable-large-layout-v2", &blobs, &actions);
    assert!(decode(&unknown).is_err());
    Ok(())
}

#[test]
fn rejects_invalid_counts_aliases_and_noncanonical_values_before_creation() -> Result<()> {
    let dir = Dir::new();
    let path = dir.0.join("layout");
    let cas = list(19101, 1, 1);
    let actions = list(19081, 10, 2);
    for (blobs, actions) in [
        (String::new(), actions.clone()),
        (list(19101, 1, 3), actions.clone()),
        (list(19101, 1, 9), actions.clone()),
        (cas.clone(), list(19081, 10, 1)),
        (cas.clone(), list(19081, 10, 3)),
        (cas.clone(), list(19081, 10, 9)),
        (cas.clone(), list(19100, 10, 2)), // CAS port reused by actions
        (cas.clone(), list(19081, 1, 2)),  // CAS pin reused by actions
        (format!("{cas},{cas}"), actions.clone()),
        (format!("{cas},{}", list(19102, 1, 1)), actions.clone()),
        (format!("{cas},"), actions.clone()),
        (cas.replace("19101", "019101"), actions.clone()),
        (cas.replace("19101", "65536"), actions.clone()),
        (cas.replace("19101", "0"), actions.clone()),
        (cas.replace('=', ":"), actions.clone()),
        (list(19101, 0, 1), actions.clone()),
        (list(19101, 10, 1).to_uppercase(), list(19081, 11, 2)),
    ] {
        assert!(Layout::create(&path, &blobs, &actions).is_err());
        assert!(Layout::create_large(&path, &blobs, &actions).is_err());
        for magic in [MAGIC, LARGE_MAGIC] {
            assert!(decode(&encode(magic, &blobs, &actions)).is_err());
        }
        assert!(!path.exists());
    }
    assert_eq!(fs::read_dir(&dir.0)?.count(), 0);
    Ok(())
}

#[test]
fn readback_refuses_partial_tampered_and_oversized_files() -> Result<()> {
    let dir = Dir::new();
    let path = dir.0.join("layout");
    let cas = list(65001, 1, 8);
    let actions = list(65009, 9, 8);
    let complete = encode(MAGIC, &cas, &actions);
    assert_eq!(complete.len(), 1247);
    Layout::create(&path, &cas, &actions)?;
    let loaded = Layout::load(&path)?;
    assert_eq!(loaded.blobs.len(), 8);
    assert_eq!(loaded.actions.len(), 8);
    for bytes in [
        complete.trim_end().as_bytes().to_vec(),
        complete.replace("65001", "65100").into_bytes(),
        complete.replace('\n', "\r\n").into_bytes(),
        [complete.as_bytes(), b"\0"].concat(),
        vec![b'x'; MAX_BYTES],
        vec![b'x'; MAX_BYTES + 1],
    ] {
        fs::write(&path, bytes)?;
        assert!(Layout::load(&path).is_err());
    }
    Ok(())
}

#[test]
fn preserves_existing_names_including_links_and_stale_stages() -> Result<()> {
    let dir = Dir::new();
    let path = dir.0.join("layout");
    let stale = dir.0.join(staging_name(path.file_name().unwrap()));
    let cas = list(19101, 1, 1);
    let actions = list(19081, 2, 2);
    let bad = dir.0.join("missing");
    symlink(&bad, &path)?;
    assert!(Layout::create(&path, &cas, &actions).is_err());
    assert!(Layout::load(&path).is_err());
    assert_eq!(fs::read_link(&path)?, bad);
    assert!(!bad.exists());
    fs::remove_file(&path)?;

    fs::write(&stale, b"preserved staged bytes")?;
    assert!(Layout::create(&path, &cas, &actions).is_err());
    assert!(!path.exists());
    assert_eq!(fs::read(&stale)?, b"preserved staged bytes");
    fs::remove_file(&stale)?;

    Layout::create(&path, &cas, &actions)?;
    assert!(Layout::create(&path, &cas, &actions).is_err());
    let link = dir.0.join("link");
    symlink(&path, &link)?;
    assert!(Layout::load(&link).is_err());
    assert_eq!(fs::read_to_string(&path)?, encode(MAGIC, &cas, &actions));
    Ok(())
}

#[test]
fn competing_creators_cannot_both_publish() -> Result<()> {
    let dir = Dir::new();
    let path = dir.0.join("layout");
    let rendezvous = Barrier::new(2);
    let wins = thread::scope(|scope| {
        let attempts = [1, 2].map(|pin| {
            let path = &path;
            let rendezvous = &rendezvous;
            scope.spawn(move || {
                let cas = list(19101, pin, 1);
                let actions = list(19081, 10, 2);
                rendezvous.wait();
                Layout::create(path, &cas, &actions).is_ok()
            })
        });
        attempts.map(|attempt| attempt.join().unwrap())
    });
    let pin = match wins {
        [true, false] => 1,
        [false, true] => 2,
        _ => panic!("expected exactly one publisher: {wins:?}"),
    };
    assert_eq!(Layout::load(&path)?.blobs, [(19101, [pin; 32])]);
    Ok(())
}
