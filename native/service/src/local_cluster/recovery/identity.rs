use super::{LARGE_OWNER_FILES, Owner, STORE_FILES, identity, pin, restart, volume};
use crate::cas_dir::Dir;
use std::{fs, os::unix::fs::symlink, time::Duration};
use tokio::time::Instant;

fn owner(root: &Dir, port: u16, id: u8) -> Owner {
    let dir = root.0.join(port.to_string());
    fs::create_dir(&dir).unwrap();
    for name in STORE_FILES {
        fs::write(dir.join(name), name.as_bytes()).unwrap();
    }
    Owner {
        port,
        id: [id; 32],
        large: false,
        volume: volume(&dir, false).unwrap(),
        dir,
        last_restart: None,
    }
}

#[test]
fn renamed_volume_cannot_be_replaced_with_an_empty_directory_or_copy() {
    let scratch = Dir::new();
    let mut original = owner(&scratch, 19001, 1);
    let dir = original.dir.clone();
    let port = original.port;
    let owners = std::slice::from_mut(&mut original);
    let saved = scratch.0.join("original");
    let now = Instant::now();
    fs::rename(&dir, &saved).unwrap();

    symlink(&saved, &dir).unwrap();
    assert!(volume(&dir, false).is_err());
    assert!(restart(owners, port, now).is_err());
    fs::remove_file(&dir).unwrap();
    fs::create_dir(&dir).unwrap();
    assert!(volume(&dir, false).is_err());
    assert!(restart(owners, port, now).is_err());

    for name in STORE_FILES {
        fs::copy(saved.join(name), dir.join(name)).unwrap();
        assert_eq!(
            fs::read(saved.join(name)).unwrap(),
            fs::read(dir.join(name)).unwrap()
        );
    }
    assert!(
        volume(&dir, false).is_ok(),
        "copy has the expected file shape"
    );
    assert!(restart(owners, port, now).is_err());

    // Even with the two original file inodes, the owner directory must match.
    for name in STORE_FILES {
        fs::rename(saved.join(name), dir.join(name)).unwrap();
    }
    assert!(restart(owners, port, now).is_err());
    for name in STORE_FILES {
        fs::rename(dir.join(name), saved.join(name)).unwrap();
    }
    fs::remove_dir(&dir).unwrap();
    fs::rename(&saved, &dir).unwrap();
    assert_eq!(restart(owners, port, now).unwrap(), (dir, [1; 32]));
}

#[test]
fn both_store_file_inodes_must_be_private_originals() {
    let scratch = Dir::new();
    let mut owners = [owner(&scratch, 19001, 1)];
    let dir = owners[0].dir.clone();
    let now = Instant::now();
    let saved = scratch.0.join("original-file");
    for name in STORE_FILES {
        let entry = dir.join(name);
        fs::rename(&entry, &saved).unwrap();

        fs::copy(&saved, &entry).unwrap();
        assert_eq!(fs::read(&saved).unwrap(), fs::read(&entry).unwrap());
        assert!(volume(&dir, false).is_ok());
        assert!(restart(&mut owners, 19001, now).is_err());
        fs::remove_file(&entry).unwrap();

        symlink(&saved, &entry).unwrap();
        assert!(volume(&dir, false).is_err());
        assert!(restart(&mut owners, 19001, now).is_err());
        fs::remove_file(&entry).unwrap();

        fs::hard_link(&saved, &entry).unwrap();
        assert!(volume(&dir, false).is_err());
        assert!(restart(&mut owners, 19001, now).is_err());
        fs::remove_file(&entry).unwrap();
        fs::rename(&saved, &entry).unwrap();
    }
    assert_eq!(restart(&mut owners, 19001, now).unwrap(), (dir, [1; 32]));
}

#[test]
fn restart_budget_reopens_at_sixty_seconds_for_each_owner() {
    let scratch = Dir::new();
    let mut owners = [owner(&scratch, 19001, 1), owner(&scratch, 19002, 2)];
    let start = Instant::now();
    let at = |seconds| start + Duration::from_secs(seconds);
    assert_eq!(restart(&mut owners, 19001, start).unwrap().1, [1; 32]);
    assert!(restart(&mut owners, 19001, at(59)).is_err());
    assert_eq!(restart(&mut owners, 19002, at(59)).unwrap().1, [2; 32]);
    assert_eq!(restart(&mut owners, 19001, at(60)).unwrap().1, [1; 32]);
    assert!(restart(&mut owners, 19002, at(118)).is_err());
    assert_eq!(restart(&mut owners, 19002, at(119)).unwrap().1, [2; 32]);
    assert!(restart(&mut owners, 19001, at(119)).is_err());
    assert_eq!(restart(&mut owners, 19001, at(120)).unwrap().1, [1; 32]);
}

#[test]
fn large_restart_pins_the_original_large_index() {
    let scratch = Dir::new();
    let dir = &scratch.0;
    for name in LARGE_OWNER_FILES {
        fs::write(dir.join(name), name.as_bytes()).unwrap();
    }
    let mut owners = [Owner {
        port: 19001,
        dir: dir.clone(),
        id: [7; 32],
        large: true,
        volume: volume(dir, true).unwrap(),
        last_restart: None,
    }];
    let token = identity(&owners[0].volume).unwrap();
    assert!(pin(dir, &token, false).is_err());

    let index = dir.join(LARGE_OWNER_FILES[1]);
    let original = dir.join("saved");
    fs::rename(&index, &original).unwrap();
    fs::copy(&original, &index).unwrap();
    let now = Instant::now();
    assert!(pin(dir, &token, true).is_err());
    assert!(restart(&mut owners, 19001, now).is_err());
    fs::rename(original, index).unwrap();
    assert!(pin(dir, &token, true).is_ok());
    assert_eq!(
        restart(&mut owners, 19001, now).unwrap(),
        (dir.clone(), [7; 32])
    );
}
