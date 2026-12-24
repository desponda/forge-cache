//! Linux, private disposable directories only. Build --release --example gap_bench.
//! For each mode in gap compact put, use a new directory:
//!   dir=$(mktemp -d)
//!   "$bin" seed "$dir"
//!   strace -qq -P "$dir/payload.v1.seg" -e trace=pwrite64,fsync,fdatasync,ftruncate "$bin" "$mode" "$dir"
//! Sum successful pwrite64 return values. These are segment syscall bytes,
//! excluding metadata and device amplification. Repeat untraced for timings.
//! Preparation includes ownership setup or compaction and its required reopen.
//! Plain put is a rejection control. All modes retain their files for inspection.
use forge_service::store::Store;
use sha2::{Digest, Sha256};
use std::{env, fs, io, path::Path, time::Instant};

const BLOCK: u64 = 256 << 10;
fn key(data: &[u8]) -> [u8; 32] {
    Sha256::digest(data).into()
}
fn decode(data: &[u8]) -> io::Result<Vec<([u8; 32], u64)>> {
    Ok(vec![(data.try_into().map_err(io::Error::other)?, BLOCK)])
}

fn main() -> io::Result<()> {
    let args: Vec<_> = env::args().collect();
    let [_, mode, dir] = args.as_slice() else {
        panic!("expected seed|gap|compact|put DIR");
    };
    let dir = Path::new(dir);
    let path = dir.join("payload.v1.seg");
    let open = || Store::open(dir, 3 * BLOCK + 32, 8, 8);
    let [a, b, c, d] = [7, 8, 9, 10].map(|id| vec![id; BLOCK as usize]);
    let action = key(b"action");
    let replacement = key(&d);
    if mode == "seed" {
        assert!(fs::read_dir(dir)?.next().is_none());
        let mut db = open()?;
        for data in [&a, &b, &c] {
            db.put(key(data), data)?;
        }
        db.put_action(action, 6, &key(&c))?;
        assert_eq!(db.evict(key(&b), decode)?, Some((0, 0)));
        return Ok(());
    }
    assert!(matches!(mode.as_str(), "gap" | "compact" | "put"));
    assert!(path.is_file() && dir.join("index.v1.redb").is_file());
    let mut db = open()?;
    assert!(fs::read(&path)? == [&a[..], &b, &c].concat());
    assert!(!db.contains(key(&b), BLOCK)?);
    assert_eq!(db.get_action(action, 6)?.unwrap(), key(&c));
    let start = Instant::now();
    if mode == "gap" {
        db.enable_ownership_with_actions(decode)?;
    } else if mode == "compact" {
        assert_eq!(db.compact()?, (BLOCK, BLOCK));
        db = open()?;
    }
    let prep_ns = start.elapsed().as_nanos();
    let start = Instant::now();
    let result = if mode == "gap" {
        db.put_reusing_gap(replacement, &d)
    } else {
        db.put(replacement, &d)
    };
    let put_ns = start.elapsed().as_nanos();
    let accepted = mode != "put";
    if accepted {
        result?;
    } else {
        assert_eq!(result.unwrap_err().kind(), io::ErrorKind::StorageFull);
    }
    drop(db);
    let db = open()?;
    let expected = match mode.as_str() {
        "compact" => [&a[..], &c, &d],
        "gap" => [&a[..], &d, &c],
        _ => [&a[..], &b, &c],
    };
    assert!(fs::read(path)? == expected.concat());
    for data in [&a, &c] {
        assert_eq!(db.get(key(data), BLOCK)?.as_ref(), Some(data));
    }
    assert!(db.get(key(&b), BLOCK)?.is_none());
    assert_eq!(db.get(replacement, BLOCK)?.as_ref(), accepted.then_some(&d));
    assert_eq!(db.get_action(action, 6)?.unwrap(), key(&c));
    let audit = db.audit(None)?;
    assert_eq!(
        (audit.parts, audit.end, audit.actions, audit.action_bytes),
        (2 + u64::from(accepted), 3 * BLOCK, 1, 32)
    );
    println!("mode={mode} accepted={accepted} prep_ns={prep_ns} put_ns={put_ns}");
    Ok(())
}
