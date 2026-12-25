//! Process-level assertions from the reference HTTP replay.
//!
//! The store suites already cover direct append, corruption and eviction.
//! This replay observes the executable over TCP and through its offline CLI.
//! A pinned byte fixture checks integrity independently of the compiler output.
#![cfg(feature = "reference")]

#[path = "support/cas_dir.rs"]
mod cas_dir;
#[cfg(target_os = "linux")]
#[allow(dead_code)]
#[path = "../service/examples/forge-verify/process.rs"]
mod compiler_process;
#[cfg(target_os = "linux")]
#[path = "native_replay/http.rs"]
mod http;
#[path = "native_replay/process.rs"]
mod process;

use std::sync::Arc;

fn root() -> Arc<cas_dir::Dir> {
    let mut dir = cas_dir::Dir::new();
    dir.0 = std::path::absolute(&dir.0).expect("absolute replay scratch directory");
    Arc::new(dir)
}

#[cfg(not(target_os = "linux"))]
#[test]
fn reference_executable_refuses_a_non_linux_host_without_initializing_storage() {
    let root = root();
    let output = process::Process::command(&root, &[root.0.as_os_str(), "0".as_ref()]).unwrap();
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    assert!(output.stdout.is_empty(), "{output:?}");
    assert!(
        String::from_utf8(output.stderr)
            .unwrap()
            .contains("forge-cas requires Linux")
    );
    assert!(std::fs::read_dir(&root.0).unwrap().next().is_none());
}

#[cfg(target_os = "linux")]
mod linux {
    #![forbid(unsafe_code)]

    use super::{Arc, cas_dir::Dir, compiler_process, http, process::Process, root};
    use sha2::{Digest, Sha256};
    use std::{
        ffi::OsStr,
        fs::{self, OpenOptions},
        io::{Seek, SeekFrom, Write},
        net::SocketAddrV4,
        os::unix::process::ExitStatusExt,
        path::Path,
        process::{Command, Output},
        thread,
        time::Duration,
    };

    const NORMAL: Duration = Duration::from_secs(10);
    const PROGRESS: Duration = Duration::from_secs(3);
    const HOT_BYTES: usize = 3 * 65536 + 13;
    const HOT_DIGEST: &str = "a436aee5c2c31ae37af2cfd0282e2999e2c1bd683b5e7c90eeec2bc60b456381";

    fn hash(bytes: &[u8]) -> String {
        format!("{:x}", Sha256::digest(bytes))
    }

    fn fixture_bytes() -> Vec<u8> {
        let mut word = 0x9e3779b9u32;
        let mut data = Vec::with_capacity(HOT_BYTES.div_ceil(4) * 4);
        for _ in 0..HOT_BYTES.div_ceil(4) {
            word ^= word << 13;
            word ^= word >> 17;
            word ^= word << 5;
            data.extend(word.to_le_bytes());
        }
        data.truncate(HOT_BYTES);
        assert_eq!(hash(&data), HOT_DIGEST, "independent fixture digest");
        data
    }

    fn command(root: &Arc<Dir>, cache: &Path, args: &[&str]) -> Output {
        let mut argv = vec![cache.as_os_str()];
        argv.extend(args.iter().map(OsStr::new));
        Process::command(root, &argv).expect("bounded forge-cas command")
    }

    fn cli(root: &Arc<Dir>, cache: &Path, args: &[&str], line: &str) {
        let output = command(root, cache, args);
        assert!(output.status.success(), "{args:?}: {output:?}");
        assert!(output.stderr.is_empty(), "{args:?}: {output:?}");
        assert_eq!(output.stdout, format!("{line}\n").as_bytes(), "{args:?}");
    }

    fn refused(output: Output) -> String {
        assert_eq!(output.status.code(), Some(1), "{output:?}");
        assert!(output.stdout.is_empty(), "{output:?}");
        let stderr = String::from_utf8(output.stderr).unwrap();
        assert!(!stderr.is_empty());
        stderr
    }

    fn stop(server: Process, address: SocketAddrV4) {
        let output = server.stop().expect("kill and reap fixture server");
        assert_eq!(output.status.signal(), Some(9), "{output:?}");
        assert_eq!(output.stdout, format!("{address}\n").as_bytes());
        assert!(output.stderr.is_empty(), "{output:?}");
    }

    fn get(address: SocketAddrV4, key: &str, status: u16) -> Vec<u8> {
        let reply = http::request(address, key, None, NORMAL).expect("forge-cas GET");
        assert_eq!(reply.status, status, "{key}");
        if status != 200 {
            assert!(reply.bytes.is_empty(), "{key} returned bytes with {status}");
        }
        reply.bytes
    }

    fn exact(bytes: &[u8], expected: &[u8]) {
        assert_eq!(bytes.len(), expected.len());
        assert_eq!(hash(bytes), hash(expected));
        assert!(
            bytes == expected,
            "payload differs from the independent fixture"
        );
    }

    fn bounded_fixture_file(path: &Path) -> Vec<u8> {
        assert!(path.metadata().unwrap().len() <= 1 << 20);
        fs::read(path).unwrap()
    }

    fn append(path: &Path, bytes: &[u8]) {
        let mut file = OpenOptions::new().append(true).open(path).unwrap();
        file.write_all(bytes).unwrap();
        file.sync_all().unwrap();
    }

    fn run_program(command: &mut Command, dir: &Path) -> Vec<u8> {
        let output =
            compiler_process::output(command.current_dir(dir), Duration::from_secs(15), 4096)
                .expect("bounded compiler or linked program");
        assert!(output.status.success(), "{command:?}: {output:?}");
        output.stdout
    }

    fn compile_object(dir: &Path) -> Vec<u8> {
        fs::write(dir.join("answer.c"), b"int answer(void) { return 42; }\n").unwrap();
        fs::write(
            dir.join("main.c"),
            b"#include <stdio.h>\nint answer(void);\nint main(void) { printf(\"%d\\n\", answer()); return 0; }\n",
        )
        .unwrap();
        let version = run_program(Command::new("cc").arg("--version"), dir);
        assert!(!version.is_empty());
        run_program(
            Command::new("cc").args(["-O2", "-c", "answer.c", "-o", "answer.o"]),
            dir,
        );
        let object = dir.join("answer.o");
        let data = bounded_fixture_file(&object);
        assert!(!data.is_empty());
        fs::remove_file(object).unwrap();
        data
    }

    fn link_restored(dir: &Path) {
        run_program(
            Command::new("cc").args(["main.c", "restored.o", "-o", "check"]),
            dir,
        );
        assert_eq!(
            run_program(&mut Command::new(dir.join("check")), dir),
            b"42\n"
        );
    }

    fn verify_duplicate_put(address: SocketAddrV4, path: &Path, key: &str, bytes: &[u8]) {
        for attempt in 0..2 {
            let before = path.metadata().unwrap().len();
            let reply = http::request(address, key, Some(bytes), NORMAL).expect("forge-cas PUT");
            assert!(
                matches!(reply.status, 200 | 204),
                "PUT returned {}",
                reply.status
            );
            assert!(reply.bytes.is_empty());
            if attempt == 1 {
                assert_eq!(
                    path.metadata().unwrap().len(),
                    before,
                    "duplicate PUT added segment bytes"
                );
            }
        }
    }

    fn concurrent_requests(
        address: SocketAddrV4,
        hot: &[u8],
        cold: &[u8],
        cold_key: &str,
        last: &str,
    ) {
        let mut stalled =
            http::Exchange::start(address, "PUT", last, 3, Duration::from_secs(8)).unwrap();
        stalled.send(b"a").unwrap();
        thread::scope(|scope| {
            let hit = scope.spawn(|| http::request(address, HOT_DIGEST, None, PROGRESS).unwrap());
            let put =
                scope.spawn(|| http::request(address, cold_key, Some(cold), PROGRESS).unwrap());
            let hit = hit.join().unwrap();
            let put = put.join().unwrap();
            assert_eq!(hit.status, 200);
            exact(&hit.bytes, hot);
            assert_eq!(put.status, 200);
            assert!(put.bytes.is_empty());
        });
        let cold_reply = http::request(address, cold_key, None, PROGRESS).unwrap();
        assert_eq!(cold_reply.status, 200);
        exact(&cold_reply.bytes, cold);
        let absent = http::request(address, last, None, PROGRESS).unwrap();
        assert_eq!(
            absent.status, 404,
            "incomplete PUT published before receiving its body"
        );
        assert!(absent.bytes.is_empty());

        stalled.send(b"bc").unwrap();
        let complete = stalled.response().unwrap();
        assert_eq!(complete.status, 200);
        assert!(complete.bytes.is_empty());
        assert_eq!(get(address, last, 200), b"abc");
    }

    #[test]
    fn replay_http_commits_restart_tail_reclamation_and_corruption() {
        let root = root();
        let cache = root.0.join("cache");
        fs::create_dir(&cache).unwrap();
        assert!(
            refused(command(&root, &cache, &["reclaim-tail"]))
                .contains("expected an existing cache")
        );
        assert!(fs::read_dir(&cache).unwrap().next().is_none());

        let path = cache.join("payload.seg");
        let hot = fixture_bytes();
        let object = compile_object(&root.0);
        let object_key = hash(&object);
        let cold = vec![7; 512 << 10];
        let cold_key = hash(&cold);
        let last = hash(b"abc");
        let missing = hash(b"absent");
        let (server, address) = Process::server(&root, &cache).unwrap();
        get(address, &missing, 404);
        verify_duplicate_put(address, &path, HOT_DIGEST, &hot);
        verify_duplicate_put(address, &path, &object_key, &object);
        concurrent_requests(address, &hot, &cold, &cold_key, &last);
        let before_mismatch = path.metadata().unwrap().len();
        let bad = http::request(address, &missing, Some(&hot), NORMAL).unwrap();
        assert!(
            matches!(bad.status, 400 | 422),
            "mismatch returned {}",
            bad.status
        );
        assert!(bad.bytes.is_empty());
        get(address, &missing, 404);
        assert_eq!(path.metadata().unwrap().len(), before_mismatch);
        stop(server, address);

        let tail = b"unpublished";
        append(&path, tail);
        cli(
            &root,
            &cache,
            &["reclaim-tail"],
            &format!("reclaimed_bytes={}", tail.len()),
        );
        assert_eq!(path.metadata().unwrap().len(), before_mismatch);
        cli(&root, &cache, &["reclaim-tail"], "reclaimed_bytes=0");

        let (server, address) = Process::server(&root, &cache).unwrap();
        get(address, &missing, 404);
        exact(&get(address, HOT_DIGEST, 200), &hot);
        let restored = get(address, &object_key, 200);
        exact(&restored, &object);
        fs::write(root.0.join("restored.o"), restored).unwrap();
        exact(&get(address, &cold_key, 200), &cold);
        assert_eq!(get(address, &last, 200), b"abc");
        stop(server, address);

        cli(&root, &cache, &["evict", &last], "evicted=true");
        cli(&root, &cache, &["evict", &last], "evicted=false");
        cli(&root, &cache, &["reclaim-tail"], "reclaimed_bytes=3");
        assert_eq!(path.metadata().unwrap().len(), before_mismatch - 3);

        let (server, address) = Process::server(&root, &cache).unwrap();
        get(address, &last, 404);
        exact(&get(address, HOT_DIGEST, 200), &hot);
        exact(&get(address, &cold_key, 200), &cold);
        stop(server, address);

        // Locate known bytes directly in the stopped segment rather than
        // asking the store or its index to locate the fault.
        let original = bounded_fixture_file(&path);
        let needle = &hot[96..160];
        let mut matches = original
            .windows(needle.len())
            .enumerate()
            .filter(|(_, bytes)| *bytes == needle);
        let (offset, _) = matches.next().expect("known hot bytes in the segment");
        assert!(
            matches.next().is_none(),
            "corruption fixture must locate one extent"
        );
        let mut payload = OpenOptions::new().write(true).open(&path).unwrap();
        payload.seek(SeekFrom::Start(offset as u64)).unwrap();
        payload.write_all(&[needle[0] ^ 1]).unwrap();
        payload.sync_all().unwrap();
        drop(payload);

        let (server, address) = Process::server(&root, &cache).unwrap();
        get(address, HOT_DIGEST, 500);
        exact(&get(address, &cold_key, 200), &cold);
        get(address, &last, 404);
        stop(server, address);
        append(&path, tail);
        let damaged = bounded_fixture_file(&path);
        refused(command(&root, &cache, &["reclaim-tail"]));
        assert_eq!(
            bounded_fixture_file(&path),
            damaged,
            "failed reclaim changed the segment"
        );

        let mut payload = OpenOptions::new().write(true).open(&path).unwrap();
        payload.seek(SeekFrom::Start(offset as u64)).unwrap();
        payload.write_all(&needle[..1]).unwrap();
        payload.sync_all().unwrap();
        drop(payload);
        cli(&root, &cache, &["reclaim-tail"], "reclaimed_bytes=11");
        assert_eq!(bounded_fixture_file(&path), original);
        let (server, address) = Process::server(&root, &cache).unwrap();
        get(address, &last, 404);
        exact(&get(address, HOT_DIGEST, 200), &hot);
        exact(&get(address, &cold_key, 200), &cold);
        stop(server, address);
        link_restored(&root.0);
    }
}
