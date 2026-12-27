//! Offline one-copy replacement and strict reopen through the public CLI.
#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

#[allow(dead_code)]
#[path = "../examples/forge-verify/process.rs"]
mod process;
#[allow(dead_code)]
mod support;
#[allow(dead_code, clippy::doc_lazy_continuation)]
mod wire {
    tonic::include_proto!("api");
}
mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}
#[allow(dead_code)]
#[path = "cluster_contract/wire_client.rs"]
mod wire_client;

use sha2::{Digest, Sha256};
use std::{
    fs,
    path::Path,
    process::{Command, Output},
    time::Duration,
};
use support::{Service, TestRoot};
use tonic::Code;
use wire_client::{Blob, Client};

const WAIT: Duration = Duration::from_secs(10);
const RPC: Duration = Duration::from_secs(5);
const ROSTER: &str = "placement.v1";

fn cli(verb: &str) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    command
        .env_clear()
        .env("TOKIO_WORKER_THREADS", "2")
        .arg(verb);
    command
}

fn run(command: &mut Command) -> Output {
    process::output(command, WAIT, 8192).expect("bounded fixture CLI")
}

fn success(output: Output) -> Vec<u8> {
    assert!(output.status.success(), "{output:?}");
    output.stdout
}

fn refusal(output: Output) -> Vec<u8> {
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    assert!(
        output.stdout.is_empty(),
        "unexpected success receipt: {output:?}"
    );
    assert!(!output.stderr.is_empty(), "{output:?}");
    output.stderr
}

fn prepare(dir: &Path) -> String {
    let output = success(run(cli("prepare-member").arg(dir)));
    let text = String::from_utf8(output).unwrap();
    let pin = text.strip_suffix('\n').expect("one newline-terminated pin");
    assert_eq!(pin.len(), 64);
    assert!(
        pin.bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
    );
    assert!(pin.bytes().any(|byte| byte != b'0'));
    pin.to_owned()
}

fn owner(root: &TestRoot, dir: &Path, port: u16) -> Service {
    let mut command = root.owner(dir, port);
    command
        .env("TOKIO_WORKER_THREADS", "2")
        .env("FORGE_REQUIRE_EXISTING_STORE", "1")
        .env("FORGE_PREFILL_SOURCE", "1");
    root.start(command, WAIT).expect("prepared owner ready")
}

fn router(root: &TestRoot, dir: &Path) -> Service {
    let mut command = cli("disposable-router");
    command.arg(dir).arg("0");
    root.start(command, WAIT).expect("cold authority ready")
}

fn stop(service: &mut Service) {
    let exit = service
        .terminate(WAIT)
        .expect("stop and reap fixture process");
    assert!(exit.status.success(), "{exit:?}");
}

fn sha(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn checksummed(body: &str) -> String {
    format!("{body}sha256 {}\n", sha(body.as_bytes()))
}

#[test]
fn disposable_replace_rejects_noncanonical_arguments_before_open() {
    let root = TestRoot::new().unwrap();
    let missing = root.path().join("missing-authority");
    let dir = missing.to_str().unwrap();
    let hash = "a".repeat(64);
    let old = "b".repeat(64);
    let new = "c".repeat(64);
    let valid = [dir, "1", &hash, "0", &old, &new];
    let missing_error = refusal(run(cli("disposable-replace").args(valid)));
    let bad = |args: &[&str]| {
        let diagnostic = refusal(run(cli("disposable-replace").args(args)));
        assert_ne!(
            diagnostic, missing_error,
            "reached missing authority for {args:?}"
        );
        assert!(!missing.exists(), "created authority for {args:?}");
    };

    bad(&[]);
    bad(&valid[..valid.len() - 1]);
    let mut extra = valid.to_vec();
    extra.push("extra");
    bad(&extra);

    let uppercase = "A".repeat(64);
    let nonhex = "g".repeat(64);
    let zero_pin = "0".repeat(64);
    for (index, cases) in [
        (
            1,
            &["0", "-1", "01", "+1", " 1", "258", "18446744073709551616"][..],
        ),
        (2, &["", "abc", &uppercase, &nonhex][..]),
        (3, &["-1", "00", "+0", "8", "18446744073709551616"][..]),
        (4, &["abc", &uppercase, &nonhex, &zero_pin][..]),
        (5, &["abc", &uppercase, &nonhex, &zero_pin][..]),
    ] {
        for &operand in cases {
            let mut args = valid;
            args[index] = operand;
            bad(&args);
        }
    }
}

// The child joins below are synchronous. Leave a runtime worker free to
// drain the client transport after dropping its last handle.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn disposable_replace_cold_reopen_preserves_the_new_pin_and_refill() {
    let root = TestRoot::new().unwrap();
    let action = root.store("authority").unwrap();
    let old_dir = root.store("old").unwrap();
    let new_dir = root.store("new").unwrap();
    let old_pin = prepare(&old_dir);
    let new_pin = prepare(&new_dir);
    assert_ne!(old_pin, new_pin);

    let mut original = owner(&root, &old_dir, 0);
    let port = original.ready.address.port();
    success(run(cli("disposable-init")
        .arg(&action)
        .arg(port.to_string())));
    let file = action.join(ROSTER);
    let predecessor_body = format!("forge-disposable-sha256-v1\n{port} {old_pin}\n");
    let predecessor = fs::read(&file).unwrap();
    assert_eq!(predecessor, checksummed(&predecessor_body).as_bytes());
    let exact_digest = sha(&predecessor);
    let replacement = || {
        let mut command = cli("disposable-replace");
        command
            .arg(&action)
            .args(["1", &exact_digest, "0", &old_pin, &new_pin]);
        command
    };
    let successor = checksummed(&format!(
        "forge-disposable-sha256-v2 2\n{port} {new_pin}\nretired 0 {old_pin}\n"
    ));

    let lost = Blob::new(b"only the original volume has these bytes");
    let mut server = router(&root, &action);
    let client = Client::new(&server);
    assert_eq!(client.upload(&lost).await.unwrap(), lost.data.len() as i64);
    drop(client);
    stop(&mut server);
    stop(&mut original);

    let mut candidate = owner(&root, &new_dir, port);
    assert_eq!(candidate.ready.address.port(), port);
    fs::write(&file, successor.as_bytes()).unwrap();
    refusal(run(cli("disposable-capacity").arg(&action)));
    assert_eq!(fs::read(&file).unwrap(), successor.as_bytes());
    fs::write(&file, &predecessor).unwrap();

    for (name, value) in [
        ("FORGE_DIRECTORY_OUTPUTS", "1"),
        ("FORGE_MIRROR_ACKS", "2"),
        ("FORGE_REQUIRE_EXISTING_STORE", "1"),
        ("FORGE_TEST_DISPOSABLE_REPLACE", "1"),
    ] {
        refusal(run(replacement().env(name, value)));
        assert_eq!(fs::read(&file).unwrap(), predecessor);
    }

    // The checksum line authenticates the body. The operator fence
    // identifies the whole file, including that line and the final LF.
    refusal(run(cli("disposable-replace").arg(&action).args([
        "1",
        &sha(predecessor_body.as_bytes()),
        "0",
        &old_pin,
        &new_pin,
    ])));
    assert_eq!(fs::read(&file).unwrap(), predecessor);
    success(run(&mut replacement()));
    assert_eq!(fs::read(&file).unwrap(), successor.as_bytes());

    let mut server = router(&root, &action);
    let client = Client::new(&server);
    client.read(&[&lost], &[Code::NotFound]).await;
    assert_eq!(client.upload(&lost).await.unwrap(), lost.data.len() as i64);
    drop(client);
    stop(&mut server);
    success(run(&mut replacement()));
    assert_eq!(fs::read(&file).unwrap(), successor.as_bytes());
    stop(&mut candidate);

    fs::write(&file, &predecessor).unwrap();
    refusal(run(cli("disposable-capacity").arg(&action)));
    assert_eq!(fs::read(&file).unwrap(), predecessor);
    fs::write(&file, successor.as_bytes()).unwrap();

    // The old volume still has valid bytes. Its pin must fail closed.
    let mut retired = owner(&root, &old_dir, port);
    let mut server = router(&root, &action);
    let client = Client::new(&server);
    assert_eq!(
        client.find(&[&lost]).await.unwrap_err().code(),
        Code::Unavailable
    );
    drop(client);
    stop(&mut server);
    stop(&mut retired);

    let mut candidate = owner(&root, &new_dir, port);
    let mut server = router(&root, &action);
    let client = Client::new(&server);
    client.read(&[&lost], &[Code::Ok]).await;
    drop(client);
    stop(&mut server);
    stop(&mut candidate);
    assert_eq!(fs::read(&file).unwrap(), successor.as_bytes());
}
