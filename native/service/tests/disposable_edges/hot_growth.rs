//! A verified alternate read can warm one live edge after cutover.
use super::*;
use placement_oracle::Placement;
use serde_json::Value;
use sha2::{Digest as _, Sha256};
use std::{
    fs::File,
    io::{BufRead as _, BufReader},
};

fn receipt(command: &mut Command) -> Value {
    let text = setup(command);
    let line = text
        .strip_suffix('\n')
        .expect("LF-terminated growth report");
    assert!(!line.contains('\n'), "{text:?}");
    serde_json::from_str(line).expect("one growth report")
}

fn has_socket_to(remote: &str) -> bool {
    let mut table = BufReader::new(File::open("/proc/net/tcp").unwrap());
    let mut row = String::new();
    for _ in 0..65_536 {
        row.clear();
        if table.by_ref().take(1024).read_line(&mut row).unwrap() == 0 {
            return false;
        }
        assert!(row.ends_with('\n'), "incomplete fixture socket row");
        let mut fields = row.split_ascii_whitespace();
        if fields.nth(2) == Some(remote) && fields.nth(6).expect("socket inode") != "0" {
            return true;
        }
    }
    panic!("fixture socket scan exceeded its row bound");
}

async fn exercise() {
    let Shards {
        root,
        layout,
        cas: [old, other],
        actions,
        ..
    } = start_shards();
    let state = root.path().join("live");
    let next_dir = root.store("new-owner").unwrap();
    let next_pin = prepare(&next_dir);
    let [next_socket] = restart_ports::reserve().unwrap();
    let next_port = restart_ports::release(next_socket);
    let next = owner(&root, &next_dir, next_port);

    let base = Placement::initial(2).unwrap();
    let target = base.append(1).unwrap();
    let [moved, fresh] = ["retained alternate", "new primary"].map(|label| {
        for nonce in 0..128 {
            let bytes = format!("live RAM {label} {nonce}");
            let key = Sha256::digest(bytes.as_bytes()).into();
            if base.route(&key) == 0 && target.route(&key) == 2 {
                return Blob::new(bytes.as_bytes());
            }
        }
        panic!("no moving fixture digest for {label}");
    });
    let key = digest(b"live RAM action with an alternate-only output");
    let action = action_result(&[&moved], None);
    let seeder = edge(&root, &layout);
    let seed = Client::new(&seeder);
    seed.put(&[&moved]).await;
    assert_eq!(seed.update(&key, &action).await.unwrap(), action);
    drop(seed);
    stop(seeder);

    let cli = |verb| fleet_command(verb, &layout, &state);
    setup(&mut cli("init"));
    let start_edge = || {
        let mut cmd = cli("edge");
        cmd.arg("0")
            .env("FORGE_FRONTEND_RAM_BYTES", "65536")
            .env("FORGE_FRONTEND_RAM_ADMISSION", "second-hit")
            .env("FORGE_FRONTEND_RAM_COALESCE", "1");
        root.start(cmd, START).expect("RAM-enabled live edge")
    };
    let hot = start_edge();
    let cold = start_edge();
    assert_ne!(hot.ready.address, cold.ready.address);
    let [warm, peer] = [&hot, &cold].map(Client::new);
    let mut expected = receipt(cli("prepare").arg(format!("{next_port}={next_pin}")));
    assert_eq!(expected["phase"], "prepared");
    assert_eq!(expected["original_owners"], 2);
    assert_eq!(expected["target_owners"], 3);
    assert_eq!(expected["moved_buckets"], 21845);
    let stage = expected["stage_sha256"].as_str().expect("prepared stage");
    let active = receipt(cli("activate").arg(stage));
    expected["phase"] = Value::from("active");
    assert_eq!(active, expected);

    // The confirmed active route writes to the new primary. Only the old
    // owner has the seeded digest, so both warmups must use its alternate.
    let primary = Client::new(&next);
    warm.put(&[&fresh]).await;
    Client::new(&old)
        .read(&[&moved, &fresh], &[Code::Ok, Code::NotFound])
        .await;
    primary
        .read(&[&moved, &fresh], &[Code::NotFound, Code::Ok])
        .await;
    warm.read(&[&moved], &[Code::Ok]).await;
    warm.stream(&moved, 0, 0, Code::Ok).await;
    warm.missing(&[&moved, &fresh], &[]).await;
    warm.complete(&moved).await;
    assert_eq!(warm.action(&key).await.unwrap(), action);

    let alternate = format!("0100007F:{:04X}", old.ready.address.port());
    lose(old).await;
    // Wait for the warmed edge's old transport to close before asking for
    // exact miss codes. The next call must dial the now-closed listener.
    timeout(RPC, async {
        while has_socket_to(&alternate) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("stopped alternate transport did not drain");

    warm.read(&[&moved, &fresh], &[Code::Ok; 2]).await;
    warm.stream(&moved, 4, 11, Code::Ok).await;
    warm.missing(&[&moved, &fresh], &[&moved]).await;
    assert_eq!(warm.query(&moved).await.unwrap_err().code(), Code::NotFound);
    miss(&warm, &key).await;
    warm.complete(&fresh).await;
    peer.read(&[&moved, &fresh], &[Code::NotFound, Code::Ok])
        .await;
    peer.stream(&moved, 4, 11, Code::NotFound).await;
    primary
        .read(&[&moved, &fresh], &[Code::NotFound, Code::Ok])
        .await;

    drop((warm, peer, primary));
    for service in [hot, cold, other, next].into_iter().chain(actions) {
        stop(service);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn disposable_live_ram_retains_an_alternate_after_owner_loss() {
    timeout(Duration::from_secs(90), exercise())
        .await
        .expect("live edge RAM growth fixture deadline");
}
