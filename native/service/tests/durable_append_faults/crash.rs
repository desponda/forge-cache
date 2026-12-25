//! Seeded CAS ledger across two process deaths.
use super::{Blob, Client, RPC, STOP, Service, TestRoot, owner, stop};
use rustix::fs::inotify::{self, CreateFlags, ReadFlags, WatchFlags};
use rustix::io::Errno;
use std::{mem::MaybeUninit, os::unix::process::ExitStatusExt, path::Path, time::Duration};
use tokio::{
    task::JoinSet,
    time::{sleep, timeout},
};
use tonic::{Code, Status};

#[derive(Clone, Copy, Debug)]
enum Cut {
    Payload,
    Index,
    FirstAck,
}

impl Cut {
    fn filename(self) -> Option<&'static str> {
        match self {
            Self::Payload => Some("payload.v1.seg"),
            Self::Index => Some("index.v1.redb"),
            Self::FirstAck => None,
        }
    }
}

async fn modified(notify: &rustix::fd::OwnedFd) {
    let mut buf = [MaybeUninit::uninit(); 256];
    let mut events = inotify::Reader::new(notify, &mut buf);
    timeout(RPC, async {
        loop {
            match events.next() {
                Ok(event) => {
                    assert!(
                        event.events().contains(ReadFlags::MODIFY),
                        "{:?}",
                        event.events()
                    );
                    break;
                }
                Err(Errno::AGAIN) => sleep(Duration::from_millis(2)).await,
                Err(Errno::INTR) => {}
                Err(error) => panic!("fixture inotify read: {error}"),
            }
        }
    })
    .await
    .expect("fixture file modification was not observed");
}

fn kill(mut service: Service) {
    let exit = service.crash(STOP).expect("reap killed fixture");
    assert_eq!(exit.status.signal(), Some(9), "{exit:?}");
}

fn puts(client: &Client, groups: &[&[Blob]]) -> JoinSet<(usize, Result<(), Status>)> {
    let mut tasks = JoinSet::new();
    for (i, group) in groups.iter().enumerate() {
        let client = client.clone();
        let payload: Vec<_> = group
            .iter()
            .map(|blob| Blob {
                digest: blob.digest.clone(),
                data: blob.data.clone(),
            })
            .collect();
        tasks.spawn(async move {
            let items: Vec<_> = payload.iter().collect();
            (i, client.put(&items, Code::Ok).await)
        });
    }
    tasks
}

fn acknowledged(reply: Result<(), Status>) -> bool {
    match reply {
        Ok(()) => true,
        Err(error) if super::disconnected(&error) => false,
        Err(error) => panic!("unexpected reply at SIGKILL: {error}"),
    }
}

async fn trial(root: &TestRoot, dir: &Path, seed: u32, cut: Cut) {
    let mut state = seed;
    let mut blob = |size| {
        Blob::new(
            (0..size)
                .map(|_| {
                    state = state.wrapping_mul(1664525).wrapping_add(1013904223);
                    (state >> 24) as u8
                })
                .collect(),
        )
    };
    let anchors: [_; 8] = std::array::from_fn(|_| blob(16 << 10));
    let candidates: [_; 8] = std::array::from_fn(|_| blob(384 << 10));
    let after = [blob(65_536), blob(560_000)];
    let keys: std::collections::BTreeSet<_> = anchors
        .iter()
        .chain(&candidates)
        .chain(&after)
        .map(|blob| &blob.digest.hash)
        .collect();
    assert_eq!(keys.len(), anchors.len() + candidates.len() + after.len());
    let groups: Vec<&[Blob]> = if matches!(cut, Cut::FirstAck) {
        candidates.iter().map(std::slice::from_ref).collect()
    } else {
        vec![&candidates]
    };

    let (service, client) = owner(root, dir).await;
    let anchor_groups: Vec<_> = anchors.iter().map(std::slice::from_ref).collect();
    let mut writes = puts(&client, &anchor_groups);
    while let Some(joined) = writes.join_next().await {
        joined.unwrap().1.expect("anchor must be acknowledged");
    }
    let watch = cut.filename().map(|name| {
        let fd = inotify::init(CreateFlags::NONBLOCK | CreateFlags::CLOEXEC).unwrap();
        inotify::add_watch(&fd, dir.join(name).as_path(), WatchFlags::MODIFY).unwrap();
        fd
    });
    let mut writes = puts(&client, &groups);
    let mut acks = vec![false; groups.len()];
    if let Some(watch) = watch {
        modified(&watch).await;
    } else {
        let (i, result) = writes.join_next().await.unwrap().unwrap();
        result.expect("first competing singleton must be acknowledged");
        acks[i] = true;
    }
    kill(service);
    while let Some(joined) = writes.join_next().await {
        let (i, reply) = joined.unwrap();
        acks[i] = acknowledged(reply);
    }
    drop(client);

    let anchors: Vec<_> = anchors.iter().collect();
    let later: Vec<_> = after.iter().collect();
    let (service, client) = owner(root, dir).await;
    client.verify(&anchors, &later).await;
    let mut published = Vec::new();
    for (group, ack) in groups.iter().zip(&acks) {
        let items: Vec<_> = group.iter().collect();
        published.push(client.group(&items, ack.then_some(true)).await);
    }
    client
        .put(&later, Code::Ok)
        .await
        .expect("post-crash write");
    kill(service);
    drop(client);

    let (service, client) = owner(root, dir).await;
    client.verify(&anchors, &[]).await;
    client.verify(&later, &[]).await;
    for (group, present) in groups.iter().zip(&published) {
        let items: Vec<_> = group.iter().collect();
        client.group(&items, Some(*present)).await;
    }
    drop(client);
    stop(service);
    eprintln!("seed={seed} cut={cut:?} acknowledged={acks:?} published={published:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn crashes_preserve_acknowledgements_and_whole_batch_visibility() {
    let root = TestRoot::new().unwrap();
    for seed in [42, 43, 44] {
        for cut in [Cut::Payload, Cut::Index, Cut::FirstAck] {
            let dir = root.store(&format!("crash-{seed}-{cut:?}")).unwrap();
            timeout(Duration::from_secs(90), trial(&root, &dir, seed, cut))
                .await
                .unwrap_or_else(|_| panic!("crash trial deadline: {seed} {cut:?}"));
            std::fs::remove_dir_all(dir).expect("remove completed crash fixture");
        }
    }
}
