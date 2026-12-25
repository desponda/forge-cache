use super::*;
use crate::cas_dir::Dir;
use std::{
    fs,
    future::{pending, poll_fn},
    sync::mpsc,
    task::Poll,
};
use tokio::{io::AsyncWriteExt, sync::oneshot};

#[tokio::test]
async fn control_end_while_plan_is_waiting_releases_the_placement_guard() {
    for extra_input in [false, true] {
        let dir = Dir::new();
        let root = &dir.0;
        fs::write(root.join("placement.v1"), b"base").unwrap();
        fs::write(root.join("members.v1"), b"old generation").unwrap();
        let (mut server, caller) = UnixStream::pair().unwrap();
        let guard = members::lock(root, false).unwrap();
        let (entered, waiting) = oneshot::channel();
        let blocked = async move {
            let _guard = guard;
            entered.send(()).unwrap();
            pending::<Result<()>>().await
        };
        let disconnect = async move {
            let mut caller = caller;
            waiting.await.unwrap();
            assert!(members::lock(root, false).is_err());
            if extra_input {
                caller.write_all(b"x").await.unwrap();
                Some(caller)
            } else {
                drop(caller);
                None
            }
        };

        let (result, _caller) = timeout(Duration::from_secs(2), async {
            tokio::join!(await_inventory_plan(&mut server, blocked), disconnect)
        })
        .await
        .expect("cancel planning without waiting for inventory work");
        assert_eq!(result.unwrap_err().to_string(), CONTROL_END);
        let _retry_guard =
            members::lock(root, false).expect("subsequent operation can take the fence");
        assert_eq!(
            fs::read(root.join("members.v1")).unwrap(),
            b"old generation"
        );
        assert!(!root.join("members.pending").exists());
    }
}

#[tokio::test]
async fn a_disconnected_caller_still_joins_a_running_placement_load() {
    let dir = Dir::new();
    let root = &dir.0;
    fs::write(root.join("placement.v1"), b"base").unwrap();
    let (mut server, caller) = UnixStream::pair().unwrap();
    let guard = members::lock(root, false).unwrap();
    let (entered, running) = oneshot::channel();
    let (release, held) = mpsc::channel();
    let load = tokio::task::spawn_blocking(move || {
        entered.send(()).unwrap();
        held.recv_timeout(Duration::from_secs(4)).unwrap();
        Ok(guard)
    });

    timeout(Duration::from_secs(2), async {
        running.await.unwrap();
        drop(caller);
        server.readable().await.unwrap();
        let plan = await_placement_load(&mut server, load);
        tokio::pin!(plan);
        poll_fn(|cx| {
            assert!(plan.as_mut().poll(cx).is_pending(), "load was detached");
            Poll::Ready(())
        })
        .await;
        assert!(members::lock(root, false).is_err());
        release.send(()).unwrap();
        assert_eq!(plan.await.unwrap_err().to_string(), CONTROL_END);
    })
    .await
    .expect("blocking placement fixture deadline");
    let _retry_guard = members::lock(root, false).expect("blocking job still owns the guard");
}
