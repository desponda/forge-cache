use super::super::{Launch, Pool, Settings};
use super::Worker;
use std::{
    net::{Ipv4Addr, SocketAddr, TcpListener},
    process::{Command, Stdio},
    time::Duration,
};
use tokio::time::{sleep, timeout};

const DEADLINE: Duration = Duration::from_secs(5);

struct Fixture(Pool);

impl Drop for Fixture {
    fn drop(&mut self) {
        for worker in self.0.workers.iter_mut().flatten() {
            worker.kill();
            let _ = worker.child.wait();
        }
    }
}

fn launch() -> Launch {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let SocketAddr::V4(addr) = listener.local_addr().unwrap() else {
        unreachable!()
    };
    Launch {
        executable: "/bin/sh".into(),
        file: Default::default(),
        pin: String::new(),
        addr,
        inode: 0,
        listener,
        settings: Settings {
            env: Vec::new(),
            inventory: false,
            scratch: None,
        },
        scratch: None,
    }
}

impl Fixture {
    async fn start(&mut self, launch: &Launch, slot: usize, announce: bool) -> &mut Worker {
        // The stderr marker follows the complete stdout write. Keep stdin
        // open so the shell blocks without spawning any descendants.
        let child = Command::new(&launch.executable)
            .arg("-c")
            .arg(
                r#"if [ -n "$1" ]; then printf '%s\n' "$1"; fi
                    printf synced >&2
                    read -r hold"#,
            )
            .arg("worker")
            .arg(if announce {
                launch.addr.to_string()
            } else {
                String::new()
            })
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let worker = self.0.workers[slot].insert(Worker::new(slot, child));
        worker.configure().unwrap();
        timeout(DEADLINE, async {
            loop {
                worker.drain_stderr();
                if worker.tail == b"synced" {
                    return;
                }
                assert!(!worker.reap().unwrap());
                sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("worker never reached the pipe barrier");
        worker
    }
}

async fn rollover(slot: usize, announce: bool) {
    let launch = launch();
    let mut fixture = Fixture(Pool::default());
    let sibling = 1 - slot;
    let serving = fixture.start(&launch, sibling, true).await;
    serving.poll(&launch).unwrap();
    assert!(serving.is_ready());
    let replacement = fixture.start(&launch, slot, announce).await;
    let pid = replacement.child.id();
    assert!(!replacement.is_ready());

    // Both events are observable before the next supervisor poll.
    let pool = &mut fixture.0;
    pool.workers[sibling]
        .as_mut()
        .unwrap()
        .kill_and_reap()
        .await
        .unwrap();
    let result = timeout(DEADLINE, pool.wait_replacement(&launch, slot))
        .await
        .expect("supervisor stalled after losing the serving worker");
    if announce {
        let (failed, error) = result.unwrap().expect("sibling exit went unnoticed");
        assert_eq!(failed, sibling);
        assert!(error.to_string().contains("exited unexpectedly"), "{error}");
        let live = pool.workers[slot].as_mut().unwrap();
        assert_eq!(live.child.id(), pid);
        assert!(live.is_ready());
        live.poll(&launch).unwrap();
    } else {
        assert!(result.is_err(), "no worker was ready to take over");
    }
}

#[tokio::test]
async fn queued_readiness_hands_restart_to_the_exited_sibling() {
    for slot in 0..2 {
        rollover(slot, true).await;
    }
}

#[tokio::test]
async fn sibling_exit_before_replacement_readiness_stops_the_pool() {
    for slot in 0..2 {
        rollover(slot, false).await;
    }
}
