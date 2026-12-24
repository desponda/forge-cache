use std::net::{Shutdown, TcpStream};
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant};
use tokio::sync::OwnedSemaphorePermit;
use tonic::transport::server::TcpConnectInfo;

const LIMIT: Duration = Duration::from_secs(45);
const CHECK_INTERVAL: Duration = Duration::from_secs(3);

struct Delivery {
    started: Instant,
    permit: Weak<OwnedSemaphorePermit>,
}

#[derive(Clone)]
pub(crate) struct Peer {
    pub address: TcpConnectInfo,
    pending: Arc<Mutex<Vec<Delivery>>>,
}

impl Peer {
    pub fn new(address: TcpConnectInfo) -> Self {
        Self {
            address,
            pending: Arc::default(),
        }
    }

    pub fn track(&self, permit: &Arc<OwnedSemaphorePermit>) {
        // A released permit cannot be revived. Prune on insertion to bound
        // history by the admission pools even at high request rates.
        let mut pending = self.pending.lock().unwrap();
        pending.retain(|entry| entry.permit.strong_count() != 0);
        pending.push(Delivery {
            started: Instant::now(),
            permit: Arc::downgrade(permit),
        });
    }

    fn expired(&self) -> bool {
        self.pending
            .lock()
            .unwrap()
            .iter()
            .any(|entry| entry.started.elapsed() >= LIMIT && entry.permit.strong_count() != 0)
    }

    // A zero-window peer need never poll a body again. Check independently
    // of HTTP/2 progress, with one timer per connection instead of per RPC.
    pub async fn watch(self, socket: Weak<TcpStream>) {
        loop {
            tokio::time::sleep(CHECK_INTERVAL).await;
            let Some(socket) = socket.upgrade() else {
                return;
            };
            if self.expired() {
                match socket.shutdown(Shutdown::Both) {
                    Ok(()) => return,
                    Err(error) if error.kind() == std::io::ErrorKind::NotConnected => return,
                    Err(_) => continue, // Retry on the next tick while delivery is overdue.
                }
            }
        }
    }
}
