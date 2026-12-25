use std::net::{Shutdown, TcpStream};
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant};
use tokio::sync::OwnedSemaphorePermit;
use tonic::transport::server::TcpConnectInfo;

const LIMIT: Duration = Duration::from_secs(45);
pub(crate) const CHECK_INTERVAL: Duration = Duration::from_secs(3);

struct Delivery {
    started: Instant,
    permit: Weak<OwnedSemaphorePermit>,
}

#[derive(Default)]
pub(crate) struct Pending(Vec<Delivery>);

#[derive(Clone)]
pub(crate) struct Peer {
    pub address: TcpConnectInfo,
    pending: Arc<Mutex<Pending>>,
}

impl Peer {
    pub fn new(address: TcpConnectInfo) -> Self {
        Self {
            address,
            pending: Arc::default(),
        }
    }

    pub fn track(&self, permit: &Arc<OwnedSemaphorePermit>) {
        self.pending.lock().unwrap().track(permit);
    }

    // A zero-window peer need never poll a body again. Check independently
    // of HTTP/2 progress, with one timer per connection instead of per RPC.
    pub async fn watch(self, socket: Weak<TcpStream>) {
        loop {
            tokio::time::sleep(CHECK_INTERVAL).await;
            let Some(socket) = socket.upgrade() else {
                return;
            };
            if self.pending.lock().unwrap().expired() {
                match socket.shutdown(Shutdown::Both) {
                    Ok(()) => return,
                    Err(error) if error.kind() == std::io::ErrorKind::NotConnected => return,
                    Err(_) => continue, // Retry on the next tick while delivery is overdue.
                }
            }
        }
    }
}

impl Pending {
    pub fn track(&mut self, permit: &Arc<OwnedSemaphorePermit>) {
        // A released permit cannot be revived. Prune on insertion to bound
        // history by the admission pools even at high request rates.
        let pending = &mut self.0;
        pending.retain(|entry| entry.permit.strong_count() != 0);
        pending.push(Delivery {
            started: Instant::now(),
            permit: Arc::downgrade(permit),
        });
    }

    pub fn is_live(&self) -> bool {
        self.0.iter().any(|entry| entry.permit.strong_count() != 0)
    }

    pub fn expired(&self) -> bool {
        self.0
            .iter()
            .any(|entry| entry.started.elapsed() >= LIMIT && entry.permit.strong_count() != 0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::sync::Semaphore;

    fn acquire(pool: &Arc<Semaphore>) -> Arc<OwnedSemaphorePermit> {
        Arc::new(pool.clone().try_acquire_owned().unwrap())
    }

    #[test]
    fn overdue_delivery_expires_only_while_a_permit_owner_remains() {
        let pool = Arc::new(Semaphore::new(1));
        let mut pending = Pending::default();
        let body = acquire(&pool);
        pending.track(&body);
        assert!(!pending.expired());
        let queued_data = body.clone();
        pending.0[0].started -= LIMIT;
        assert!(pending.expired());
        drop(body);
        assert!(pending.expired());
        drop(queued_data);
        assert!(!pending.expired());
        assert_eq!(pool.available_permits(), 1);
    }

    #[test]
    fn mixed_traffic_prunes_finished_deliveries_without_refreshing_stalls() {
        let pools = [4, 8, 4].map(|n| Arc::new(Semaphore::new(n)));
        let mut pending = Pending::default();
        let [unary, read, upload] = pools.each_ref().map(acquire);
        for permit in [&unary, &read, &upload] {
            pending.track(permit);
        }
        pending.0[1].started -= LIMIT;
        for pool in pools.iter().cycle().take(1024) {
            let transient = acquire(pool);
            pending.track(&transient);
            assert_eq!(pending.0.len(), 4);
            assert!(pending.expired());
        }
        drop(read);
        assert!(!pending.expired());
        let next = acquire(&pools[1]);
        pending.track(&next);
        assert_eq!(pending.0.len(), 3);
        assert!(!pending.expired());
    }
}
