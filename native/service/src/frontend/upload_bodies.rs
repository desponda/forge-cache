//! Admission for the shared outbound upload bodies. Returns from transport
//! may add slots concurrently, but every subtraction goes through one gate.

use std::sync::{Arc, Mutex};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

pub(super) struct UploadBodies {
    admission: Mutex<()>,
    slots: Arc<Semaphore>,
}

impl UploadBodies {
    pub(super) fn new(capacity: usize) -> Self {
        Self {
            admission: Mutex::new(()),
            slots: Arc::new(Semaphore::new(capacity)),
        }
    }

    pub(super) fn available_permits(&self) -> usize {
        self.slots.available_permits()
    }

    pub(super) fn owns(&self, permit: &OwnedSemaphorePermit) -> bool {
        Arc::ptr_eq(permit.semaphore(), &self.slots)
    }

    pub(super) fn try_acquire(&self) -> Option<OwnedSemaphorePermit> {
        self.admit(0, |slots| slots.clone().try_acquire_owned().ok())
    }

    pub(super) fn try_reserve(&self, leave_free: usize) -> Option<OwnedSemaphorePermit> {
        self.admit(leave_free + 1, |slots| {
            slots.clone().try_acquire_owned().ok()
        })
    }

    fn admit(
        &self,
        minimum: usize,
        take: impl FnOnce(&Arc<Semaphore>) -> Option<OwnedSemaphorePermit>,
    ) -> Option<OwnedSemaphorePermit> {
        // No channel creation or waiting for permits under this gate.
        let _guard = self.admission.lock().ok()?;
        if minimum != 0 && self.available_permits() < minimum {
            return None;
        }
        take(&self.slots)
    }

    #[cfg(test)]
    pub(super) fn try_acquire_many(&self, count: u32) -> Option<OwnedSemaphorePermit> {
        self.admit(count as usize, |slots| {
            slots.clone().try_acquire_many_owned(count).ok()
        })
    }

    #[cfg(test)]
    pub(super) async fn wait_for_available(&self, count: usize) {
        // This observes release without introducing a second acquisition path.
        while self.available_permits() < count {
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::TryLockError;

    #[test]
    fn upload_reserve_gate_excludes_other_admissions_between_check_and_take() {
        let pool = Arc::new(UploadBodies::new(4));
        let observer = pool.clone();
        let first_foreground = observer.try_acquire().unwrap();
        let copy = pool
            .admit(3, |slots| {
                assert!(matches!(
                    observer.admission.try_lock(),
                    Err(TryLockError::WouldBlock)
                ));
                assert_eq!(observer.available_permits(), 3);
                let copy = slots.clone().try_acquire_owned().unwrap();
                assert_eq!(observer.available_permits(), 2);
                Some(copy)
            })
            .unwrap();
        let remaining_foreground = observer.try_acquire_many(2).unwrap();
        assert_eq!(pool.available_permits(), 0);
        drop((first_foreground, copy, remaining_foreground));
        assert_eq!(pool.available_permits(), 4);
    }

    #[test]
    fn upload_reserve_refuses_before_taking_a_slot_when_foreground_arrives_first() {
        let pool = UploadBodies::new(4);
        let foreground = pool.try_acquire_many(3).unwrap();
        assert!(
            pool.admit(3, |_| panic!("protected copy tried to take the last slot"))
                .is_none()
        );
        assert!(pool.try_reserve(2).is_none());
        let last = pool.try_acquire().unwrap();
        assert_eq!(pool.available_permits(), 0);
        drop((foreground, last));
        assert_eq!(pool.available_permits(), 4);
    }
}
