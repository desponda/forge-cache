use std::{num::NonZeroU64, time::Duration};
use tokio::time::{Instant, sleep_until};

const RATE: NonZeroU64 = NonZeroU64::new(32 << 20).unwrap();
const BURST: Duration = Duration::from_millis(4);

// One foreground turn can span many tiny objects. Bound its frequency
// by elapsed time rather than adding a fixed delay to every key.
pub(super) fn writer_turn(next: &mut Instant, now: Instant, busy: bool) -> Option<Instant> {
    if !busy || now < *next {
        return None;
    }
    *next = now + Duration::from_millis(250);
    Some(now + Duration::from_millis(75))
}

/// Accumulate at most a short interval of credit for logical bytes and per-key
/// work. One walker uses this budget across every group and inventory page.
pub(super) struct Pacer {
    rate: NonZeroU64,
    burst: Duration,
    full_at: Instant,
}

impl Pacer {
    pub(super) fn new() -> Self {
        Self {
            rate: RATE,
            burst: BURST,
            full_at: Instant::now(),
        }
    }

    pub(super) async fn admit<T, E>(
        &mut self,
        bytes: u64,
        reserve: impl Future<Output = Result<T, E>>,
    ) -> Result<T, E> {
        let cost = self.cost(bytes);
        let now = Instant::now();
        let ready = self.ready_at(now, cost);
        if ready > now {
            sleep_until(ready).await;
        }
        // Do not hold a transfer slot during pacing. Charge at actual admission
        // so a late wakeup or permit wait cannot bank an oversized dispatch.
        let permit = reserve.await?;
        self.spend(Instant::now(), cost);
        Ok(permit)
    }

    fn cost(&self, bytes: u64) -> Duration {
        // Inventory bounds the size to one object. Keep the previous per-key
        // and byte charges, so tiny payloads still consume work credit.
        Duration::from_micros(1000 + (bytes * 1_000_000).div_ceil(self.rate.get()))
    }

    fn ready_at(&self, now: Instant, cost: Duration) -> Instant {
        let debt = self.full_at.saturating_duration_since(now);
        now + (debt + cost).saturating_sub(self.burst)
    }

    fn spend(&mut self, now: Instant, cost: Duration) {
        // An oversized key waits for the excess before dispatch, then spends
        // a full bucket. Credit after any successful dispatch stays bounded.
        self.full_at = self.full_at.max(now) + cost.min(self.burst);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{cell::Cell, future::poll_fn, pin::pin, task::Poll};

    #[test]
    fn writer_turns_follow_elapsed_time_even_with_continuous_pressure() {
        let start = Instant::now();
        let mut next = start;
        assert_eq!(writer_turn(&mut next, start, false), None);
        let mut pauses = 0;
        // Four turns across a second, even if a new object is eligible
        // every millisecond. Idle time never banks future pauses.
        for ms in 0..1000 {
            let now = start + Duration::from_millis(ms);
            if let Some(until) = writer_turn(&mut next, now, true) {
                assert_eq!(ms, pauses * 250);
                assert_eq!(until - now, Duration::from_millis(75));
                pauses += 1;
            }
        }
        assert_eq!(pauses, 4);
        let late = start + Duration::from_secs(30);
        assert_eq!(
            writer_turn(&mut next, late, true),
            Some(late + Duration::from_millis(75))
        );
        assert_eq!(
            writer_turn(&mut next, late + Duration::from_millis(249), true),
            None
        );
    }

    #[test]
    fn tiny_keys_share_one_burst_with_no_banked_idle_credit() {
        let mut pacer = Pacer::new();
        let tiny = pacer.cost(1);
        assert_eq!(tiny, Duration::from_micros(1001));
        for idle in [Duration::ZERO, Duration::from_secs(3)] {
            let now = pacer.full_at + idle;
            for _ in 0..3 {
                assert_eq!(pacer.ready_at(now, tiny), now);
                pacer.spend(now, tiny);
            }
            assert_eq!(pacer.ready_at(now, tiny), now + Duration::from_micros(4));
        }
    }

    #[test]
    fn low_rate_prepays_oversized_keys_even_after_a_late_wakeup() {
        let now = Instant::now();
        let mut pacer = Pacer {
            rate: NonZeroU64::new(1000).unwrap(),
            burst: BURST,
            full_at: now,
        };
        let large = pacer.cost(20);
        assert_eq!(pacer.ready_at(now, large), now + Duration::from_millis(17));
        let dispatched = now + Duration::from_millis(100);
        pacer.spend(dispatched, large);
        assert_eq!(
            pacer.ready_at(dispatched, pacer.cost(1)),
            dispatched + Duration::from_millis(2)
        );
        assert_eq!(
            pacer.ready_at(dispatched, large),
            dispatched + Duration::from_millis(21)
        );
    }

    #[test]
    fn maximum_large_object_prepays_at_the_default_logical_rate() {
        let mut pacer = Pacer::new();
        let size = forge_service::store::LARGE_OBJECT_LIMIT as u64;
        let cost = pacer.cost(size);
        // 128 MiB at 32 MiB/s, plus one millisecond for the key.
        assert_eq!(cost, Duration::from_millis(4001));

        let start = pacer.full_at;
        let first = pacer.ready_at(start, cost);
        assert_eq!(first - start, Duration::from_millis(3997));

        // Admission can wait after the pacing timer. That extra delay
        // must not let the next maximum-size object dispatch early.
        let admitted = first + Duration::from_secs(2);
        pacer.spend(admitted, cost);
        let second = pacer.ready_at(admitted, cost);
        assert_eq!(second - admitted, Duration::from_millis(4001));

        pacer.spend(second, cost);
        let idle = second + Duration::from_secs(60);
        assert_eq!(
            pacer.ready_at(idle, cost) - idle,
            Duration::from_millis(3997)
        );
    }

    #[test]
    fn every_dispatch_window_stays_within_its_work_budget() {
        let mut now = Instant::now();
        let mut pacer = Pacer {
            rate: NonZeroU64::new(1000).unwrap(),
            burst: BURST,
            full_at: now,
        };
        let sizes = [0, 1, 2, 3, 4, 5, 12, 0, 1, 2, 3, 16, 3, 1, 4, 0];
        let grants = sizes.map(|bytes| {
            let cost = pacer.cost(bytes);
            now = pacer.ready_at(now, cost);
            // Simulate an irregular inventory or admission stall.
            if bytes == 3 {
                now += Duration::from_millis(11);
            }
            pacer.spend(now, cost);
            now
        });
        for first in 0..sizes.len() {
            let mut spent = Duration::ZERO;
            let opening_credit = Duration::from_millis((sizes[first] + 1).max(4));
            for last in first..sizes.len() {
                spent += Duration::from_millis(sizes[last] + 1);
                assert!(spent <= opening_credit + (grants[last] - grants[first]));
            }
        }
    }

    #[test]
    fn zero_burst_requires_full_prepayment_and_empty_objects_have_a_cost() {
        let mut pacer = Pacer::new();
        pacer.burst = Duration::ZERO;
        let start = pacer.full_at;
        let empty = pacer.cost(0);
        assert_eq!(empty, Duration::from_millis(1));
        let first = pacer.ready_at(start, empty);
        assert_eq!(first, start + Duration::from_millis(1));
        pacer.spend(first, empty);
        assert_eq!(
            pacer.ready_at(first, empty),
            start + Duration::from_millis(2)
        );
    }

    #[tokio::test]
    async fn cancellation_while_pacing_does_not_reserve_or_spend() {
        let mut pacer = Pacer::new();
        pacer.rate = NonZeroU64::MIN;
        let initial = pacer.full_at;
        let reserved = Cell::new(false);
        {
            let reserve = async {
                reserved.set(true);
                Ok::<(), ()>(())
            };
            let mut admit = pin!(pacer.admit(16 << 20, reserve));
            poll_fn(|cx| {
                assert!(admit.as_mut().poll(cx).is_pending());
                Poll::Ready(())
            })
            .await;
        }
        assert!(!reserved.get());
        assert_eq!(pacer.full_at, initial);
    }

    #[tokio::test]
    async fn cancelled_or_failed_reservation_does_not_spend() {
        let mut pacer = Pacer::new();
        let initial = pacer.full_at;
        let polled = Cell::new(false);
        {
            let reserve = poll_fn(|_| {
                polled.set(true);
                Poll::<Result<(), ()>>::Pending
            });
            let mut admit = pin!(pacer.admit(1, reserve));
            poll_fn(|cx| {
                assert!(admit.as_mut().poll(cx).is_pending());
                Poll::Ready(())
            })
            .await;
        }
        assert!(polled.get());
        assert_eq!(pacer.full_at, initial);
        assert_eq!(pacer.admit(1, async { Err::<(), _>(()) }).await, Err(()));
        assert_eq!(pacer.full_at, initial);
        pacer.admit(1, async { Ok::<(), ()>(()) }).await.unwrap();
        assert!(pacer.full_at >= initial + pacer.cost(1));
    }
}
