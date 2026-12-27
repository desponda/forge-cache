use super::{Outcome, Sample};
use crate::{
    Result,
    workload::{Blob, Client},
};
use std::{sync::Arc, time::Duration};
use tokio::{
    task::JoinSet,
    time::{Instant, sleep_until, timeout_at},
};

const SLOTS: usize = 800;
const PERIOD: Duration = Duration::from_millis(10);
const MAX_ACTIVE: usize = 8;
const DEADLINE: Duration = Duration::from_secs(1);

pub(super) async fn run(client: Client, blob: Arc<Blob>, start: Instant) -> Result<Vec<Sample>> {
    let mut samples = Vec::with_capacity(SLOTS);
    let mut jobs = JoinSet::new();
    for index in 0..SLOTS {
        let due = slot_due(start, index);
        let next_due = due + PERIOD;
        let timer = sleep_until(due);
        tokio::pin!(timer);
        loop {
            // Reap completed reads before deciding whether this slot has capacity.
            tokio::select! {
                biased;
                Some(result) = jobs.join_next() => {
                    samples.push(result?);
                }
                () = &mut timer => break,
            }
        }
        let now = Instant::now();
        if let Some(outcome) = skip(now, next_due, jobs.len()) {
            samples.push(skipped(start, index, now, outcome));
            continue;
        }
        jobs.spawn(read(client.clone(), Arc::clone(&blob), start, index, due));
    }
    while let Some(result) = jobs.join_next().await {
        samples.push(result?);
    }
    sleep_until(slot_due(start, SLOTS)).await;
    samples.sort_unstable_by_key(|sample| sample.index);
    Ok(samples)
}

async fn read(
    mut client: Client,
    blob: Arc<Blob>,
    start: Instant,
    index: usize,
    due: Instant,
) -> Sample {
    let issued = Instant::now();
    // The task itself may first run after the slot has expired.
    if issued >= due + PERIOD {
        return skipped(start, index, issued, Outcome::Late);
    }

    let deadline = due + DEADLINE;
    let verified = timeout_at(deadline, blob.read(&mut client, 0..blob.size))
        .await
        .ok()
        .map(|result| result.is_ok());
    let finished = Instant::now();
    Sample {
        index,
        issued_ns: Some(elapsed_ns(start, issued)),
        finished_ns: elapsed_ns(start, finished),
        outcome: outcome(finished, deadline, verified),
    }
}

fn slot_due(start: Instant, index: usize) -> Instant {
    start + PERIOD * index as u32
}

fn skip(now: Instant, next_due: Instant, active: usize) -> Option<Outcome> {
    if now >= next_due {
        Some(Outcome::Late)
    } else if active >= MAX_ACTIVE {
        Some(Outcome::Busy)
    } else {
        None
    }
}

fn outcome(finished: Instant, deadline: Instant, verified: Option<bool>) -> Outcome {
    // A ready future can finish its byte verification after the deadline.
    match (finished < deadline, verified) {
        (true, Some(true)) => Outcome::Ok,
        (true, Some(false)) => Outcome::Error,
        _ => Outcome::Timeout,
    }
}

fn skipped(start: Instant, index: usize, now: Instant, outcome: Outcome) -> Sample {
    Sample {
        index,
        issued_ns: None,
        finished_ns: elapsed_ns(start, now),
        outcome,
    }
}

fn elapsed_ns(start: Instant, observed: Instant) -> u64 {
    observed.duration_since(start).as_nanos() as u64
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn slots_are_anchored_to_the_shared_start() {
        let start = Instant::now() + Duration::from_secs(1);
        assert_eq!(slot_due(start, 0), start);
        assert_eq!(slot_due(start, 1) - start, Duration::from_millis(10));
        assert_eq!(
            slot_due(start, SLOTS - 1) - start,
            Duration::from_millis(7990)
        );
        assert_eq!(slot_due(start, SLOTS) - start, Duration::from_secs(8));
    }

    #[test]
    fn lateness_wins_over_capacity_at_the_boundary() {
        let boundary = Instant::now() + PERIOD;
        let just_before = boundary - Duration::from_nanos(1);
        assert_eq!(skip(just_before, boundary, 7), None);
        assert_eq!(skip(just_before, boundary, 8), Some(Outcome::Busy));
        assert_eq!(skip(boundary, boundary, 8), Some(Outcome::Late));
        assert_eq!(skip(boundary, boundary, 0), Some(Outcome::Late));
    }

    #[test]
    fn a_ready_result_at_or_after_deadline_is_a_timeout() {
        let cutoff = Instant::now() + DEADLINE;
        let just_before = cutoff - Duration::from_nanos(1);
        assert_eq!(outcome(just_before, cutoff, Some(true)), Outcome::Ok);
        assert_eq!(outcome(just_before, cutoff, Some(false)), Outcome::Error);
        assert_eq!(outcome(cutoff, cutoff, Some(true)), Outcome::Timeout);
        assert_eq!(
            outcome(cutoff + PERIOD, cutoff, Some(false)),
            Outcome::Timeout
        );
        assert_eq!(outcome(cutoff, cutoff, None), Outcome::Timeout);
    }
}
