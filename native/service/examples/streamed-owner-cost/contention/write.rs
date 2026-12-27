//! Serial uploads on absolute deadlines. Keep the same schedule for
//! ordinary new data and controlled writeback of existing data.

use super::Upload;
use crate::{
    Result,
    block::Block,
    local::TrialDir,
    pause,
    workload::{Blob, Client, RPC_LIMIT},
    writeback::sync_volume,
};
use std::{fs::File, ops::Range, path::Path, sync::Arc, time::Duration};
use tokio::time::{Instant, sleep_until, timeout_at};

const SLOTS: usize = 8;
const WINDOW: Duration = Duration::from_secs(8);
const FIRST: Duration = Duration::from_millis(250);
const PERIOD: Duration = Duration::from_secs(1);

fn slot(start: Instant, index: usize) -> Range<Instant> {
    let due = start + FIRST + PERIOD * index as u32;
    due..(due + PERIOD).min(start + WINDOW)
}

fn ns(start: Instant, at: Instant) -> Result<u64> {
    Ok(u64::try_from(at.duration_since(start).as_nanos())?)
}

pub(super) async fn run(
    mut client: Client,
    objects: super::Objects<'_>,
    start: Instant,
    path: &Path,
    volume: &File,
    root: &Arc<TrialDir>,
    block: &Block,
) -> Result<Vec<Upload>> {
    let mut uploads = Vec::with_capacity(SLOTS);
    for index in 0..SLOTS {
        let slot = slot(start, index);
        if Instant::now() < slot.start {
            sleep_until(slot.start).await;
        }
        let now = Instant::now();
        let mut row = Upload {
            index,
            issued_ns: None,
            finished_ns: ns(start, now)?,
            pause: None,
        };
        // Drop entire expired slots. An accepted write may finish after
        // the observation window, within its own bounded RPC deadline.
        if slot.contains(&now) {
            row.issued_ns = Some(row.finished_ns);
            row.pause = timeout_at(now + RPC_LIMIT, async {
                match objects {
                    super::Objects::Repeat(blob) => {
                        pause::upload(blob, &mut client, sync_volume(path, volume, root), block)
                            .await
                            .map(Some)
                    }
                    super::Objects::Fresh(items) => {
                        upload_new(&items[index], index, &mut client).await?;
                        Ok(None)
                    }
                }
            })
            .await
            .map_err(|_| format!("write slot {index} timed out"))?
            .map_err(|error| format!("write slot {index}: {error}"))?;
            row.finished_ns = ns(start, Instant::now())?;
        }
        uploads.push(row);
    }
    Ok(uploads)
}

async fn upload_new(blob: &Blob, index: usize, client: &mut Client) -> Result<()> {
    let size = blob.upload(client, &format!("new-{index}")).await?;
    if size != blob.size {
        return Err("short upload acknowledgement".into());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fixed_schedule_has_eight_slots_and_stops_issuing_at_window_end() {
        let start = Instant::now();
        for index in 0..SLOTS {
            let interval = slot(start, index);
            let due_ms = 250 + index as u64 * 1000;
            assert_eq!(ns(start, interval.start).unwrap(), due_ms * 1_000_000);
            assert_eq!(
                ns(start, interval.end).unwrap(),
                (due_ms + 1000).min(8000) * 1_000_000
            );
            assert!(interval.contains(&interval.start));
            assert!(!interval.contains(&(interval.start - Duration::from_nanos(1))));
            assert!(!interval.contains(&interval.end));
        }
    }

    #[test]
    fn a_late_completion_skips_finished_slots_and_never_catches_up() {
        let start = Instant::now();
        let now = start + Duration::from_millis(3400);
        assert!((1..=2).all(|index| now >= slot(start, index).end));
        assert!(slot(start, 3).contains(&now));
        assert!(now < slot(start, 4).start);
        assert!(!slot(start, 7).contains(&(start + WINDOW)));
    }
}
