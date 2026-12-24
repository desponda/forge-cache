//! Fixed process counters for completed BatchReadBlobs handler results.
use crate::api::BatchReadBlobsResponse;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use tonic::{Code, Response, Status};

#[derive(Default)]
pub struct BatchReads {
    ok: AtomicU64,
    failed: AtomicU64,
    hits: AtomicU64,
    misses: AtomicU64,
    errors: AtomicU64,
    bytes: AtomicU64,
}

impl BatchReads {
    pub fn observe(&self, result: &Result<Response<BatchReadBlobsResponse>, Status>) {
        let Ok(response) = result else {
            self.failed.fetch_add(1, Relaxed);
            return;
        };
        // Aggregate locally so shared updates are bounded per RPC.
        let (mut hits, mut misses, mut errors, mut bytes) = (0, 0, 0, 0);
        for item in &response.get_ref().responses {
            match item.status.as_ref().map_or(0, |s| s.code) {
                0 => {
                    hits += 1;
                    bytes += item.data.len() as u64;
                }
                code if code == Code::NotFound as i32 => misses += 1,
                _ => errors += 1,
            }
        }
        self.hits.fetch_add(hits, Relaxed);
        self.misses.fetch_add(misses, Relaxed);
        self.errors.fetch_add(errors, Relaxed);
        self.bytes.fetch_add(bytes, Relaxed);
        self.ok.fetch_add(1, Relaxed);
    }

    pub fn render(&self, (origins, joined): (u64, u64)) -> String {
        format!(
            concat!(
                "# TYPE forge_cache_batch_read_blobs_calls_total counter\n",
                "forge_cache_batch_read_blobs_calls_total{{outcome=\"ok\"}} {}\n",
                "forge_cache_batch_read_blobs_calls_total{{outcome=\"error\"}} {}\n",
                "# TYPE forge_cache_batch_read_blobs_items_total counter\n",
                "forge_cache_batch_read_blobs_items_total{{outcome=\"hit\"}} {}\n",
                "forge_cache_batch_read_blobs_items_total{{outcome=\"miss\"}} {}\n",
                "forge_cache_batch_read_blobs_items_total{{outcome=\"error\"}} {}\n",
                "# TYPE forge_cache_batch_read_blobs_verified_bytes_total counter\n",
                "forge_cache_batch_read_blobs_verified_bytes_total {}\n",
                "# TYPE forge_cache_bytestream_reads_total counter\n",
                "forge_cache_bytestream_reads_total{{role=\"origin\"}} {}\n",
                "forge_cache_bytestream_reads_total{{role=\"joined\"}} {}\n",
            ),
            self.ok.load(Relaxed),
            self.failed.load(Relaxed),
            self.hits.load(Relaxed),
            self.misses.load(Relaxed),
            self.errors.load(Relaxed),
            self.bytes.load(Relaxed),
            origins,
            joined
        )
    }
}

pub fn render_retention(text: &mut String, monitor: &forge_service::store::RetentionMonitor) {
    use std::fmt::Write;
    let counts = monitor.snapshot();
    text.push_str("# TYPE forge_cache_retention_items_total counter\n");
    for (label, n) in [
        ("stored", counts.stored),
        ("tail", counts.tail),
        ("gap", counts.gap),
        ("full", counts.full),
        ("invalid", counts.invalid),
    ] {
        writeln!(
            text,
            "forge_cache_retention_items_total{{outcome=\"{label}\"}} {n}"
        )
        .unwrap();
    }
    for (label, n) in [
        ("inspections", counts.inspections),
        ("candidates", counts.candidates),
        ("rotations", counts.rotations),
    ] {
        writeln!(text, "# TYPE forge_cache_retention_{label}_total counter").unwrap();
        writeln!(text, "forge_cache_retention_{label}_total {n}").unwrap();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{api::batch_read_blobs_response::Response as Item, status};

    #[test]
    fn item_errors_are_distinct_from_failed_calls() {
        let metrics = BatchReads::default();
        let mut batch = BatchReadBlobsResponse::default();
        for err in [
            None,
            Some(Status::new(Code::Ok, "")),
            Some(Status::not_found("")),
            Some(Status::data_loss("")),
            Some(Status::invalid_argument("")),
        ] {
            batch.responses.push(Item {
                data: vec![0; 3].into(),
                status: status(err),
                ..Default::default()
            });
        }
        metrics.observe(&Ok(Response::new(batch)));
        metrics.observe(&Ok(Response::new(BatchReadBlobsResponse::default())));
        metrics.observe(&Err(Status::resource_exhausted("busy")));
        assert_eq!(metrics.ok.load(Relaxed), 2);
        assert_eq!(metrics.failed.load(Relaxed), 1);
        assert_eq!(metrics.hits.load(Relaxed), 2);
        assert_eq!(metrics.misses.load(Relaxed), 1);
        assert_eq!(metrics.errors.load(Relaxed), 2);
        assert_eq!(metrics.bytes.load(Relaxed), 6);
    }
}
