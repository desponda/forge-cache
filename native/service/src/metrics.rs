//! Fixed process counters for batch reads, upload admission and retention.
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

#[derive(Default)]
pub(crate) struct Uploads(std::sync::Mutex<UploadCounts>);

#[derive(Default, Clone, Copy)]
pub(crate) struct UploadCounts {
    pub direct: u64,
    pub queued: u64,
    pub flushes: u64,
    pub mixed_flushes: u64,
    pub mixed_streams: u64,
    pub failures: u64,
    pub wait_ns: u64,
    pub service_ns: u64,
}

impl Uploads {
    pub fn observe(&self, queued: u64, streams: u64, wait_ns: u64, service_ns: u64, failed: bool) {
        let mut c = self.0.lock().unwrap();
        c.direct = c.direct.wrapping_add(u64::from(queued == 0));
        c.queued = c.queued.wrapping_add(queued);
        c.flushes = c.flushes.wrapping_add(1);
        c.mixed_flushes = c.mixed_flushes.wrapping_add(u64::from(streams != 0));
        c.mixed_streams = c.mixed_streams.wrapping_add(streams);
        c.failures = c.failures.wrapping_add(u64::from(failed));
        c.wait_ns = c.wait_ns.wrapping_add(wait_ns);
        c.service_ns = c.service_ns.wrapping_add(service_ns);
    }

    pub fn snapshot(&self) -> UploadCounts {
        *self.0.lock().unwrap()
    }

    pub fn render(&self, text: &mut String) {
        use std::fmt::Write;
        let c = self.snapshot();
        for (name, value) in [
            ("direct_calls", c.direct),
            ("queued_calls", c.queued),
            ("flushes", c.flushes),
            ("failed_flushes", c.failures),
            ("queue_wait_nanoseconds", c.wait_ns),
            ("service_nanoseconds", c.service_ns),
        ] {
            writeln!(text, "# TYPE forge_cache_upload_{name}_total counter").unwrap();
            writeln!(text, "forge_cache_upload_{name}_total {value}").unwrap();
        }
        // The batch replay evidence format has six fixed upload fields.
        // Keep cross-protocol activity in a separate metric family.
        for (name, value) in [
            ("flushes", c.mixed_flushes),
            ("stream_calls", c.mixed_streams),
        ] {
            writeln!(text, "# TYPE forge_cache_mixed_upload_{name}_total counter").unwrap();
            writeln!(text, "forge_cache_mixed_upload_{name}_total {value}").unwrap();
        }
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
