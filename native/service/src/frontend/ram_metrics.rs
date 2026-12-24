//! Local snapshots of the frontend's resident cache and eligible reads.
use super::ram::Cache;
use hyper::StatusCode;
use std::{fmt, io};

#[derive(Clone, Copy, Default)]
pub(super) struct Counts {
    pub(super) hits: u64,
    pub(super) misses: u64,
    pub(super) verified_fills: u64,
    pub(super) failures: u64,
    pub(super) evictions: u64,
    pub(super) coalesced_joins: u64,
}

#[derive(Default)]
pub(super) struct Snapshot {
    pub(super) resident_bytes: usize,
    pub(super) resident_keys: usize,
    pub(super) counts: Counts,
}

impl Snapshot {
    fn render(self, out: &mut dyn fmt::Write) -> fmt::Result {
        write!(
            out,
            concat!(
                "# TYPE forge_cache_frontend_ram_resident_bytes gauge\n",
                "forge_cache_frontend_ram_resident_bytes {}\n",
                "# TYPE forge_cache_frontend_ram_resident_keys gauge\n",
                "forge_cache_frontend_ram_resident_keys {}\n",
                "# TYPE forge_cache_frontend_ram_hits_total counter\n",
                "forge_cache_frontend_ram_hits_total {}\n",
                "# TYPE forge_cache_frontend_ram_misses_total counter\n",
                "forge_cache_frontend_ram_misses_total {}\n",
                "# TYPE forge_cache_frontend_ram_verified_fills_total counter\n",
                "forge_cache_frontend_ram_verified_fills_total {}\n",
                "# TYPE forge_cache_frontend_ram_failures_total counter\n",
                "forge_cache_frontend_ram_failures_total {}\n",
                "# TYPE forge_cache_frontend_ram_evictions_total counter\n",
                "forge_cache_frontend_ram_evictions_total {}\n",
                "# TYPE forge_cache_frontend_ram_coalesced_joins_total counter\n",
                "forge_cache_frontend_ram_coalesced_joins_total {}\n",
            ),
            self.resident_bytes,
            self.resident_keys,
            self.counts.hits,
            self.counts.misses,
            self.counts.verified_fills,
            self.counts.failures,
            self.counts.evictions,
            self.counts.coalesced_joins,
        )
    }
}

pub(super) fn render(cache: Option<&Cache>, out: &mut dyn fmt::Write) -> Result<(), StatusCode> {
    let snapshot = match cache {
        Some(cache) => cache.snapshot().ok_or(StatusCode::SERVICE_UNAVAILABLE)?,
        None => Snapshot::default(),
    };
    snapshot
        .render(out)
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)
}

pub(super) fn port() -> io::Result<Option<u16>> {
    std::env::var_os("FORGE_FRONTEND_METRICS_PORT")
        .map(|value| {
            value
                .to_str()
                .and_then(|text| text.parse().ok())
                .ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "invalid FORGE_FRONTEND_METRICS_PORT",
                    )
                })
        })
        .transpose()
}
