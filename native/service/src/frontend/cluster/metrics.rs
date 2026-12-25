//! Volatile mirror traffic counters for the trusted loopback operator port.
use super::Cluster;
use std::sync::Arc;
use std::{
    fmt,
    sync::atomic::{AtomicU64, Ordering::Relaxed},
};

#[derive(Default)]
pub(super) struct Counter(AtomicU64);

impl Counter {
    pub(super) fn add(&self, count: u64) {
        self.0.fetch_add(count, Relaxed);
    }
}

#[derive(Default)]
pub(super) struct Peer {
    pub(super) read_attempts: Counter,
    pub(super) read_selected_items: Counter,
    pub(super) deadline_failures: Counter,
    pub(super) skipped_calls: Counter,
}

#[derive(Default)]
pub(super) struct Group {
    pub(super) peers: [Peer; 3],
    pub(super) degraded_write_items: Counter,
    pub(super) repair_completions: Counter,
    pub(super) repair_failures: Counter,
    pub(super) repair_transfer_deferrals: Counter,
}

pub(super) struct Metrics(Vec<Arc<Group>>);

impl Cluster {
    pub(super) fn mirror_metrics(&self, group: usize) -> Option<&Group> {
        self.metrics
            .as_ref()
            .map(|metrics| metrics.0[group].as_ref())
    }
}

impl Metrics {
    pub(super) fn new(groups: usize) -> Self {
        Self((0..groups).map(|_| Arc::default()).collect())
    }

    pub(super) fn expanded(&self) -> Self {
        let mut groups = self.0.clone();
        groups.push(Arc::default());
        Self(groups)
    }

    pub(super) fn render(&self, out: &mut dyn fmt::Write) -> fmt::Result {
        self.peers(
            out,
            "read_attempts",
            "Foreground owner read attempts.",
            |p| &p.read_attempts,
        )?;
        self.peers(
            out,
            "read_selected_items",
            "Verified items selected from this owner.",
            |p| &p.read_selected_items,
        )?;
        self.peers(
            out,
            "deadline_failures",
            "Foreground owner calls that returned a deadline error.",
            |p| &p.deadline_failures,
        )?;
        self.peers(
            out,
            "skipped_calls",
            "Owner calls omitted by the cooldown policy.",
            |p| &p.skipped_calls,
        )?;
        self.groups(
            out,
            "degraded_write_items",
            "Successful upload items with durable repair obligations.",
            |g| &g.degraded_write_items,
        )?;
        self.groups(
            out,
            "repair_completions",
            "Background repair jobs verified and completed.",
            |g| &g.repair_completions,
        )?;
        self.groups(
            out,
            "repair_failures",
            "Background repair attempts that failed.",
            |g| &g.repair_failures,
        )?;
        self.groups(
            out,
            "repair_transfer_deferrals",
            "Paced background jobs deferred for transfer capacity.",
            |g| &g.repair_transfer_deferrals,
        )?;
        Ok(())
    }

    fn peers(
        &self,
        out: &mut dyn fmt::Write,
        name: &str,
        help: &str,
        counter: impl Fn(&Peer) -> &Counter,
    ) -> fmt::Result {
        let name = format!("forge_mirror_{name}_total");
        write_family(out, &name, help)?;
        for (group, metrics) in self.0.iter().enumerate() {
            for (peer, metrics) in metrics.peers.iter().enumerate() {
                let count = counter(metrics).0.load(Relaxed);
                writeln!(out, "{name}{{group=\"{group}\",peer=\"{peer}\"}} {count}")?;
            }
        }
        Ok(())
    }

    fn groups(
        &self,
        out: &mut dyn fmt::Write,
        name: &str,
        help: &str,
        counter: impl Fn(&Group) -> &Counter,
    ) -> fmt::Result {
        let name = format!("forge_mirror_{name}_total");
        write_family(out, &name, help)?;
        for (group, metrics) in self.0.iter().enumerate() {
            let count = counter(metrics).0.load(Relaxed);
            writeln!(out, "{name}{{group=\"{group}\"}} {count}")?;
        }
        Ok(())
    }
}

fn write_family(out: &mut dyn fmt::Write, name: &str, help: &str) -> fmt::Result {
    writeln!(out, "# HELP {name} {help}\n# TYPE {name} counter")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mirror_metrics_has_fixed_series_and_independent_groups() {
        let metrics = Metrics::new(8);
        metrics.0[7].peers[2].read_attempts.add(1);
        metrics.0[7].peers[2].read_selected_items.add(3);
        metrics.0[7].repair_completions.add(2);
        metrics.0[7].repair_transfer_deferrals.add(5);
        let mut report = String::new();
        metrics.render(&mut report).unwrap();
        assert_eq!(
            report
                .lines()
                .filter(|line| line.starts_with("# TYPE"))
                .count(),
            8
        );
        assert_eq!(
            report.lines().filter(|line| !line.starts_with('#')).count(),
            128
        );
        // Each sample can grow by at most 19 digits as its counter advances.
        assert!(report.len() + 128 * 19 <= crate::frontend::metrics_http::MAX_REPORT_BYTES);
        assert!(report.contains("forge_mirror_read_attempts_total{group=\"7\",peer=\"2\"} 1\n"));
        assert!(
            report.contains("forge_mirror_read_selected_items_total{group=\"7\",peer=\"2\"} 3\n")
        );
        assert!(report.contains("forge_mirror_repair_completions_total{group=\"7\"} 2\n"));
        assert!(report.contains("forge_mirror_repair_transfer_deferrals_total{group=\"7\"} 5\n"));
        assert!(report.contains("forge_mirror_read_attempts_total{group=\"6\",peer=\"2\"} 0\n"));
        assert!(report.contains("forge_mirror_repair_completions_total{group=\"6\"} 0\n"));
    }
}
