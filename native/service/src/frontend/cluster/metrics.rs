//! Router metrics for the trusted loopback operator port.
use super::{Cluster, placement::MAX_GROUPS};
use crate::frontend::{ram, ram_metrics};
use hyper::StatusCode;
use std::sync::Arc;
use std::{
    fmt,
    sync::atomic::{
        AtomicU64, AtomicUsize,
        Ordering::{Acquire, Relaxed, Release},
    },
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

pub(super) struct Metrics {
    groups: Vec<Arc<Group>>,
    committed: Option<AtomicUsize>,
}

impl Cluster {
    pub(super) fn mirror_metrics(&self, group: usize) -> Option<&Group> {
        self.metrics.as_ref()?.group(group)
    }
}

impl Metrics {
    pub(super) fn new(groups: usize) -> Self {
        Self {
            groups: (0..groups).map(|_| Arc::default()).collect(),
            committed: None,
        }
    }

    /// A quorum router shares one bank across its committed route views.
    /// Pending destination views must not attach it: they can outlive an
    /// abort and the next append may reuse the same group ordinal.
    pub(super) fn catalog_bank() -> Self {
        Self {
            groups: (0..MAX_GROUPS).map(|_| Arc::default()).collect(),
            committed: Some(AtomicUsize::new(0)),
        }
    }

    /// Call when installing a validated committed route, never its candidate.
    /// An older observation can race the install but cannot hide new groups.
    pub(super) fn show_committed(&self, groups: usize) -> Result<(), &'static str> {
        let committed = self
            .committed
            .as_ref()
            .ok_or("expected a catalog metrics bank")?;
        if !(1..=MAX_GROUPS).contains(&groups) {
            return Err("catalog metrics require one through eight committed groups");
        }
        committed.fetch_max(groups, Release);
        Ok(())
    }

    pub(super) fn expanded(&self) -> Self {
        let mut groups = self.visible().to_vec();
        // Local routes grow by replacing a snapshot. A catalog snapshot
        // cannot publish or later inherit a new group through this API.
        if self.committed.is_none() {
            groups.push(Arc::default());
        }
        Self {
            groups,
            committed: None,
        }
    }

    fn visible(&self) -> &[Arc<Group>] {
        let count = self
            .committed
            .as_ref()
            .map_or(self.groups.len(), |count| count.load(Acquire));
        &self.groups[..count]
    }

    fn group(&self, index: usize) -> Option<&Group> {
        self.visible().get(index).map(Arc::as_ref)
    }

    pub(super) fn render_with_ram(
        &self,
        cache: Option<&ram::Cache>,
        out: &mut dyn fmt::Write,
    ) -> Result<(), StatusCode> {
        self.render(out)
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
        // One process-wide snapshot, independent of the visible placements.
        // Keep the disabled report identical to the original mirror report.
        if cache.is_some() {
            ram_metrics::render(cache, out)?;
        }
        Ok(())
    }

    pub(super) fn render(&self, out: &mut dyn fmt::Write) -> fmt::Result {
        // Take the same visibility snapshot for all families in a scrape.
        let groups = self.visible();
        Self::peers(
            groups,
            out,
            "read_attempts",
            "Foreground owner read attempts.",
            |p| &p.read_attempts,
        )?;
        Self::peers(
            groups,
            out,
            "read_selected_items",
            "Verified items selected from this owner.",
            |p| &p.read_selected_items,
        )?;
        Self::peers(
            groups,
            out,
            "deadline_failures",
            "Foreground owner calls that returned a deadline error.",
            |p| &p.deadline_failures,
        )?;
        Self::peers(
            groups,
            out,
            "skipped_calls",
            "Owner calls omitted by the cooldown policy.",
            |p| &p.skipped_calls,
        )?;
        Self::group_family(
            groups,
            out,
            "degraded_write_items",
            "Successful upload items with durable repair obligations.",
            |g| &g.degraded_write_items,
        )?;
        Self::group_family(
            groups,
            out,
            "repair_completions",
            "Background repair jobs verified and completed.",
            |g| &g.repair_completions,
        )?;
        Self::group_family(
            groups,
            out,
            "repair_failures",
            "Background repair attempts that failed.",
            |g| &g.repair_failures,
        )?;
        Self::group_family(
            groups,
            out,
            "repair_transfer_deferrals",
            "Paced background jobs deferred for transfer capacity.",
            |g| &g.repair_transfer_deferrals,
        )?;
        Ok(())
    }

    fn peers(
        groups: &[Arc<Group>],
        out: &mut dyn fmt::Write,
        name: &str,
        help: &str,
        counter: impl Fn(&Peer) -> &Counter,
    ) -> fmt::Result {
        let name = format!("forge_mirror_{name}_total");
        write_family(out, &name, help)?;
        for (group, metrics) in groups.iter().enumerate() {
            for (peer, metrics) in metrics.peers.iter().enumerate() {
                let count = counter(metrics).0.load(Relaxed);
                writeln!(out, "{name}{{group=\"{group}\",peer=\"{peer}\"}} {count}")?;
            }
        }
        Ok(())
    }

    fn group_family(
        groups: &[Arc<Group>],
        out: &mut dyn fmt::Write,
        name: &str,
        help: &str,
        counter: impl Fn(&Group) -> &Counter,
    ) -> fmt::Result {
        let name = format!("forge_mirror_{name}_total");
        write_family(out, &name, help)?;
        for (group, metrics) in groups.iter().enumerate() {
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
mod ram_tests;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn catalog_only_exposes_new_counters_after_commit() {
        let bank = Metrics::catalog_bank();
        assert!(bank.group(0).is_none());
        assert!(bank.show_committed(0).is_err());
        assert!(bank.show_committed(MAX_GROUPS + 1).is_err());
        bank.show_committed(1).unwrap();
        bank.group(0).unwrap().repair_completions.add(3);
        assert!(bank.group(1).is_none());

        // A speculative expansion cannot write into an ordinal that a
        // different committed append may later use.
        let abandoned = bank.expanded();
        assert!(abandoned.group(1).is_none());
        assert!(abandoned.show_committed(2).is_err());
        bank.show_committed(2).unwrap();
        assert!(abandoned.group(1).is_none());
        let mut report = String::new();
        bank.render(&mut report).unwrap();
        assert!(report.contains("forge_mirror_repair_completions_total{group=\"0\"} 3\n"));
        assert!(report.contains("forge_mirror_repair_completions_total{group=\"1\"} 0\n"));
        assert!(!report.contains("group=\"2\""));

        // A router may observe several commits at once. A delayed older
        // observation must leave both visibility and counters intact.
        bank.group(1).unwrap().repair_failures.add(2);
        bank.show_committed(MAX_GROUPS).unwrap();
        bank.show_committed(1).unwrap();
        assert_eq!(bank.visible().len(), MAX_GROUPS);
        assert!(bank.group(MAX_GROUPS).is_none());
        assert_eq!(bank.group(1).unwrap().repair_failures.0.load(Relaxed), 2);
        report.clear();
        bank.render(&mut report).unwrap();
        assert_eq!(
            report.lines().filter(|line| !line.starts_with('#')).count(),
            128
        );
    }

    #[test]
    fn a_scrape_keeps_one_committed_prefix_when_growth_commits_mid_render() {
        struct Scrape<'a> {
            bank: &'a Metrics,
            output: String,
        }

        impl fmt::Write for Scrape<'_> {
            fn write_str(&mut self, text: &str) -> fmt::Result {
                if self.output.is_empty() {
                    self.bank.show_committed(2).unwrap();
                }
                self.output.push_str(text);
                Ok(())
            }
        }

        let bank = Metrics::catalog_bank();
        bank.show_committed(1).unwrap();
        let mut scrape = Scrape {
            bank: &bank,
            output: String::new(),
        };
        bank.render(&mut scrape).unwrap();
        assert_eq!(
            scrape
                .output
                .lines()
                .filter(|line| !line.starts_with('#'))
                .count(),
            16
        );
        assert!(!scrape.output.contains("group=\"1\""));
        scrape.output.clear();
        bank.render(&mut scrape).unwrap();
        assert_eq!(
            scrape
                .output
                .lines()
                .filter(|line| !line.starts_with('#'))
                .count(),
            32
        );
    }

    #[test]
    fn local_expansion_still_shares_existing_counters() {
        let local = Metrics::new(1);
        let expanded = local.expanded();
        local.group(0).unwrap().repair_transfer_deferrals.add(1);
        assert_eq!(
            expanded
                .group(0)
                .unwrap()
                .repair_transfer_deferrals
                .0
                .load(Relaxed),
            1
        );
        assert!(local.group(1).is_none());
        assert!(expanded.group(1).is_some());
    }

    #[test]
    fn mirror_metrics_has_fixed_series_and_independent_groups() {
        let metrics = Metrics::new(8);
        let last = metrics.group(7).unwrap();
        last.peers[2].read_attempts.add(1);
        last.peers[2].read_selected_items.add(3);
        last.repair_completions.add(2);
        last.repair_transfer_deferrals.add(5);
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

    #[test]
    fn maximally_wide_catalog_counters_fit_the_report_at_each_committed_prefix() {
        // Eight HELP/TYPE pairs total 1,146 bytes. Each committed group
        // adds 12 peer and four group samples with 20-digit counter values.
        const HEADERS: usize = 1_146;
        const BYTES_PER_GROUP: usize = 1_204;
        const MAX_VALUE: &str = "18446744073709551615";

        assert_eq!(MAX_GROUPS, 8);
        let bank = Metrics::catalog_bank();
        let mut report = String::new();
        for committed in 0..=8 {
            if committed > 0 {
                bank.show_committed(committed).unwrap();
                let group = bank.group(committed - 1).unwrap();
                for counter in [
                    &group.degraded_write_items,
                    &group.repair_completions,
                    &group.repair_failures,
                    &group.repair_transfer_deferrals,
                ] {
                    counter.add(u64::MAX);
                }
                for peer in &group.peers {
                    for counter in [
                        &peer.read_attempts,
                        &peer.read_selected_items,
                        &peer.deadline_failures,
                        &peer.skipped_calls,
                    ] {
                        counter.add(u64::MAX);
                    }
                }
            }
            assert!(bank.group(committed).is_none());
            report.clear();
            bank.render(&mut report).unwrap();
            assert_eq!(report.len(), HEADERS + BYTES_PER_GROUP * committed);
            let mut samples = [0; 8];
            for sample in report.lines().filter(|line| !line.starts_with('#')) {
                let (labels, value) = sample.rsplit_once(' ').unwrap();
                assert_eq!(value, MAX_VALUE);
                let (_, labels) = labels.split_once("{group=\"").unwrap();
                let (group, _) = labels.split_once('"').unwrap();
                samples[group.parse::<usize>().unwrap()] += 1;
            }
            assert_eq!(samples[..committed], [16; 8][..committed]);
            assert_eq!(samples[committed..], [0; 8][committed..]);
        }
        assert_eq!(report.len(), 10_778);
        assert!(report.len() <= crate::frontend::metrics_http::MAX_REPORT_BYTES);
    }
}
