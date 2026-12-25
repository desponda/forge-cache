use super::*;
use crate::bytestream::ReadRange;

const RAM_PREFIX: &str = "forge_cache_frontend_ram_";

fn cache() -> Arc<ram::Cache> {
    ram::Cache::configured(128 * 1024, ram::Admission::FirstHit, true)
        .unwrap()
        .unwrap()
}

#[test]
fn disabled_ram_preserves_the_mirror_only_report() {
    let metrics = Metrics::new(2);
    metrics.group(1).unwrap().peers[2].read_attempts.add(1);
    let mut mirrors = String::new();
    metrics.render(&mut mirrors).unwrap();
    let mut report = String::new();
    metrics.render_with_ram(None, &mut report).unwrap();
    assert_eq!(report, mirrors);
}

#[test]
fn ram_series_are_process_wide_across_committed_growth() {
    let bank = Metrics::catalog_bank();
    bank.show_committed(1).unwrap();
    let cache = cache();
    let lookup = ReadRange {
        key: [1; 32],
        size: 5,
        start: 0,
        end: 5,
    };
    assert!(cache.get(&lookup).is_none());
    let mut report = String::new();
    for (groups, misses) in [(1, 1), (2, 2)] {
        bank.show_committed(groups).unwrap();
        report.clear();
        bank.render_with_ram(Some(&cache), &mut report).unwrap();
        let samples: Vec<_> = report
            .lines()
            .filter(|line| line.starts_with(RAM_PREFIX))
            .collect();
        assert_eq!(samples.len(), 8);
        assert!(samples.iter().all(|line| !line.contains('{')));
        assert!(samples.contains(&"forge_cache_frontend_ram_hits_total 0"));
        assert!(samples.contains(&"forge_cache_frontend_ram_resident_bytes 0"));
        let expected = format!("forge_cache_frontend_ram_misses_total {misses}");
        assert!(
            samples
                .iter()
                .filter(|line| line.starts_with("forge_cache_frontend_ram_misses_total "))
                .copied()
                .eq([expected.as_str()])
        );
        assert_eq!(
            report
                .lines()
                .filter(|line| line.starts_with("forge_mirror_"))
                .count(),
            groups * 16
        );
        assert!(cache.get(&lookup).is_none());
    }
}

#[test]
fn combined_report_fits_the_http_limit_at_maximum_counter_width() {
    const MAX_WIDTH: usize = "18446744073709551615".len();
    let bank = Metrics::catalog_bank();
    bank.show_committed(MAX_GROUPS).unwrap();
    let mut report = String::new();
    bank.render_with_ram(Some(&cache()), &mut report).unwrap();
    let mut samples = 0;
    let max_bytes = report
        .lines()
        .map(|line| {
            if line.starts_with('#') {
                line.len() + 1
            } else {
                samples += 1;
                let (name, _) = line.rsplit_once(' ').unwrap();
                name.len() + 1 + MAX_WIDTH + 1
            }
        })
        .sum::<usize>();
    assert_eq!(samples, 136);
    assert!(
        max_bytes <= crate::frontend::metrics_http::MAX_REPORT_BYTES,
        "{max_bytes} bytes"
    );
}
