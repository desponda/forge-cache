use super::*;
use std::{
    path::PathBuf,
    sync::atomic::{AtomicU64, Ordering},
    time::{SystemTime, UNIX_EPOCH},
};

const HWM_KIB: [u64; 7] = [16_540, 13_792, 10_200, 9_500, 10_068, 11_160, 12_324];
static NEXT_FIXTURE: AtomicU64 = AtomicU64::new(0);

struct Fixture(PathBuf);

impl Fixture {
    fn new() -> Self {
        let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
        let suffix = NEXT_FIXTURE.fetch_add(1, Ordering::Relaxed);
        let path = env::temp_dir().join(format!(
            "forge-expansion-receipts-{}-{}-{suffix}",
            std::process::id(),
            now.as_nanos(),
        ));
        fs::create_dir(&path).unwrap();
        let fixture = Self(path);
        for node in 1..=7 {
            fixture.write(node, &log(node, node));
        }
        fixture
    }

    fn log_path(&self, node: usize) -> PathBuf {
        self.0.join(format!("node{node}.log"))
    }

    fn write(&self, node: usize, log: &str) {
        fs::write(self.log_path(node), log).unwrap();
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn boot(index: usize) -> String {
    format!("00000000-0000-4000-8000-{index:012}")
}

fn process(node: usize, boot_id: usize) -> Value {
    let after_hwm = HWM_KIB[node - 1];
    json!({
        "schema": "forge-guest-usage-delta-v1",
        "boot_id": boot(boot_id),
        "pid": node,
        "start_ticks": 11,
        "user_ticks": 4,
        "system_ticks": 1,
        "read_bytes": 0,
        "write_bytes": 1024 * node,
        "before_hwm_kib": 8000,
        "after_hwm_kib": after_hwm,
        "hwm_growth_kib": after_hwm - 8000,
        "before_rss_kib": 7000,
        "after_rss_kib": 7500,
        "rss_delta_kib": 500,
    })
}

fn disk(node: usize) -> Value {
    json!({
        "read_bytes": 512,
        "write_bytes": 512 * node,
        "flushes": node,
        "logical_bytes": 0,
        "write_amplification": null,
    })
}

fn log(node: usize, boot_id: usize) -> String {
    let mark = if node == 1 {
        "growth-mark 6.00 published\n"
    } else {
        ""
    };
    format!(
        "id={node} groups=2 boot={}\n{mark}{}\n{}\nFORGE_VM_EXIT=0\n",
        boot(boot_id),
        process(node, boot_id),
        disk(node),
    )
}

fn assert_error<T>(result: io::Result<T>, expected: &str) {
    let error = result.err().expect("accepted an invalid guest receipt");
    assert!(
        error.to_string().contains(expected),
        "expected {expected:?}, got {error}",
    );
}

#[test]
fn reconciles_all_guests_and_selects_the_highest_incoming_owner() {
    let fixture = Fixture::new();
    assert_eq!(
        run(&fixture.0).unwrap(),
        json!({
            "schema": "forge-guest-expansion-cost-log-v1",
            "router": {
                "max_after_hwm_kib": 16540, "max_after_hwm_guest": 1,
                "guest_block_read_bytes": 512, "guest_block_write_bytes": 512,
                "guest_block_flushes": 1, "process_write_bytes": 1024,
            },
            "original_owners": {
                "max_after_hwm_kib": 13792, "max_after_hwm_guest": 2,
                "guest_block_read_bytes": 1536, "guest_block_write_bytes": 4608,
                "guest_block_flushes": 9, "process_write_bytes": 9216,
            },
            "incoming_owners": {
                "max_after_hwm_kib": 12324, "max_after_hwm_guest": 7,
                "guest_block_read_bytes": 1536, "guest_block_write_bytes": 9216,
                "guest_block_flushes": 18, "process_write_bytes": 18432,
            },
            "all_owners": {
                "max_after_hwm_kib": 13792, "max_after_hwm_guest": 2,
                "guest_block_read_bytes": 3072, "guest_block_write_bytes": 13824,
                "guest_block_flushes": 27, "process_write_bytes": 27648,
            },
        }),
    );
}

#[test]
fn requires_every_node_and_distinct_boots() {
    let fixture = Fixture::new();
    fs::remove_file(fixture.log_path(6)).unwrap();
    assert_error(run(&fixture.0), "node6.log");
    fixture.write(6, &log(6, 5));
    assert_error(run(&fixture.0), "duplicate boot across guests");
}

#[test]
fn rejects_missing_and_duplicate_samples() {
    let good = log(7, 7);
    for (row, missing, duplicate) in [
        (
            process(7, 7).to_string(),
            "missing process sample",
            "duplicate process sample",
        ),
        (
            disk(7).to_string(),
            "missing device sample",
            "duplicate device sample",
        ),
    ] {
        assert_error(sample(&good.replace(&row, ""), 7), missing);
        assert_error(
            sample(&good.replace(&row, &format!("{row}\n{row}")), 7),
            duplicate,
        );
    }
}

#[test]
fn rejects_mismatched_boot_and_partial_or_unaligned_device_receipts() {
    let good = log(7, 7);
    assert_error(
        sample(
            &good.replace(&process(7, 7).to_string(), &process(7, 6).to_string()),
            7,
        ),
        "process sample boot differs",
    );
    let mut missing_field = disk(7);
    missing_field.as_object_mut().unwrap().remove("flushes");
    let mut unaligned_read = disk(7);
    unaligned_read["read_bytes"] = json!(513);
    let mut unaligned_write = disk(7);
    unaligned_write["write_bytes"] = json!(3585);
    let mut wrong_flush = disk(7);
    wrong_flush["flushes"] = json!(-1);
    for malformed in [missing_field, unaligned_read, unaligned_write, wrong_flush] {
        assert_error(
            sample(
                &good.replace(&disk(7).to_string(), &malformed.to_string()),
                7,
            ),
            "expected aligned device counters",
        );
    }
}

#[test]
fn keeps_unknown_flush_counts_and_rejects_oversized_logs() {
    let fixture = Fixture::new();
    let good = log(7, 7);
    let mut unknown_flush = disk(7);
    unknown_flush["flushes"] = Value::Null;
    fixture.write(
        7,
        &good.replace(&disk(7).to_string(), &unknown_flush.to_string()),
    );
    let report = run(&fixture.0).unwrap();
    assert_eq!(report["original_owners"]["guest_block_flushes"], 9);
    assert!(report["incoming_owners"]["guest_block_flushes"].is_null());
    assert!(report["all_owners"]["guest_block_flushes"].is_null());
    let oversized = "\n".repeat(MAX_LOG_BYTES as usize + 1);
    fixture.write(7, &oversized);
    assert_error(run(&fixture.0), "node log exceeds 64 KiB");
}
