use super::*;

fn files(index_bytes: u64) -> Files {
    Files {
        segment: FileStats {
            apparent: 8192,
            allocated: 8192,
        },
        index: FileStats {
            apparent: 80_000,
            allocated: index_bytes,
        },
        total: index_bytes + 8192,
    }
}

#[test]
fn live_checks_distinguish_admission_apparent_bytes_and_allocation() {
    let mut report = json!({
        "admission": {
            "bytes": {"limit":"27500", "used":"27500", "remaining":"0"},
            "objects": {"limit":"64", "used":"36", "remaining":"28"},
            "parts": {"limit":"64", "used":"36", "remaining":"28"},
            "segmentWritable": true,
        },
        "counts": {"casObjects":"2", "actions":"34", "uniqueChunks":"2", "casParts":"2"},
        "charges": {
            "indexedChunkBytes":"8192", "committedEndBytes":"8192",
            "gapBytes":"0", "tailBytes":"0", "actionResultBytes":"19308",
        },
        "observedFileLengths": {"segmentBytes":"8192", "indexBytes":"80000"},
        "observedStorage": {
            "segment":{"allocatedBytes":"8192"},
            "index":{"allocatedBytes":"65536"},
            "totalAllocatedBytes":"73728",
        },
    });
    let current = files(65_536);
    assert!(live_report(&report, current, 2).is_ok());
    assert!(live_report(&report, current, 1).is_err());
    report["observedStorage"]["totalAllocatedBytes"] = json!("80000");
    assert!(live_report(&report, current, 2).is_err());
    report["observedStorage"]["totalAllocatedBytes"] = json!("73728");
    report["observedFileLengths"]["indexBytes"] = json!("65536");
    assert!(live_report(&report, current, 2).is_err());
    report["observedFileLengths"]["indexBytes"] = json!("80000");
    report["observedStorage"]["index"]["allocatedBytes"] = json!(null);
    assert!(live_report(&report, current, 2).is_err());
}

#[test]
fn reports_history_window_and_signed_eviction_delta() {
    let summarize = |values: [u64; CYCLES + 1]| {
        let churn = values.map(files);
        allocation_summary(
            &churn,
            files(70_000),
            files(68_000),
            files(69_000),
            files(65_000),
            Files::index_bytes,
        )
    };
    let plateau = summarize([1000; CYCLES + 1]);
    assert_eq!(
        plateau["finalWindow"],
        json!({
            "firstTurn":8, "lastTurn":16, "trend":"plateau",
            "changeBytes":"0", "flatTailSamples":17,
        })
    );
    assert_eq!(plateau["offlineEvictDelta"], "-4000");
    let mut values = [1000; CYCLES + 1];
    values[3] = 3000;
    values[15..].fill(2000);
    let varied = summarize(values);
    assert_eq!(varied["firstTurnAtMaximum"], 3);
    assert_eq!(varied["maxSampledDuringChurn"], "3000");
    assert_eq!(
        varied["finalWindow"]["trend"],
        "varied-without-new-high-water"
    );
    assert_eq!(varied["finalWindow"]["flatTailSamples"], 2);
    values[15] = 4000;
    let new_high = summarize(values);
    assert_eq!(new_high["firstTurnAtMaximum"], 15);
    assert_eq!(new_high["finalWindow"]["trend"], "new-high-water");
    assert_eq!(new_high["finalWindow"]["changeBytes"], "1000");
    assert_eq!(new_high["finalLive"], "2000");
}

#[test]
fn cursor_and_retention_evidence_reject_wrong_phase() {
    let mut items = vec![json!({"kind":"action"}); PAGE];
    items[1] = json!({"kind":"cas","hash":"old"});
    let page = json!({
        "items": items, "snapshot":"1-2", "nextCursor":"1-2-1",
        "capacity":{"bytes": "27500"},
    });
    let second = json!({
        "items": [1, 2, 3, 4], "snapshot":"1-2", "nextCursor":null,
        "capacity":{"bytes": "27500"},
    });
    assert!(
        Pin::new(page.clone(), "old")
            .unwrap()
            .check_last(&second)
            .is_ok()
    );
    assert!(Pin::new(page.clone(), "new").is_err());
    let mut stale = second;
    stale["capacity"]["bytes"] = json!("23404");
    assert!(Pin::new(page, "old").unwrap().check_last(&stale).is_err());

    let counters = concat!(
        "forge_cache_retention_items_total{outcome=\"tail\"} 16\n",
        "forge_cache_retention_items_total{outcome=\"gap\"} 0\n",
        "forge_cache_retention_items_total{outcome=\"full\"} 0\n",
    );
    assert!(retention(counters).is_ok());
    assert!(retention(&counters.repeat(2)).is_err());
    assert!(retention(&counters.replace("16", "15")).is_err());
}
