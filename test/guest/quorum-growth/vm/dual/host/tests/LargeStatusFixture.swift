// From the checkout root on macOS
// host=test/guest/quorum-growth/vm/dual/host
// scratch=$(mktemp -d)
// xcrun swiftc -j1 -warnings-as-errors -target arm64-apple-macos14.0 \
//   -module-cache-path "$scratch/cache" \
//   "$host"/{Evidence,Files,Verify,LargeStatus}.swift "$host/../../host/PendingEvidence.swift" \
//   "$host/tests/LargeStatusFixture.swift" -o "$scratch/large-status"
// "$scratch/large-status"

import Foundation

private func block(_ name: String, _ line: String) -> [String] {
    ["DUAL_REPORT \(name)", line, "DUAL_REPORT_END \(name)"]
}

private func reject(
    _ rows: [String], _ label: String, phase: String = "fresh", prepared: Int? = 7, committed: Int = 12
) throws {
    do {
        try verifyLargeStatus(rows, phase: phase, prepared: prepared, committed: committed)
    } catch is Failure {
        return
    }
    throw Failure("accepted \(label)")
}

private func replacing(_ rows: [String], _ old: String, _ new: String) throws -> [String] {
    let changed = rows.map { $0.replacingOccurrences(of: old, with: new) }
    try require(changed != rows, "fixture failed to replace \(old)")
    return changed
}

@main
private enum LargeStatusFixture {
    static func main() throws {
        let seeded = block("large-seeded-status",
            #"{"aborts":0,"acks":2,"actions":1,"destination":null,"generation":1,"groups":[[19101,19102,19103]],"objects":2,"repairs":0,"revision":3,"state":"active","weight":null,"worker_revision":null}"#)
        let pending = block("large-pending-status",
            #"{"aborts":0,"acks":2,"actions":1,"destination":[19104,19105,19106],"generation":1,"groups":[[19101,19102,19103]],"objects":4,"repairs":0,"revision":7,"state":"copying","weight":1,"worker_revision":null}"#)
        let growth = block("grow", "state=active generation=2 covered=4 scanned=4 moving=3 logical_bytes=33554625")
        let installed = #"{"aborts":0,"acks":2,"actions":1,"destination":null,"generation":2,"groups":[[19101,19102,19103],[19104,19105,19106]],"objects":4,"repairs":0,"revision":12,"state":"active","weight":null,"worker_revision":null}"#
        let fresh = seeded + pending + growth + block("large-active-status", installed)
        let cold = block("large-cold-status", installed)
        try verifyLargeStatus(fresh, phase: "fresh", prepared: 7, committed: 12)
        try verifyLargeStatus(cold, phase: "reopen", prepared: nil, committed: 12)

        for (old, new) in [
            (#""objects":4"#, #""objects":4.0"#),
            (#""repairs":0"#, #""repairs":false"#),
            (#""acks":2"#, #""acks":"2""#),
            (#""weight":1"#, #""weight":true"#),
            (#""revision":7"#, #""revision":7e0"#),
            (#""worker_revision":null"#, #""worker_revision":9"#),
            (#""aborts":0"#, #""aborts":0,"aborts":0"#),
            (#""actions":1"#, #""unexpected":1"#),
            (#""destination":[19104,19105,19106]"#, #""destination":[19105,19104,19106]"#),
            (#""objects":2"#, #""objects":4"#),
            (#""actions":1"#, #""actions":0"#),
            (#""repairs":0"#, #""repairs":1"#),
            (#""aborts":0"#, #""aborts":1"#),
            (#""revision":3"#, #""revision":7"#),
            ("scanned=4", "scanned=3"),
            ("logical_bytes=33554625", "logical_bytes=33554624")
        ] {
            try reject(replacing(fresh, old, new), "\(old) replaced with \(new)")
        }
        try reject(Array(fresh.dropLast()), "missing report end")
        try reject(fresh + pending, "duplicate pending report")
        try reject(fresh + cold, "cold report during fresh phase")
        try reject(fresh, "missing prepared epoch", prepared: nil)

        for (old, new) in [
            ("[19101,19102,19103],[19104,19105,19106]", "[19104,19105,19106],[19101,19102,19103]"),
            (#""revision":12"#, #""revision":13"#),
            (#""objects":4"#, #""objects":3"#),
            (#""repairs":0"#, #""repairs":1"#)
        ] {
            try reject(replacing(cold, old, new), "cold \(old) replaced with \(new)", phase: "reopen")
        }
        try reject(cold + growth, "growth reported again after reopen", phase: "reopen")
        print("large status fixtures passed")
    }
}
