import Foundation

private let initialGroup = "[19101,19102,19103]"
private let appendGroup = "[19104,19105,19106]"

private func largeStatusFields(_ line: String, report name: String) throws -> [String: String] {
    guard line.utf8.count <= 4096, line.hasPrefix("{\""), line.hasSuffix("}") else {
        throw Failure("invalid \(name) status object")
    }
    // This CLI emits compact JSON with ASCII names and scalar values or
    // arrays of ports. Preserve value tokens so booleans, strings, floats
    // and duplicate fields cannot masquerade as exact integer evidence.
    var fields: [String: String] = [:]
    let entries = String(line.dropFirst(2).dropLast()).components(separatedBy: ",\"")
    for entry in entries {
        let pair = entry.components(separatedBy: "\":")
        guard pair.count == 2, fields.updateValue(pair[1], forKey: pair[0]) == nil else {
            throw Failure("malformed or duplicate field in \(name)")
        }
    }
    return fields
}

private func checkLargeStatus(
    _ rows: [String], name: String, revision: Int?, generation: Int, objects: Int, copying: Bool = false
) throws -> Int {
    let lines = try report(rows, name)
    guard lines.count == 1, let line = lines.first else {
        throw Failure("expected one status row in \(name)")
    }
    var fields = try largeStatusFields(line, report: name)
    guard let observedRevision = number(fields.removeValue(forKey: "revision")),
          revision == nil || revision == observedRevision else {
        throw Failure("wrong CONFIG revision in \(name)")
    }
    let expected = [
        "state": copying ? "\"copying\"" : "\"active\"",
        "generation": String(generation),
        "groups": generation == 1 ? "[\(initialGroup)]" : "[\(initialGroup),\(appendGroup)]",
        "destination": copying ? appendGroup : "null",
        "weight": copying ? "1" : "null",
        // The pending checkpoint runs before the copy worker starts.
        "worker_revision": "null",
        "acks": "2",
        "objects": String(objects),
        "actions": "1",
        "aborts": "0",
        "repairs": "0"
    ]
    guard fields == expected else {
        throw Failure("wrong status schema, placement or accounting in \(name)")
    }
    return observedRevision
}

func verifyLargeStatus(_ rows: [String], phase: String, prepared: Int?, committed: Int) throws {
    try require(committed > 0, "invalid committed CONFIG revision")
    if let prepared {
        try require(prepared > 0 && prepared < committed, "invalid prepared-to-committed CONFIG revisions")
    }

    let forbiddenReports: [String]
    switch phase {
    case "fresh":
        guard let prepared else { throw Failure("missing prepared CONFIG revision") }
        let seeded = try checkLargeStatus(rows, name: "large-seeded-status", revision: nil, generation: 1, objects: 2)
        try require(seeded < prepared, "seeded CONFIG did not precede prepare")
        _ = try checkLargeStatus(rows, name: "large-pending-status", revision: prepared, generation: 1,
                                 objects: 4, copying: true)
        let growth = try report(rows, "grow")
        try require(growth == ["state=active generation=2 covered=4 scanned=4 moving=3 logical_bytes=33554625"],
                    "wrong shared-large copy coverage")
        _ = try checkLargeStatus(rows, name: "large-active-status", revision: committed, generation: 2, objects: 4)
        forbiddenReports = ["large-cold-status"]
    case "reopen":
        _ = try checkLargeStatus(rows, name: "large-cold-status", revision: committed, generation: 2, objects: 4)
        forbiddenReports = ["large-seeded-status", "large-pending-status", "large-active-status", "grow"]
    default:
        throw Failure("invalid phase for large catalog status")
    }
    for name in forbiddenReports {
        try require(!rows.contains { $0.hasPrefix("DUAL_REPORT \(name)") ||
                                    $0.hasPrefix("DUAL_REPORT_END \(name)") },
                    "unexpected \(name) report in \(phase)")
    }
}
