import Foundation

struct RecoveryCut {
    let disks: [String]
    let boots: Set<String>
    let bootstrap: Data
    let revision: Int
    let config: Data
    let pins: [String]
    let manifest: Data
}

func validateDiskLossStage(_ root: URL) throws {
    let device = try directoryDevice(root)
    for path in ["inputs", "disk-loss", "disk-loss/bin", "disk-loss/images", "disk-loss/images/node5"] {
        try require(try directoryDevice(root.appendingPathComponent(path)) == device,
                    "disk-loss directory crosses a filesystem at \(path)")
    }
    let marker = Data("shared-large-disk-loss-v1 owner=4\n".utf8)
    for dir in ["inputs", "disk-loss/bin"] {
        try require(try bounded(root.appendingPathComponent("\(dir)/disk-loss-plan"), marker.count) == marker,
                    "missing exact disk-loss selector")
    }
    let profile = Data("\(sharedLargeProfile)\n".utf8)
    try require(try bounded(root.appendingPathComponent("disk-loss/bin/profile"), profile.count) == profile,
                "wrong disk-loss guest profile")
}

func recoveryCandidate(_ rows: [String], boot: String, oldPins: [String]) throws -> String {
    try ordered(rows, ["DUAL_LARGE_PROFILE ", "DUAL_CANDIDATE ", "OWNER_READY "])
    let row = try required(rows, "DUAL_CANDIDATE ")
    let fields = try words(row)
    guard let pin = fields["pin"], hex(pin, count: 64), pin.contains(where: { $0 != "0" }),
          !oldPins.contains(pin), row == "DUAL_CANDIDATE slot=4 boot=\(boot) pin=\(pin)" else {
        throw Failure("invalid or reused disk-loss candidate pin")
    }
    return pin
}

func validateReplaceResult(_ result: String) throws {
    try require(result == "DUAL_REPLACE_RESULT state=active generation=3 covered=4 scanned=4 verified=3 logical_bytes=33554625",
                "replacement did not cover the exact affected receipts")
}

/// This report is the live gate for writing recovery-pins and releasing replace-go.
func validateCandidateReport(_ rows: [String], cut: RecoveryCut, newPin: String) throws {
    let verb = "large-disk-candidate"
    let probe = try report(rows, verb)
    try require(probe.count == 5, "wrong \(verb) probe count")
    let oldPin = cut.pins[3]
    try validateDiskProbeIdentity(probe[0], verb: verb, op: "candidate", oldPin: oldPin, pin: newPin, code: 0)
    try validateDiskProbeIdentity(probe[1], verb: verb, op: "wrong_pin", oldPin: oldPin, pin: oldPin, code: 14)
    var pins = cut.pins
    pins[3] = newPin
    try validateLargeProbes(Array(probe.dropFirst(2)), verb: verb, pins: pins)
}

private func recoverySequence(_ rows: [String]) throws {
    var expected = ["DUAL_BOOT", "DUAL_LARGE_PROFILE", "DUAL_BOOTSTRAP", "DUAL_COLD", "DUAL_LARGE_CONFIG"]
    func block(_ name: String) {
        expected += ["DUAL_REPORT \(name)", "DUAL_REPORT_END \(name)"]
    }
    block("large-cold-status")
    block("large-disk-loss")
    expected.append("DUAL_DISK_ABSENT")
    block("large-disk-candidate")
    expected.append("DUAL_RECOVERED_CONFIG")
    block("recovered-status")
    block("large-disk-recovered")
    expected += ["DUAL_LARGE_SPOOL", "DUAL_CONTROL_COMPLETE"]
    let observed = rows.compactMap { row -> String? in
        guard row.hasPrefix("DUAL_"), !row.hasPrefix("DUAL_EXEC ") else { return nil }
        if row.hasPrefix("DUAL_REPORT") { return row }
        return String(row.prefix { $0 != " " })
    }
    try require(observed == expected, "unexpected or reordered disk-loss control reports")
}

func validateRecoveryReports(_ rows: [String], cut: RecoveryCut, newPin: String) throws -> Int {
    try recoverySequence(rows)
    try validateLargeProbes(report(rows, "large-disk-loss"), verb: "large-disk-loss", pins: cut.pins)
    try require(try required(rows, "DUAL_DISK_ABSENT ") ==
                "DUAL_DISK_ABSENT owner=4 port=19104 revision=\(cut.revision)",
                "disk-loss absence does not match retained cut")
    try validateCandidateReport(rows, cut: cut, newPin: newPin)
    let cold = try verifyLargeConfig(rows, stage: "cold", bootstrap: cut.bootstrap)
    try require(cold.revision == cut.revision && cold.bytes == cut.config, "degraded phase changed retained CONFIG")
    _ = try checkLargeStatus(rows, name: "large-cold-status", revision: cut.revision, generation: 2, objects: 4)

    let row = try required(rows, "DUAL_RECOVERED_CONFIG ")
    let expected = try expectedDiskLossConfig(cut, newPin: newPin)
    try require(row.utf8.count <= 768, "oversized replacement CONFIG receipt")
    let fields = try words(row)
    guard let revision = number(fields["revision"]), revision > cut.revision,
          row == "DUAL_RECOVERED_CONFIG revision=\(revision) data=\(expected.base64EncodedString())" else {
        throw Failure("replacement CONFIG differs outside the selected owner pin and lineage")
    }
    _ = try checkLargeStatus(rows, name: "recovered-status", revision: revision, generation: 3, objects: 4)
    var pins = cut.pins
    pins[3] = newPin
    let verb = "large-disk-recovered"
    let probe = try report(rows, verb)
    try require(probe.count == 23, "wrong \(verb) probe count")
    try validateDiskProbeIdentity(probe[0], verb: verb, op: "replacement", oldPin: cut.pins[3], pin: newPin, code: 0)
    try validateLargeProbes(Array(probe.dropFirst()), verb: verb, pins: pins)
    return revision
}

func verifyDiskLoss(_ root: URL) throws {
    try validateDiskLossStage(root)
    let cut = try recoveryCut(root)
    let phase = try largeLaunch(root, phase: "disk-loss", recovery: cut)
    let originals = try (1...slots).map { try diskID(root.appendingPathComponent("fresh/images/node\($0)/disk.img")) }
    let candidate = try diskID(root.appendingPathComponent("disk-loss/images/node5/disk.img"))
    var expected = cut.disks
    expected[4] = candidate
    try require(originals == cut.disks && !originals.contains(candidate) && phase.disks == expected,
                "replacement image is not the sole new volume")
    let dir = root.appendingPathComponent("disk-loss")
    try require(try verifiedLargeManifest(dir, "disk-loss", phase.rows) == cut.manifest,
                "replacement phase changed the original executable manifest")
    let owner = phase.rows[4]
    let boot = try words(required(owner, "DUAL_BOOT "))["boot"] ?? ""
    let pin = try recoveryCandidate(owner, boot: boot, oldPins: cut.pins)
    let revision = try validateRecoveryReports(phase.rows[0], cut: cut, newPin: pin)
    print("DUAL_DISK_LOSS_VERIFIED ms=\(phase.duration) revision=\(revision) generation=3 owner=4 receipts=4 degraded_direct_copies=9 direct_copies=12 routed_results_per_probe=10")
}
