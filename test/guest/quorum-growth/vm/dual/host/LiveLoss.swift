import Foundation

func validateLiveLossStage(_ root: URL) throws {
    let device = try directoryDevice(root)
    for path in ["inputs", "live-loss", "live-loss/bin"] {
        try require(try directoryDevice(root.appendingPathComponent(path)) == device,
                    "live-loss directory crosses a filesystem at \(path)")
    }
    let selector = Data("shared-large-live-loss-v1 owner=4\n".utf8)
    for dir in ["inputs", "live-loss/bin"] {
        try require(try bounded(root.appendingPathComponent("\(dir)/live-loss-plan"), selector.count) == selector,
                    "missing exact live-loss selector")
    }
    let profile = Data("\(sharedLargeProfile)\n".utf8)
    try require(try bounded(root.appendingPathComponent("live-loss/bin/profile"), profile.count) == profile,
                "wrong live-loss guest profile")
}

/// The shell stamps these relay receipts with its current router boot ID.
/// The warm observation is optional per router, but unique and pre-cut.
func liveOwner4Relay(_ rows: [String], slot: Int, boot: String) throws -> (warm: Int?, closed: Bool) {
    let prefix = "DUAL_OWNER4_RELAY "
    let stem = "\(prefix)slot=\(slot) boot=\(boot) state="
    let markers = rows.filter { $0.hasPrefix(prefix) }
    let open = stem + "open", closed = stem + "closed"
    if markers.isEmpty {
        try require(try one(rows, "DUAL_ROUTER ") == nil, "missing open owner4 relay at slot \(slot)")
        return (nil, false)
    }
    if try one(rows, "DUAL_ROUTER ") != nil {
        try ordered(rows, [open, "DUAL_ROUTER "])
    } else {
        try require(markers == [open], "invalid owner4 relay receipt before router readiness")
        return (nil, false)
    }

    let warm = try one(markers, stem + "warm ")
    var expected = [open]
    var bytes: Int?
    if let warm {
        let fields = try words(warm)
        guard let count = number(fields["bytes"]), ((1 << 20)...(1 << 30)).contains(count),
              warm == "\(stem)warm bytes=\(count)" else {
            throw Failure("invalid warm owner4 payload receipt")
        }
        try ordered(rows, ["DUAL_ROUTER ", warm])
        expected.append(warm)
        bytes = count
    }
    let fenced = markers.last == closed
    if fenced {
        try ordered(rows, [warm ?? "DUAL_ROUTER ", closed])
        expected.append(closed)
    }
    try require(markers == expected, "invalid or reordered owner4 relay receipts at slot \(slot)")
    return (bytes, fenced)
}

func validateLiveWarm(_ control: [String], cut: RecoveryCut) throws {
    let cold = try verifyLargeConfig(control, stage: "cold", bootstrap: cut.bootstrap)
    try require(cold.revision == cut.revision && cold.bytes == cut.config,
                "live-loss warm probe changed the retained placement")
    try ordered(control, ["DUAL_COLD ", "DUAL_LARGE_CONFIG ", "DUAL_REPORT large-cold-status",
                          "DUAL_REPORT_END large-cold-status"])
    _ = try checkLargeStatus(control, name: "large-cold-status", revision: cut.revision, generation: 2, objects: 4)
    guard let status = control.firstIndex(of: "DUAL_REPORT_END large-cold-status"),
          let begin = control.firstIndex(of: "DUAL_REPORT large-cold"),
          let end = control.firstIndex(of: "DUAL_REPORT_END large-cold"),
          status < begin, end - begin == 23,
          control.filter({ $0 == "DUAL_REPORT large-cold" || $0 == "DUAL_REPORT_END large-cold" }).count == 2 else {
        throw Failure("invalid live-loss warm report boundaries")
    }
    try validateLargeProbes(Array(control[(begin+1)..<end]), verb: "large-cold", pins: cut.pins)
}

func validateLiveStreamWarm(_ control: [String], cut: RecoveryCut) throws {
    try validateLiveWarm(control, cut: cut)
    guard let coldEnd = control.firstIndex(of: "DUAL_REPORT_END large-cold"),
          let warmStart = control.firstIndex(of: "DUAL_REPORT large-live-warm"),
          coldEnd < warmStart else {
        throw Failure("live stream warm report precedes the cold probe")
    }
    try validateLargeProbes(report(control, "large-live-warm"), verb: "large-live-warm", pins: cut.pins)
}

func validateLiveHeld(_ control: [String], cut: RecoveryCut) throws {
    try validateLargeProbes(report(control, "large-live-held"), verb: "large-live-held", pins: cut.pins)
}

func validateLiveLossReports(_ control: [String], cut: RecoveryCut) throws {
    var expected = ["DUAL_BOOT", "DUAL_LARGE_PROFILE", "DUAL_BOOTSTRAP", "DUAL_COLD", "DUAL_LARGE_CONFIG"]
    for name in ["large-cold-status", "large-cold", "large-live-warm", "large-live-held",
                 "large-disk-loss", "large-live-loss-status"] {
        expected += ["DUAL_REPORT \(name)", "DUAL_REPORT_END \(name)"]
    }
    expected += ["DUAL_LARGE_SPOOL", "DUAL_CONTROL_COMPLETE"]
    let observed = control.compactMap { row -> String? in
        guard row.hasPrefix("DUAL_"), !row.hasPrefix("DUAL_EXEC ") else { return nil }
        return row.hasPrefix("DUAL_REPORT") ? row : String(row.prefix { $0 != " " })
    }
    try require(observed == expected, "unexpected or reordered live-loss control reports")
    try validateLiveStreamWarm(control, cut: cut)
    try validateLiveHeld(control, cut: cut)
    _ = try checkLargeStatus(control, name: "large-live-loss-status", revision: cut.revision, generation: 2, objects: 4)
    try validateLargeProbes(report(control, "large-disk-loss"), verb: "large-disk-loss", pins: cut.pins)
}

func verifyLiveLoss(_ root: URL) throws {
    try validateLiveLossStage(root)
    let cut = try recoveryCut(root)
    let launch = try largeLaunch(root, phase: "live-loss", recovery: cut)
    let disks = try (1...slots).map { try diskID(root.appendingPathComponent("fresh/images/node\($0)/disk.img")) }
    try require(disks == cut.disks && launch.disks == cut.disks,
                "live-loss did not use the original verified images")
    try require(try verifiedLargeManifest(root.appendingPathComponent("live-loss"), "live-loss", launch.rows) == cut.manifest,
                "live-loss executable manifest differs from the prior boots")
    print("DUAL_LIVE_LOSS_VERIFIED ms=\(launch.duration) revision=\(cut.revision) generation=2 owner=4 warm_direct_copies=12 degraded_direct_copies=9 routed_results_per_probe=10 held_stream_reads=2")
}
