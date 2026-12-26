import Foundation

struct LargeLaunch {
    let disks: [String]
    let boots: Set<String>
    let bootstrap: Data
    let rows: [[String]]
    let duration: Int
}

// Before the second boot, recheck exactly the console snapshots committed
// in host.log. Reuse that same bounded path to audit both completed boots.
func largeLaunch(_ root: URL, phase: String, recovery: RecoveryCut? = nil) throws -> LargeLaunch {
    let dir = root.appendingPathComponent(phase)
    let logs = try largeGuestLogs(dir, phase: phase)
    let host = try lines(dir.appendingPathComponent("host.log"))
    let (disks, duration) = try hostReceipt(host, phase, logs, large: true)
    let live = phase == "live-loss"
    var evidence = Evidence(phase: phase, expectedBootstrap: recovery.map { sha($0.bootstrap) }, large: true,
                            previousBoots: recovery?.boots ?? [], recovery: live ? nil : recovery,
                            liveLoss: live ? recovery : nil)
    let rows = logs.map(\.rows)
    let preStop = rows.map { $0.filter { !$0.hasPrefix("FORGE_VM_EXIT=") } }
    guard case .mark("peers-ready")? = try evidence.next(preStop, replay: live),
          case .bootstrap(_, let data)? = try evidence.next(preStop, replay: live),
          case .mark("go")? = try evidence.next(preStop, replay: live) else {
        throw Failure("incomplete shared-large readiness at \(phase)")
    }
    if live {
        guard case .stopOwner4? = try evidence.next(preStop, replay: true) else {
            throw Failure("missing live owner4 cut")
        }
        try evidence.owner4StopConfirmed()
        guard case .mark("owner4-routes-closed")? = try evidence.next(preStop, replay: true) else {
            throw Failure("missing live owner4 relay closures")
        }
    } else if let recovery {
        guard case .startCandidate? = try evidence.next(preStop, replay: live),
              case .mark("candidate-ready")? = try evidence.next(preStop, replay: live),
              case .mark("owner4-routes-ready")? = try evidence.next(preStop, replay: live),
              case .replace(let pin)? = try evidence.next(preStop, replay: live),
              case .mark("replace-done")? = try evidence.next(preStop, replay: live) else {
            throw Failure("incomplete disk-loss transitions")
        }
        try require(try bounded(dir.appendingPathComponent("bin/recovery-pins"), 130) ==
                    Data("\(recovery.pins[3])\n\(pin)\n".utf8), "recovery handoff differs from candidate")
    }
    guard case .mark("stop")? = try evidence.next(preStop, replay: live) else {
        throw Failure("missing shared-large stop proof")
    }
    try require(try bounded(dir.appendingPathComponent("bin/catalog.conf"), 205) == data,
                "staged bootstrap differs at \(phase)")
    _ = try evidence.next(rows, replay: live)
    try evidence.confirmLargeGuests(rows)
    return LargeLaunch(disks: disks, boots: Set(evidence.boots), bootstrap: data, rows: rows, duration: duration)
}

// Probe names are prefixes of distinct status names. Match whole labels
// and enforce adjacency of each pair of report markers and the CONFIG
// transition it precedes. The typed decoders check the contents separately.
private func largeSequence(_ rows: [String], fresh: Bool) throws {
    var expected = ["DUAL_BOOT", "DUAL_LARGE_PROFILE", "DUAL_BOOTSTRAP"]
    func block(_ name: String) {
        expected += ["DUAL_REPORT \(name)", "DUAL_REPORT_END \(name)"]
    }
    if fresh {
        block("large-seed")
        block("large-seeded-status")
        expected += ["DUAL_PENDING", "DUAL_LARGE_CONFIG"]
        block("large-pending")
        block("large-pending-status")
        block("grow")
        expected += ["DUAL_COMMITTED", "DUAL_LARGE_CONFIG"]
        block("large-active-status")
        block("large-active")
    } else {
        expected += ["DUAL_COLD", "DUAL_LARGE_CONFIG"]
        block("large-cold-status")
        block("large-cold")
    }
    expected += ["DUAL_LARGE_SPOOL", "DUAL_CONTROL_COMPLETE"]
    let observed = rows.compactMap { row -> String? in
        guard row.hasPrefix("DUAL_"), !row.hasPrefix("DUAL_EXEC ") else { return nil }
        if row.hasPrefix("DUAL_REPORT") { return row }
        return String(row.prefix { $0 != " " })
    }
    try require(observed == expected, "unexpected or reordered shared-large control reports")
}

// Bind execution receipts and the cross-boot comparison to one bounded
// read of each manifest.
func verifiedLargeManifest(_ dir: URL, _ phase: String, _ guests: [[String]]) throws -> Data {
    let all = ["forge-service", "quorum-growth-probe", "etcd", "etcdctl", "client", "relay"]
    let data = try bounded(dir.appendingPathComponent("bin/executables"), 1024)
    let manifest = try PendingConsole(data)
    try require(manifest.complete && manifest.lines.count == all.count, "invalid staged executable manifest")
    var exact: [String: String] = [:]
    for (name, row) in zip(all, manifest.lines) {
        let fields = row.split(separator: " ").map(String.init)
        guard fields.count == 3, fields[0] == name, number(fields[1]) != nil, hex(fields[2], count: 64) else {
            throw Failure("invalid staged executable \(name)")
        }
        exact[name] = "DUAL_EXEC name=\(name) bytes=\(fields[1]) sha=\(fields[2])"
    }
    for (index, rows) in guests.enumerated() {
        let tools: [String], next: String
        switch index + 1 {
        case 1:
            (tools, next) = (["forge-service", "quorum-growth-probe", "etcdctl", "client", "relay"], "DUAL_BOOTSTRAP ")
        case 2...7: (tools, next) = (["forge-service"], "OWNER_READY ")
        case 8...10: (tools, next) = (["etcd", "etcdctl"], "VOTER_READY ")
        default:
            let router = ["forge-service", "etcdctl", "relay"]
            (tools, next) = (phase == "fresh" ? router : router + ["quorum-growth-probe"], "DUAL_ROUTER ")
        }
        try require(rows.filter { $0.hasPrefix("DUAL_EXEC ") } == tools.compactMap { exact[$0] },
                    "verified executable set differs at slot \(index + 1)")
        try ordered(rows, ["DUAL_BOOT "] + tools.map { "DUAL_EXEC name=\($0) " } + [next])
    }
    return data
}

private func largePhase(_ root: URL, phase: String) throws -> (LargeLaunch, Int, Data, Data) {
    let dir = root.appendingPathComponent(phase)
    let launch = try largeLaunch(root, phase: phase)
    let guests = launch.rows
    let manifest = try verifiedLargeManifest(dir, phase, guests)
    for rows in guests {
        try ordered(rows, ["DUAL_BOOT ", "DUAL_LARGE_PROFILE "])
    }
    let control = guests[0], fresh = phase == "fresh"
    try largeSequence(control, fresh: fresh)
    let active = try verifyLargeConfig(control, stage: fresh ? "committed" : "cold", bootstrap: launch.bootstrap)
    var prepared: Int?
    if fresh {
        prepared = try verifyLargeConfig(control, stage: "prepared", bootstrap: launch.bootstrap).revision
    }
    try verifyLargeStatus(control, phase: phase, prepared: prepared, committed: active.revision)
    for verb in fresh ? ["large-seed", "large-pending", "large-active"] : ["large-cold"] {
        guard let start = control.firstIndex(of: "DUAL_REPORT \(verb)"),
              let end = control.firstIndex(of: "DUAL_REPORT_END \(verb)"),
              start < end, end - start <= 65 else { throw Failure("missing or oversized probe report") }
        let data = Array(control[(start+1)..<end])
        try require(data.reduce(0) { $0 + $1.utf8.count + 1 } <= 16384, "oversized probe data")
        try validateLargeProbes(data, verb: verb, pins: active.pins)
    }
    return (launch, active.revision, active.bytes, manifest)
}

func verifyLarge(_ root: URL) throws {
    let (a, firstRevision, firstConfig, firstManifest) = try largePhase(root, phase: "fresh")
    let (b, coldRevision, coldConfig, coldManifest) = try largePhase(root, phase: "reopen")
    try require(a.disks == b.disks && a.boots.isDisjoint(with: b.boots) && a.bootstrap == b.bootstrap,
                "shared-large restart changed disks or bootstrap, or reused a boot")
    try require(firstRevision == coldRevision && firstConfig == coldConfig, "cold placement differs from cutover")
    try require(firstManifest == coldManifest, "cold executable manifest differs from fresh")
    print("DUAL_LARGE_VERIFIED fresh_ms=\(a.duration) reopen_ms=\(b.duration) revision=\(firstRevision) receipts=4 moving=3 direct_copies_per_phase=12")
}

func recoveryCut(_ root: URL) throws -> RecoveryCut {
    let (fresh, firstRevision, firstConfig, firstManifest) = try largePhase(root, phase: "fresh")
    let (cold, revision, config, manifest) = try largePhase(root, phase: "reopen")
    try require(fresh.disks == cold.disks && fresh.boots.isDisjoint(with: cold.boots) &&
                fresh.bootstrap == cold.bootstrap && firstRevision == revision &&
                firstConfig == config && firstManifest == manifest, "disk-loss requires verified fresh and reopen")
    let active = try verifyLargeConfig(cold.rows[0], stage: "cold", bootstrap: cold.bootstrap)
    return RecoveryCut(disks: cold.disks, boots: fresh.boots.union(cold.boots),
                       bootstrap: cold.bootstrap, revision: revision, config: config,
                       pins: active.pins, manifest: manifest)
}
