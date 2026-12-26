import Foundation

let liveRepairMarks = baseMarks + [
    "@stop-owner4", "owner4-cut", "owner4-routes-closed", "@rejoin-owner4"
] + owner4RejoinMarks + ["stop"]

func verifiedWarmBytes(_ console: GuestConsole, slot: Int, repairing: Bool) throws -> Int? {
    if repairing {
        return try LiveRepairEvidence.relay(console.rows, slot: slot, boot: console.boot).warm
    }
    return try liveOwner4Relay(console.rows, slot: slot, boot: console.boot).warm
}

func repairHostReceipt(_ host: [String], _ consoles: [GuestConsole],
                       _ rejoin: GuestConsole, _ cut: RecoveryCut, bazel: Bool = false) throws -> Int {
    let (disks, duration) = try hostReceipt(host, "live-repair", consoles, large: true, rejoin: rejoin, bazel: bazel)
    try require(disks == cut.disks && !cut.boots.contains(rejoin.boot) &&
                !consoles.contains { $0.boot == rejoin.boot },
                "rejoin changed a disk or reused an earlier boot")
    return duration
}

// Hash and decode the same complete snapshot. Only the first console of
// slot 5 may end in a partial line. The second must reach a clean shutdown.
private func restartConsole(_ dir: URL, original: GuestConsole) throws -> GuestConsole {
    let data = try bounded(dir.appendingPathComponent(owner4RejoinLog))
    let console = try PendingConsole(data)
    let boot = try words(required(console.lines, "DUAL_BOOT "))
    guard console.complete, let id = boot["boot"], bootID(id),
          boot == ["slot": "5", "phase": "live-repair", "boot": id] else {
        throw Failure("invalid owner4 restart console")
    }
    let tools = original.rows.filter { $0.hasPrefix("DUAL_EXEC ") }
    try require(tools.count == 1 && console.lines.filter { $0.hasPrefix("DUAL_EXEC ") } == tools,
                "rejoined owner4 ran different executables")
    try ordered(console.lines, ["DUAL_BOOT ", "DUAL_LARGE_PROFILE ", "DUAL_EXEC name=forge-service ", "OWNER_READY ",
                                "DUAL_OWNER4_REJOIN ", "OWNER_COMPLETE ", "FORGE_VM_EXIT="])
    let labels = console.lines.filter { $0.hasPrefix("DUAL_") }.map { String($0.prefix { $0 != " " }) }
    try require(labels == ["DUAL_BOOT", "DUAL_LARGE_PROFILE", "DUAL_EXEC", "DUAL_OWNER4_REJOIN"],
                "unexpected second owner4 boot evidence")
    return GuestConsole(rows: console.lines, boot: id, digest: sha(data))
}

func verifyLiveRepair(_ root: URL) throws {
    try validateLiveRepairStage(root)
    let runtime = try verifiedBazelRepairRuntime(root)
    let bazel = runtime != nil
    let cut = try recoveryCut(root)
    let dir = root.appendingPathComponent("live-repair")
    let logs = try largeGuestLogs(dir, phase: "live-repair")
    let rows = logs.map(\.rows)
    if let runtime {
        try verifyBazelRepairPrepare(rows[0], boot: logs[0].boot, runtime: runtime)
    }
    let current = try (1...slots).map { try diskID(root.appendingPathComponent("fresh/images/node\($0)/disk.img")) }
    try require(current == cut.disks, "owner4 repair requires all original disk images")
    try require(try verifiedLargeManifest(dir, "live-repair", rows) == cut.manifest,
                "repair executables differ from earlier boots")
    let rejoin = try restartConsole(dir, original: logs[4])
    let host = try lines(dir.appendingPathComponent("host.log"))
    let duration = try repairHostReceipt(host, logs, rejoin, cut, bazel: bazel)
    let bin = dir.appendingPathComponent("bin")
    for marker in liveRepairMarks where !marker.hasPrefix("@") {
        _ = try bounded(bin.appendingPathComponent(marker), 0)
    }
    try require(try bounded(bin.appendingPathComponent("owner4-restart-boot"), 37) ==
                Data("\(logs[4].boot)\n".utf8), "rejoin did not consume the stopped owner's boot")
    var evidence = Evidence(phase: "live-repair", expectedBootstrap: sha(cut.bootstrap),
                            large: true, previousBoots: cut.boots, liveLoss: cut, bazel: bazel)
    let beforeStop = rows.map { $0.filter { !$0.hasPrefix("FORGE_VM_EXIT=") } }
    guard case .mark("peers-ready")? = try evidence.next(beforeStop, replay: true),
          case .bootstrap(_, let bootstrap)? = try evidence.next(beforeStop, replay: true),
          case .mark("go")? = try evidence.next(beforeStop, replay: true),
          case .stopOwner4? = try evidence.next(beforeStop, replay: true) else {
        throw Failure("missing live-repair readiness or owner4 cut")
    }
    try require(try bootstrap == cut.bootstrap && bounded(bin.appendingPathComponent("catalog.conf"), 205) == bootstrap,
                "live-repair bootstrap changed")
    try evidence.owner4StopConfirmed()
    guard case .mark("owner4-routes-closed")? = try evidence.next(beforeStop, replay: true),
          case .restartOwner4? = try evidence.next(beforeStop, replay: true) else {
        throw Failure("missing live-repair route closure or durable debt before restart")
    }
    for mark in owner4RejoinMarks + ["stop"] {
        guard case .mark(let actual)? = try evidence.next(beforeStop, replay: true, rejoin: rejoin.rows),
              actual == mark else { throw Failure("incomplete owner4 transition \(mark)") }
    }
    _ = try evidence.next(rows, replay: true, rejoin: rejoin.rows)
    try evidence.confirmLargeGuests(rows, rejoin: rejoin.rows)
    try require(evidence.owner4RejoinBoot == rejoin.boot && Set(evidence.boots).isDisjoint(with: cut.boots),
                "repair reused an earlier guest boot")
    let verdict = bazel ? "DUAL_BAZEL_LIVE_REPAIR_VERIFIED" : "DUAL_LIVE_REPAIR_VERIFIED"
    print("\(verdict) ms=\(duration) revision=\(cut.revision) generation=2 owner=4 degraded_copies=2 repairs_before=1 repaired_copies=3 repairs_after=0")
}
