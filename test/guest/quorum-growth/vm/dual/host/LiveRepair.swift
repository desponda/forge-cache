import Foundation

struct LiveRepairEvidence {
    let cut: RecoveryCut
    let bazel: Bool

    private enum Stage {
        case warm, cut, debt, restart, routes, repaired, final, done
    }

    private var stage: Stage = .warm
    private var controlPrefix: [String] = []
    private var checkedLiveControlCount: Int?
    private var rejoinPrefix: [String] = []
    private(set) var rejoinedBoot: String?
    var readyToStop: Bool { stage == .done }
    var awaitingStop: Bool { stage == .cut }

    init(cut: RecoveryCut, bazel: Bool = false) {
        self.cut = cut
        self.bazel = bazel
    }

    private static let reportNames = [
        "large-cold-status", "large-repair-warm", "large-repair-degraded", "large-debt-status",
        "large-repaired-status", "large-repair-final"
    ]

    private func checkControl(_ control: [String], replay: Bool) throws {
        let base = ["DUAL_BOOT", "DUAL_LARGE_PROFILE", "DUAL_BOOTSTRAP", "DUAL_COLD", "DUAL_LARGE_CONFIG"]
        let reports = Self.reportNames.flatMap { ["DUAL_REPORT \($0)", "DUAL_REPORT_END \($0)"] }
        let expected = base + reports + ["DUAL_LARGE_SPOOL", "DUAL_CONTROL_COMPLETE"]
        if bazel { _ = try validateBazelRepair(control, cut: cut, complete: false) }
        let observed = repairControlMarkers(control, bazel: bazel)
        try require(expected.starts(with: observed), "unexpected or reordered live-repair control evidence")
        let allowedReports: Int
        switch stage {
        case .warm, .cut: allowedReports = 2
        case .debt, .restart, .routes: allowedReports = 4
        case .repaired: allowedReports = 5
        case .final, .done: allowedReports = 7
        }
        try require(replay || observed.count <= base.count + allowedReports * 2,
                    "live-repair controller passed an unreleased gate")
    }

    private func checkBazelSource(_ lines: [[String]]) throws {
        try require(!lines.dropFirst().contains { $0.contains { $0.hasPrefix("DUAL_BAZEL") } },
                    "Bazel live-repair evidence outside the controller console")
    }

    func checkBeforeGo(_ lines: [[String]], boots: [String]) throws {
        try checkBazelSource(lines)
        try require(repairControlMarkers(lines[0]).allSatisfy {
            ["DUAL_BOOT", "DUAL_LARGE_PROFILE", "DUAL_BOOTSTRAP"].contains($0)
        }, "live-repair controller started before go")
        for index in [10, 11] {
            let seen = try Self.relay(lines[index], slot: index + 1, boot: boots[index])
            try require(seen.warm == nil && !seen.closed && !seen.reopened,
                        "live-repair owner4 route activity preceded go")
        }
    }

    static func relay(_ rows: [String], slot: Int, boot: String) throws -> (warm: Int?, closed: Bool, reopened: Bool) {
        let reopened = "DUAL_OWNER4_RELAY slot=\(slot) boot=\(boot) state=reopened"
        let count = rows.filter { $0 == reopened }.count
        try require(count <= 1, "duplicate reopened owner4 relay at slot \(slot)")
        let original = try liveOwner4Relay(rows.filter { $0 != reopened }, slot: slot, boot: boot)
        if count == 1 {
            try require(original.closed, "owner4 relay reopened without closing at slot \(slot)")
            try ordered(rows, ["DUAL_OWNER4_RELAY slot=\(slot) boot=\(boot) state=closed", reopened])
        }
        return (original.warm, original.closed, count == 1)
    }

    private func rejoin(_ rows: [String], boots: [String], priorBoots: Set<String>) throws -> String? {
        try require(!rows.contains { $0.hasPrefix("DUAL_FAIL ") || $0.hasPrefix("QUORUM_VM_FAIL ") ||
            $0.hasPrefix("QUORUM_GROWTH_FAIL ") }, "rejoining owner failed")
        try require(!rows.contains { $0.hasPrefix("DUAL_BAZEL") },
                    "Bazel live-repair evidence on the second owner4 console")
        guard let line = try one(rows, "DUAL_BOOT ") else {
            try require(try one(rows, "OWNER_READY ") == nil && one(rows, "DUAL_OWNER4_REJOIN ") == nil,
                        "owner4 rejoin evidence preceded boot")
            return nil
        }
        let fields = try words(line)
        guard let boot = fields["boot"], bootID(boot),
              fields == ["slot": "5", "phase": "live-repair", "boot": boot],
              !boots.contains(boot), !priorBoots.contains(boot), !cut.boots.contains(boot) else {
            throw Failure("invalid or reused owner4 rejoin boot")
        }
        let profile = try one(rows, "DUAL_LARGE_PROFILE ")
        let ready = try one(rows, "OWNER_READY ")
        let pin = try one(rows, "DUAL_OWNER4_REJOIN ")
        if let profile {
            try require(profile == "DUAL_LARGE_PROFILE slot=5 phase=live-repair boot=\(boot) profile=\(sharedLargeProfile)",
                        "invalid rejoined owner profile")
            try ordered(rows, ["DUAL_BOOT ", "DUAL_LARGE_PROFILE "])
        }
        if let ready {
            try require(ready == "OWNER_READY slot=4 phase=reopen boot=\(boot) endpoint=\(roster[3])",
                        "owner4 did not strictly reopen its original endpoint")
            try ordered(rows, ["DUAL_LARGE_PROFILE ", "OWNER_READY "])
        }
        guard let pin else { return nil }
        try require(cut.pins.count == 6 && pin == "DUAL_OWNER4_REJOIN slot=5 boot=\(boot) pin=\(cut.pins[3])",
                    "rejoined owner4 does not prove its original pin")
        try ordered(rows, ["OWNER_READY ", "DUAL_OWNER4_REJOIN "])
        return boot
    }

    mutating func next(_ lines: [[String]], boots: [String], priorBoots: Set<String>,
                       stopped: Bool, rejoinRows: [String]?, replay: Bool) throws -> Action? {
        try checkBazelSource(lines)
        let control = lines[0]
        try require(control.starts(with: controlPrefix), "live-repair controller console changed")
        // Each live gate admits at least as much of the controller sequence
        // as the previous one. Check unchanged snapshots for prefix integrity
        // above, and keep polling the other consoles for their own witnesses.
        if replay || checkedLiveControlCount != control.count {
            try checkControl(control, replay: replay)
            if !replay { checkedLiveControlCount = control.count }
        }
        controlPrefix = control
        try require(replay || rejoinRows == nil || [.restart, .routes, .repaired, .final, .done].contains(stage),
                    "owner4 second console appeared before restart")
        let observedBoot: String?
        if let rejoinRows {
            try require(rejoinRows.starts(with: rejoinPrefix), "live-repair second console changed")
            rejoinPrefix = rejoinRows
            observedBoot = try rejoin(rejoinRows, boots: boots, priorBoots: priorBoots)
            if let rejoinedBoot {
                try require(observedBoot == rejoinedBoot, "rejoined owner4 identity changed")
            }
            if !replay && stage != .done {
                try require(try one(rejoinRows, "OWNER_COMPLETE ") == nil && one(rejoinRows, "FORGE_VM_EXIT=") == nil,
                            "rejoining owner4 stopped before the stop marker")
            }
        } else {
            try require(rejoinPrefix.isEmpty, "live-repair second console disappeared")
            observedBoot = nil
        }
        let left = try Self.relay(lines[10], slot: 11, boot: boots[10])
        let right = try Self.relay(lines[11], slot: 12, boot: boots[11])
        try require(replay || stopped || (!left.closed && !right.closed), "owner4 relay closed before the cut")
        try require(replay || rejoinedBoot != nil || (!left.reopened && !right.reopened),
                    "owner4 relay reopened before pin confirmation")
        // Offline replay may already have the complete controller console.
        // Apply the same stage check to its prefix ending at the gate.
        func through(_ name: String) -> [String]? {
            guard let end = control.firstIndex(of: "DUAL_REPORT_END \(name)") else { return nil }
            return replay ? Array(control[...end]) : control
        }

        switch stage {
        case .warm:
            guard let warm = through("large-repair-warm"), let bytes = left.warm ?? right.warm else { return nil }
            try validateRepairWarm(warm, cut: cut, bazel: bazel)
            stage = .cut
            return .stopOwner4(slot: left.warm == nil ? 12 : 11, bytes: bytes)
        case .cut:
            guard stopped, left.closed, right.closed else { return nil }
            stage = .debt
            return .mark("owner4-routes-closed")
        case .debt:
            guard let debt = through("large-debt-status") else { return nil }
            try validateRepairDebt(debt, cut: cut, bazel: bazel)
            stage = .restart
            return .restartOwner4
        case .restart:
            guard let boot = observedBoot else { return nil }
            rejoinedBoot = boot
            stage = .routes
            return .mark("owner4-rejoined")
        case .routes:
            guard left.reopened, right.reopened else { return nil }
            stage = .repaired
            return .mark("owner4-routes-ready")
        case .repaired:
            guard let repaired = through("large-repaired-status") else { return nil }
            try validateRepairComplete(repaired, cut: cut, bazel: bazel)
            stage = .final
            return .mark("owner4-repair-complete")
        case .final:
            guard let complete = try one(control, "DUAL_CONTROL_COMPLETE") else { return nil }
            try require(complete == "DUAL_CONTROL_COMPLETE boot=\(boots[0])",
                        "invalid live-repair controller terminal boot")
            try validateRepairReports(control, cut: cut, bazel: bazel)
            stage = .done
            return .mark("stop")
        case .done: return nil
        }
    }

    func confirmRejoin(_ rows: [String], boots: [String], priorBoots: Set<String>) throws {
        guard readyToStop, let boot = try rejoin(rows, boots: boots, priorBoots: priorBoots),
              boot == rejoinedBoot else {
            throw Failure("missing verified owner4 replacement console")
        }
        try require(rows.starts(with: rejoinPrefix) && one(rows, "FORGE_VM_EXIT=") == "FORGE_VM_EXIT=0" &&
                    finished(rows) && required(rows, "OWNER_COMPLETE ") ==
                        "OWNER_COMPLETE slot=4 phase=reopen boot=\(boot) status=0",
                    "rejoined owner4 did not complete cleanly")
        try ordered(rows, ["DUAL_OWNER4_REJOIN ", "OWNER_COMPLETE ", "FORGE_VM_EXIT="])
    }
}
