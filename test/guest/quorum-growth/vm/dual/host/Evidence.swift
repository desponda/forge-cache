import Foundation
import CryptoKit

struct Failure: Error, CustomStringConvertible {
    let description: String
    init(_ description: String) { self.description = description }
}

func require(_ value: Bool, _ message: String) throws {
    if !value { throw Failure(message) }
}

let slots = 12
let consoleLimit = 1 << 20
let sharedLargeProfile = "shared-large-append-v1"
let endpoint = "127.0.0.1:19000"
let roster = (1...6).map { "192.0.2.\(4 * $0 - 2):\(19100 + $0)" } +
             (1...3).map { "http://198.51.100.\($0 + 1):\(19200 + $0)" }

func sha(_ data: Data) -> String { SHA256.hash(data: data).map { String(format: "%02x", $0) }.joined() }
func hex(_ value: String, count: Int) -> Bool {
    value.utf8.count == count && value.utf8.allSatisfy { (48...57).contains($0) || (97...102).contains($0) }
}
func bootID(_ value: String) -> Bool {
    UUID(uuidString: value)?.uuidString.lowercased() == value &&
    value != "00000000-0000-0000-0000-000000000000"
}
func words(_ line: String) throws -> [String: String] {
    var result: [String: String] = [:]
    for token in line.split(separator: " ").dropFirst() {
        guard let delimiter = token.firstIndex(of: "="), delimiter != token.startIndex else {
            throw Failure("invalid field in \(line.prefix(80))")
        }
        let key = String(token[..<delimiter]), value = String(token[token.index(after: delimiter)...])
        try require(!value.isEmpty && result.updateValue(value, forKey: key) == nil, "duplicate or empty field \(key)")
    }
    return result
}
func number(_ text: String?) -> Int? {
    guard let text, let value = Int(text), value > 0 && String(value) == text else { return nil }
    return value
}
func identity(_ text: String?) -> Bool {
    guard let text else { return false }
    let parts = text.split(separator: ":")
    return parts.count == 2 && parts.allSatisfy { number(String($0)) != nil }
}
func one(_ lines: [String], _ prefix: String) throws -> String? {
    let rows = lines.filter { $0.hasPrefix(prefix) }
    try require(rows.count <= 1, "duplicate \(prefix)")
    return rows.first
}
func finished(_ lines: [String]) -> Bool { lines.last == "FORGE_VM_EXIT=0" }

// Validate the fixed generation-one bootstrap against the live private voter
// roster before exposing it to either router's read-only share.
func largeBootstrap(_ data: Data, _ consoles: [[String]], phase: String) throws {
    let bytes = Array(data)
    try require(bytes.count == 205 &&
                bytes.prefix(24).elementsEqual("forge-catalog-config-2L\0".utf8) &&
                sha(Data(bytes.prefix(173))) == bytes.suffix(32).map { String(format: "%02x", $0) }.joined(),
                "invalid shared-large bootstrap envelope")
    func little(_ offset: Int, _ width: Int) -> UInt64 {
        (0..<width).reduce(0) { $0 | (UInt64(bytes[offset + $1]) << (8 * $1)) }
    }
    let cluster = little(24, 8)
    try require(cluster != 0 && little(32, 8) == 1 && bytes[70] == 1, "wrong initial catalog roster")
    var voters = Set<UInt64>(), owners = Set<Data>()
    for i in 0..<3 {
        let voter = little(40 + 10 * i, 8)
        try require(voter != 0 && voters.insert(voter).inserted &&
                    little(48 + 10 * i, 2) == UInt64(19201 + i), "wrong bootstrap voter")
        let row = try words(required(consoles[7 + i], "VOTER_IDENTITY "))
        try require(row == ["slot": String(i + 1), "phase": phase, "cluster": String(cluster), "member": String(voter)], "bootstrap voter differs from live voter")
        let offset = 71 + 34 * i
        let owner = Data(bytes[(offset + 2)..<(offset + 34)])
        try require(little(offset, 2) == UInt64(19101 + i) && owner.contains { $0 != 0 } &&
                    owners.insert(owner).inserted, "wrong bootstrap owner")
    }
}

enum Action {
    case mark(String)
    case bootstrap(String, Data)
    case stopB
    case stopOwner4(slot: Int, bytes: Int)
    case restartOwner4
    case startCandidate
    case replace(String)
}

struct Evidence {
    let phase: String
    let expectedBootstrap: String?
    let large: Bool
    let previousBoots: Set<String>
    let recovery: RecoveryCut?
    let liveLoss: RecoveryCut?
    private var liveRepair: LiveRepairEvidence?
    private let bazel: Bool

    init(phase: String, expectedBootstrap: String?, large: Bool = false, previousBoots: Set<String> = [], recovery: RecoveryCut? = nil, liveLoss: RecoveryCut? = nil, bazel: Bool = false) {
        self.phase = phase
        self.expectedBootstrap = expectedBootstrap
        self.large = large
        self.previousBoots = previousBoots
        self.recovery = recovery
        self.liveLoss = liveLoss
        self.bazel = bazel
        self.liveRepair = phase == "live-repair" ? liveLoss.map { LiveRepairEvidence(cut: $0, bazel: bazel) } : nil
    }
    private(set) var boots = Array(repeating: "", count: slots)
    private(set) var step = 0
    private(set) var pin = ""
    private(set) var routerBStopped = false
    private(set) var owner4Stopped = false
    private var aHeld: [String: String]?
    private var candidatePin: String?
    private static let outage = ["offline", "owner", "voter"]

    var readyToStop: Bool {
        liveRepair?.readyToStop ?? (step == (liveLoss != nil ? 6 : recovery != nil ? 9 : !large && phase == "fresh" ? 14 : 4))
    }
    var owner4RejoinBoot: String? { liveRepair?.rejoinedBoot }

    private func rolePhase(_ index: Int) -> String {
        if liveLoss != nil { return "reopen" }
        return recovery == nil ? phase : index == 4 ? "fresh" : "reopen"
    }

    mutating func forceStopConfirmed() throws {
        try require(!large && phase == "fresh" && step == 5 && !routerBStopped && !boots[11].isEmpty,
                    "unexpected router B force-stop completion")
        routerBStopped = true
    }

    mutating func owner4StopConfirmed() throws {
        let cutRequested = liveRepair?.awaitingStop ?? (liveLoss != nil && step == 4)
        try require(cutRequested && !owner4Stopped && !boots[4].isEmpty,
                    "unexpected owner4 force-stop completion")
        owner4Stopped = true
    }

    private func role(_ index: Int, _ label: String, _ rows: [String]) throws -> [String: String]? {
        let name = index < 7 ? "OWNER" : "VOTER"
        guard let row = try one(rows, "\(name)_\(label) ") else { return nil }
        let fields = try words(row)
        try require(fields["slot"] == String(index < 7 ? index : index - 6) &&
            fields["phase"] == rolePhase(index) && fields["boot"] == boots[index] && fields["endpoint"] == roster[index-1],
            "role identity mismatch for slot \(index+1)")
        if large && label == "READY" { try require(fields.count == 4, "ambiguous peer readiness") }
        if label != "READY" {
            try require(number(fields["pid"]) != nil && number(fields["birth"]) != nil &&
                (label == "OFFLINE" ? fields["status"] == "137" : fields["status"] == nil),
                "invalid role outage witness")
        }
        return fields
    }

    private func router(_ index: Int, _ rows: [String]) throws -> [String: String]? {
        guard let row = try one(rows, "DUAL_ROUTER ") else { return nil }
        let f = try words(row)
        try require(f.count == 7 && f["slot"] == String(index+1) && f["boot"] == boots[index] &&
            f["sha"] == pin && identity(f["parent"]) && identity(f["first"]) && identity(f["second"]) &&
            Set([f["parent"], f["first"], f["second"]]).count == 3 &&
            f["listener"]?.range(of: #"^socket:\[[1-9][0-9]*\]$"#, options: .regularExpression) != nil,
            "wrong live router identity at slot \(index+1)")
        if large {
            let pids = ["parent", "first", "second"].compactMap { f[$0]?.split(separator: ":").first }
            try require(Set(pids).count == 3, "large router reused a process ID")
        }
        return f
    }

    private func held(_ rows: [String], _ prefix: String) throws -> [String: String]? {
        guard let line = try one(rows, prefix) else { return nil }
        let w = try words(line)
        guard let a = try router(10, rows) else { throw Failure("missing original A") }
        try require(w.count == 5 && w["boot"] == boots[10] && w["parent"] == a["parent"] &&
                    w["retired"] == a["first"] && w["survivor"] == a["second"] &&
                    w["listener"] == a["listener"], "A witness is not the original sibling")
        return w
    }

    private func owner4RelayOpen(_ index: Int, _ rows: [String]) throws -> Bool {
        let prefix = "DUAL_OWNER4_RELAY "
        let identity = "\(prefix)slot=\(index+1) boot=\(boots[index]) state="
        let closed = identity + "closed", open = identity + "open"
        let markers = rows.filter { $0.hasPrefix(prefix) }
        try require(markers == [] || markers == [closed] || markers == [closed, open],
                    "invalid owner4 listener witness at slot \(index+1)")
        if !markers.isEmpty {
            try ordered(rows, ["DUAL_LARGE_PROFILE ", closed])
        }
        if try one(rows, "DUAL_ROUTER ") != nil {
            try require(markers.first == closed, "missing closed owner4 listener at slot \(index+1)")
            try ordered(rows, [closed, "DUAL_ROUTER "])
        }
        guard markers.last == open else { return false }
        try ordered(rows, ["DUAL_ROUTER ", open])
        if try one(rows, "DUAL_LARGE_SPOOL ") != nil {
            try ordered(rows, [open, "DUAL_LARGE_SPOOL "])
        }
        return true
    }

    // Live callers supply the physical candidate start fence. Offline replay
    // uses the sealed host marker order and already-complete guest consoles.
    mutating func next(_ lines: [[String]], candidateAttached: Bool? = nil, replay: Bool = false,
                       rejoin: [String]? = nil) throws -> Action? {
        try require(lines.count == slots, "bad console roster")
        try require((phase == "live-repair") == (liveRepair != nil) &&
                    (liveRepair == nil || (large && recovery == nil && candidateAttached == nil)) &&
                    (!bazel || liveRepair != nil),
                    "invalid live-repair phase configuration")
        try require(rejoin == nil || (liveRepair != nil && step >= 3),
                    "unexpected second owner4 console")
        try require(rejoin?.contains { $0.hasPrefix("DUAL_BAZEL") } != true,
                    "Bazel witness appeared in the owner4 restart console")
        var profiles = 0
        var owner4RoutesOpen = 0
        var liveClosed = 0
        var warmRouterA: Int?
        for (index, rows) in lines.enumerated() {
            try require((bazel && index == 0) || !rows.contains { $0.hasPrefix("DUAL_BAZEL") },
                        "misplaced Bazel live-repair witness at slot \(index+1)")
            if let boot = try one(rows, "DUAL_BOOT ") {
                let f = try words(boot)
                try require(f.count == 3 && f["slot"] == String(index+1) &&
                    f["phase"] == phase && bootID(f["boot"] ?? ""), "invalid boot slot \(index+1)")
                boots[index] = f["boot"]!
                try require(!previousBoots.contains(boots[index]), "guest reused a previous boot identity")
            }
            if let profile = try one(rows, "DUAL_LARGE_PROFILE ") {
                try require(large && !boots[index].isEmpty &&
                    profile == "DUAL_LARGE_PROFILE slot=\(index+1) phase=\(phase) boot=\(boots[index]) profile=\(sharedLargeProfile)",
                    "wrong large profile at slot \(index+1)")
                profiles += 1
            }
            if large {
                try require(!rows.contains { ["DUAL_ARM ", "DUAL_A_HELD ", "DUAL_A_PROVED ", "DUAL_A_REPLACED ",
                    "OWNER_OFFLINE ", "VOTER_OFFLINE ", "OWNER_REJOINED ", "VOTER_REJOINED "].contains(where: $0.hasPrefix)
                }, "unexpected outage evidence at slot \(index+1)")
                for (marker, source) in [
                    ("DUAL_DISK_ABSENT ", 0), ("DUAL_RECOVERED_CONFIG ", 0),
                    ("DUAL_CANDIDATE ", 4), ("DUAL_REPLACE_RESULT ", 10), ("DUAL_RECOVERY_SPOOL ", 10)
                ] where rows.contains(where: { $0.hasPrefix(marker) }) {
                    try require(recovery != nil && index == source, "misplaced disk-loss witness at slot \(index+1)")
                }
            }
            let routerRecovery = recovery != nil && (10...11).contains(index)
            let liveRouter = liveLoss != nil && liveRepair == nil && (10...11).contains(index)
            let repairRouter = liveRepair != nil && (10...11).contains(index)
            try require(routerRecovery || liveRouter || repairRouter || !rows.contains { $0.hasPrefix("DUAL_OWNER4_RELAY ") },
                        "misplaced owner4 listener witness at slot \(index+1)")
            if routerRecovery, try owner4RelayOpen(index, rows) {
                try require(candidateAttached == nil || step >= 5, "owner4 listener opened before candidate-ready")
                owner4RoutesOpen += 1
            }

            if liveRouter {
                let receipt = try liveOwner4Relay(rows, slot: index + 1, boot: boots[index])
                if let bytes = receipt.warm {
                    try require(replay || step >= 3, "owner4 payload was observed before go")
                    if index == 10 { warmRouterA = bytes }
                }
                if receipt.closed {
                    try require(replay || owner4Stopped, "owner4 relay closed before the owner stopped")
                    liveClosed += 1
                }
            }
            if liveRepair != nil {
                try require(try one(rows, "DUAL_OWNER4_REJOIN ") == nil,
                            "owner4 rejoin witness outside the second console")
            }
            if liveLoss != nil && index == 4 {
                try require(try one(rows, "OWNER_COMPLETE ") == nil && one(rows, "FORGE_VM_EXIT=") == nil,
                            "force-stopped owner4 reported a clean guest shutdown")
            }

            if let terminal = try one(rows, "FORGE_VM_EXIT=") {
                let controlFinished = index == 0 &&
                    rows.suffix(2).elementsEqual(["DUAL_CONTROL_COMPLETE boot=\(boots[0])", "FORGE_VM_EXIT=0"])
                try require(terminal == "FORGE_VM_EXIT=0" && rows.last == terminal &&
                    ((step >= 3 && controlFinished) || (index != 0 && readyToStop &&
                        !(!large && phase == "fresh" && index == 11))), "unexpected terminal exit at slot \(index+1)")
            }
            try require(!rows.contains { $0.hasPrefix("DUAL_FAIL ") || $0.hasPrefix("QUORUM_VM_FAIL ") ||
                $0.hasPrefix("QUORUM_GROWTH_FAIL ") }, "failure on guest \(index+1)")
        }
        let observed = boots.filter { !$0.isEmpty }
        try require(Set(observed).count == observed.count, "duplicate boot identity")
        let control = lines[0]
        if let liveLoss, liveRepair == nil, !replay {
            let heldEnd = try one(control, "DUAL_REPORT_END large-live-held")
            if step < 5 {
                try require(heldEnd == nil && one(control, "DUAL_REPORT large-live-held") == nil,
                            "held probe reported before owner4-routes-closed")
                try require(try one(control, "DUAL_REPORT large-disk-loss") == nil,
                            "degraded probe started before owner4-routes-closed")
            } else if step == 5 {
                if let degraded = control.firstIndex(of: "DUAL_REPORT large-disk-loss") {
                    guard let heldEnd, let held = control.firstIndex(of: heldEnd), held < degraded else {
                        throw Failure("degraded probe started before the held read report")
                    }
                }
                if heldEnd != nil { try validateLiveHeld(control, cut: liveLoss) }
            }
        }
        if candidateAttached != nil && step < 6 {
            try require(try one(control, "DUAL_REPORT large-disk-candidate") == nil,
                        "candidate probe began before owner4-routes-ready")
        }
        if phase == "reopen" {
            try require(try one(control, "DUAL_ARM ") == nil, "fault in reopen")
        }
        if var repair = liveRepair {
            if step < 3 {
                if !replay { try repair.checkBeforeGo(lines, boots: boots) }
            } else {
                let action = try repair.next(lines, boots: boots, priorBoots: previousBoots,
                                             stopped: owner4Stopped, rejoinRows: rejoin, replay: replay)
                liveRepair = repair
                return action
            }
        }
        switch step {
        case 0:
            let peers = (1...9).filter { recovery == nil || $0 != 4 }
            let peerReady = try peers.allSatisfy { try role($0, "READY", lines[$0]) != nil }
            let bootsReady = boots.enumerated().allSatisfy { (recovery != nil && $0.offset == 4) || !$0.element.isEmpty }
            let profilesReady = !large || profiles == slots || (recovery != nil && profiles == slots - 1)
            guard bootsReady, peerReady, profilesReady else { return nil }
            step = 1
            return .mark("peers-ready")
        case 1:
            guard let row = try one(control, "DUAL_BOOTSTRAP ") else { return nil }
            let f = try words(row)
            guard f.count == 2, let text = f["data"], let bytes = Data(base64Encoded: text),
                  bytes.count == 205, bytes.base64EncodedString() == text else {
                throw Failure("invalid bounded bootstrap encoding")
            }
            if large { try largeBootstrap(bytes, lines, phase: rolePhase(7)) }
            pin = sha(bytes)
            try require(f["sha"] == pin && (expectedBootstrap == nil || expectedBootstrap == pin),
                        "bootstrap digest mismatch")
            step = 2
            return .bootstrap(pin, bytes)
        case 2:
            let a = try router(10, lines[10]), b = try router(11, lines[11])
            guard a != nil, b != nil else { return nil }
            step = 3
            return .mark("go")
        case 3 where liveLoss != nil:
            guard let liveLoss, control.contains("DUAL_REPORT_END large-live-warm") else { return nil }
            try validateLiveStreamWarm(control, cut: liveLoss)
            guard let bytes = warmRouterA else { return nil }
            step = 4
            return .stopOwner4(slot: 11, bytes: bytes)
        case 4 where liveLoss != nil:
            guard owner4Stopped && liveClosed == 2 else { return nil }
            step = 5
            return .mark("owner4-routes-closed")
        case 5 where liveLoss != nil:
            guard let liveLoss, let row = try one(control, "DUAL_CONTROL_COMPLETE ") else { return nil }
            try require(row == "DUAL_CONTROL_COMPLETE boot=\(boots[0])" &&
                        required(control, "DUAL_LARGE_SPOOL ") ==
                            "DUAL_LARGE_SPOOL slot=1 boot=\(boots[0]) path=/data/copy-spool empty=1",
                        "invalid live-loss controller completion")
            try validateLiveLossReports(control, cut: liveLoss)
            step = 6
            return .mark("stop")
        case 3 where recovery != nil:
            guard let recovery, let witness = try one(control, "DUAL_DISK_ABSENT ") else { return nil }
            try require(witness == "DUAL_DISK_ABSENT owner=4 port=19104 revision=\(recovery.revision)",
                        "disk-loss absence does not match retained cut")
            let cold = try verifyLargeConfig(control, stage: "cold", bootstrap: recovery.bootstrap)
            try require(cold.revision == recovery.revision && cold.bytes == recovery.config,
                        "wrong CONFIG before releasing disk-loss candidate")
            _ = try checkLargeStatus(control, name: "large-cold-status", revision: recovery.revision,
                                     generation: 2, objects: 4)
            try ordered(control, ["DUAL_COLD ", "DUAL_LARGE_CONFIG ", "DUAL_REPORT large-cold-status",
                                  "DUAL_REPORT_END large-cold-status", "DUAL_REPORT large-disk-loss",
                                  "DUAL_REPORT_END large-disk-loss", "DUAL_DISK_ABSENT "])
            try validateLargeProbes(report(control, "large-disk-loss"), verb: "large-disk-loss", pins: recovery.pins)
            step = 4
            return .startCandidate
        case 4 where recovery != nil:
            guard let recovery, candidateAttached != false, profiles == slots,
                  try role(4, "READY", lines[4]) != nil else { return nil }
            candidatePin = try recoveryCandidate(lines[4], boot: boots[4], oldPins: recovery.pins)
            step = 5
            return .mark("candidate-ready")
        case 5 where recovery != nil:
            guard owner4RoutesOpen == 2 else { return nil }
            step = 6
            return .mark("owner4-routes-ready")
        case 6 where recovery != nil:
            guard let recovery, let pin = candidatePin,
                  try one(control, "DUAL_REPORT_END large-disk-candidate") != nil else { return nil }
            try ordered(control, ["DUAL_DISK_ABSENT ", "DUAL_REPORT large-disk-candidate",
                                  "DUAL_REPORT_END large-disk-candidate"])
            try validateCandidateReport(control, cut: recovery, newPin: pin)
            step = 7
            return .replace(pin)
        case 7 where recovery != nil:
            guard let result = try one(lines[10], "DUAL_REPLACE_RESULT ") else { return nil }
            let cleanup = try required(lines[10], "DUAL_RECOVERY_SPOOL ")
            try require(cleanup == "DUAL_RECOVERY_SPOOL slot=11 boot=\(boots[10]) path=/data/recovery-spool empty=1",
                        "missing recovery coordinator scratch cleanup")
            try ordered(lines[10], ["DUAL_ROUTER ",
                                    "DUAL_OWNER4_RELAY slot=11 boot=\(boots[10]) state=open",
                                    "DUAL_RECOVERY_SPOOL ", "DUAL_REPLACE_RESULT "])
            try validateReplaceResult(result)
            step = 8
            return .mark("replace-done")
        case 8 where recovery != nil, 3 where large || phase == "reopen":
            guard let row = try one(control, "DUAL_CONTROL_COMPLETE ") else { return nil }
            try require(row == "DUAL_CONTROL_COMPLETE boot=\(boots[0])", "controller identity mismatch")
            if large {
                try require(try one(control, "DUAL_LARGE_SPOOL ") ==
                    "DUAL_LARGE_SPOOL slot=1 boot=\(boots[0]) path=/data/copy-spool empty=1",
                    "missing controller scratch cleanup")
                try ordered(control, ["DUAL_LARGE_SPOOL ", "DUAL_CONTROL_COMPLETE "])
            }
            if let recovery {
                let pin = try recoveryCandidate(lines[4], boot: boots[4], oldPins: recovery.pins)
                try require(pin == candidatePin, "candidate changed after replace-go")
                _ = try validateRecoveryReports(control, cut: recovery, newPin: pin)
            }
            step = recovery == nil ? 4 : 9
            return .mark("stop")
        case 3:
            guard let arm = try one(control, "DUAL_ARM "), let prefix = try one(control, "DUAL_PREFIX "),
                  try one(control, "DUAL_PENDING ") != nil else { return nil }
            let raw = try words(prefix), request = try words(arm)
            try require(raw.count == 2 && request.count == 1 && raw["wire_bytes"] == "16384" &&
                raw["port"] == request["port"] && (1...65535).contains(number(raw["port"]) ?? 0),
                "cannot bind fault to a held client socket")
            step = 4
            return .mark("arm-a")
        case 4:
            guard let state = try held(lines[10], "DUAL_A_HELD ") else { return nil }
            aHeld = state
            step = 5
            return .stopB
        case 5:
            guard routerBStopped, try one(control, "DUAL_PENDING_WRITE ") != nil else { return nil }
            step = 6
            return .mark("check-a")
        case 6:
            guard let proof = try held(lines[10], "DUAL_A_PROVED ") else { return nil }
            try require(proof == aHeld, "survivor changed within fault interval")
            step = 7
            return .mark("resume-a")
        case 7:
            guard let row = try one(lines[10], "DUAL_A_REPLACED ") else { return nil }
            let f = try words(row)
            let retired = aHeld?["retired"]?.split(separator: ":").first.map(String.init)
            let survivor = aHeld?["survivor"]?.split(separator: ":").first.map(String.init)
            try require(f.count == 3 && f["boot"] == boots[10] && f["survivor"] == survivor &&
                number(f["replacement"]) != nil && f["replacement"] != retired &&
                f["replacement"] != survivor, "invalid A replacement")
            step = 8
            return .mark("a-replaced")
        case 8...13:
            let offset = step - 8, index = offset / 2
            let requests = control.filter { $0.hasPrefix("QUORUM_GROWTH ") && $0.contains(" fault_request stage=") }
            try require(requests.count <= index + 1 &&
                zip(requests, Self.outage).allSatisfy { $0.0.hasSuffix(" fault_request stage=\($0.1)") },
                "unexpected outage request")
            guard requests.count == index + 1,
                  try one(control, "DUAL_COMMITTED ") != nil else { return nil }
            if offset % 2 == 0 {
                step += 1
                return .mark(["offline", "rejoin-owner", "rejoin-voter"][index])
            }
            let owner = try role(6, index == 0 ? "OFFLINE" : "REJOINED", lines[6])
            let voter = try role(9, index == 2 ? "REJOINED" : "OFFLINE", lines[9])
            guard (index == 2 || owner != nil) && (index == 1 || voter != nil) else { return nil }
            if index > 0 {
                let slot = index == 1 ? 6 : 9
                let old = try role(slot, "OFFLINE", lines[slot])
                let new = index == 1 ? owner : voter
                try require(old != nil && !(old?["pid"] == new?["pid"] && old?["birth"] == new?["birth"]),
                            "rejoin reused old process")
            }
            step += 1
            if step == 14 { step = 15 }
            return .mark(["offline-confirmed", "owner-confirmed", "voter-confirmed"][index])
        case 15:
            guard let row = try one(control, "DUAL_CONTROL_COMPLETE ") else { return nil }
            try require(row == "DUAL_CONTROL_COMPLETE boot=\(boots[0])", "fresh controller identity mismatch")
            step = 14
            return .mark("stop")
        default: return nil
        }
    }
}

extension Evidence {
    // Keep shutdown supervision separate from the independent workload audit.
    func confirmLargeGuests(_ logs: [[String]], rejoin: [String]? = nil) throws {
        if let liveRepair {
            guard let rejoin else { throw Failure("missing second owner4 console") }
            try liveRepair.confirmRejoin(rejoin, boots: boots, priorBoots: previousBoots)
        } else {
            try require(rejoin == nil, "unexpected second owner4 console")
        }
        for (i, rows) in logs.enumerated() {
            if liveLoss != nil && i == 4 {
                try require(owner4Stopped && one(rows, "FORGE_VM_EXIT=") == nil &&
                            one(rows, "OWNER_COMPLETE ") == nil && role(i, "READY", rows) != nil,
                            "missing abrupt owner4 stop proof")
                continue
            }
            try require(try one(rows, "FORGE_VM_EXIT=") == "FORGE_VM_EXIT=0" && finished(rows),
                        "missing clean exit at slot \(i+1)")
            if (1...9).contains(i) {
                let label = i <= 6 ? "OWNER" : "VOTER"
                let slot = i <= 6 ? i : i - 6
                let f = try words(required(rows, "\(label)_COMPLETE "))
                try require(f.count == 4 && f["slot"] == String(slot) && f["phase"] == rolePhase(i) && f["boot"] == boots[i] &&
                    (f["status"] == "0" || (label == "VOTER" && f["status"] == "143")),
                    "wrong peer shutdown identity at slot \(i+1)")
                try ordered(rows, ["\(label)_READY ", "\(label)_COMPLETE "])
            } else if i >= 10 {
                let slot = i + 1
                try require(try one(rows, "DUAL_ROUTER_COMPLETE ") == "DUAL_ROUTER_COMPLETE slot=\(slot) boot=\(boots[i])",
                            "wrong router shutdown identity at slot \(slot)")
                try require(try one(rows, "DUAL_LARGE_SPOOL ") ==
                    "DUAL_LARGE_SPOOL slot=\(slot) boot=\(boots[i]) path=/data/router-spool empty=1",
                    "missing router scratch cleanup at slot \(slot)")
                try ordered(rows, ["DUAL_ROUTER ", "DUAL_LARGE_SPOOL ", "DUAL_ROUTER_COMPLETE "])
            }
        }
    }
}

func selfTestLargeLaunch() throws {
    var bytes = Data("forge-catalog-config-2L\0".utf8)
    func append(_ value: UInt64, _ width: Int) {
        bytes.append(contentsOf: (0..<width).map { UInt8(truncatingIfNeeded: value >> ($0 * 8)) })
    }
    append(3, 8) // cluster
    append(1, 8) // generation
    for i in 0..<3 {
        append(UInt64(i + 4), 8)
        append(UInt64(19201 + i), 2)
    }
    append(1, 1)
    for i in 0..<3 {
        append(UInt64(19101 + i), 2)
        bytes.append(Data(repeating: UInt8(i + 1), count: 32))
    }
    bytes.append(contentsOf: SHA256.hash(data: bytes))
    var rows = (1...slots).map { slot -> [String] in
        let boot = String(format: "00112233-4455-6677-8899-%012x", slot)
        var rows = ["DUAL_BOOT slot=\(slot) phase=fresh boot=\(boot)",
                    "DUAL_LARGE_PROFILE slot=\(slot) phase=fresh boot=\(boot) profile=\(sharedLargeProfile)"]
        if (2...10).contains(slot) {
            let voter = slot >= 8
            let label = voter ? "VOTER" : "OWNER"
            let roleSlot = voter ? slot - 7 : slot - 1
            if voter { rows.append("VOTER_IDENTITY slot=\(roleSlot) phase=fresh cluster=3 member=\(roleSlot+3)") }
            rows.append("\(label)_READY slot=\(roleSlot) phase=fresh boot=\(boot) endpoint=\(roster[slot-2])")
        }
        return rows
    }
    var evidence = Evidence(phase: "fresh", expectedBootstrap: nil, large: true)
    let profile = rows[11].removeLast()
    try require(try evidence.next(rows) == nil, "readiness without all profile markers")
    rows[11].append(profile)
    guard case .mark("peers-ready")? = try evidence.next(rows) else { throw Failure("valid large peers refused") }

    func rejected(_ bad: Data) throws {
        var candidate = evidence
        var reports = rows
        reports[0].append("DUAL_BOOTSTRAP sha=\(sha(bad)) data=\(bad.base64EncodedString())")
        do { _ = try candidate.next(reports) } catch { return }
        throw Failure("invalid large bootstrap passed")
    }
    var wrong = bytes
    wrong[22] = 0x61
    try rejected(wrong)
    wrong = bytes
    wrong[40] = 9
    wrong.replaceSubrange(173..<205, with: Array(SHA256.hash(data: wrong.prefix(173))))
    try rejected(wrong)
    rows[0].append("DUAL_BOOTSTRAP sha=\(sha(bytes)) data=\(bytes.base64EncodedString())")
    guard case .bootstrap(let hash, let decoded)? = try evidence.next(rows), hash == sha(bytes), decoded == bytes else {
        throw Failure("valid large bootstrap refused")
    }
}
