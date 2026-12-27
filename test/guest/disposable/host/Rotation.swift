import CryptoKit
import Foundation

// Verify the rolling exchange before forwarding receipts or opening the next
// probe window. The original four member pins always follow guest-slot order.
final class Rotation {
    static let markers = ["original-1", "original-2", "cas0-cut", "substitute"]
    static let tags = ["DLAB_ORIGINAL": "json=", "DLAB_PREPARED": "json=", "DLAB_ACTIVE": "json="]
    static let bare: Set<String> = ["DLAB_VERIFIED", "DLAB_RESTORED"]

    enum Probe: String {
        case seed = "roll-seed"
        case reopen = "roll-reopen"
        case down = "roll-down"
        case refill = "roll-refill"
        case steady = "roll-steady"
    }

    private enum Report: String {
        case original, prepared, active
    }

    private struct Members {
        let cas0: String
        let cas1: String
        let candidate: String
        let layout: SHA256.Digest

        init(cas0: String, cas1: String, ac0: String, ac1: String, candidate: String) {
            self.cas0 = cas0
            self.cas1 = cas1
            self.candidate = candidate
            layout = SHA256.hash(data: Data(seal(
                "forge-disposable-layout-v1\ncas 19101=\(cas0),19102=\(cas1)\nactions 19201=\(ac0),19202=\(ac1)\n"
            ).utf8))
        }
    }

    private struct Roster {
        let members: Members
        let roots: [String]
        let leader: Int
        let fleet: String
        let original: String
        let successor: String

        init(members: Members, roots: [String]) {
            self.members = members
            self.roots = roots
            leader = roots[0] < roots[1] ? 0 : 1
            var domain = Data("forge-disposable-rolling-root-v1\n".utf8)
            domain.append(contentsOf: members.layout)
            let base = hex(SHA256.hash(data: domain))
            let sorted = roots.sorted().joined(separator: ",")
            fleet = hash(seal("forge-disposable-live-fleet-v1\nbase \(base)\nroots \(sorted)\n"))

            let prefix = "forge-disposable-roster-v1\n\(hex(members.layout)) \(fleet) "
            let originalCAS = "19101=\(members.cas0),19102=\(members.cas1)"
            original = hash("\(prefix)0 \(zeros)\ninitial\n\(originalCAS)\n")
            let nextCAS = "19103=\(members.candidate),19102=\(members.cas1)"
            successor = hash("\(prefix)1 \(original)\nreplace 0 19101=\(members.cas0)\n\(nextCAS)\n")
        }

        func receipt(_ report: Report, from index: Int) -> String {
            let initial = report == .original
            let first = initial ? "19101=\(members.cas0)" : "19103=\(members.candidate)"
            // Compare all eleven fields in serde_json's canonical key order.
            let fields = [
                "\"base_sha256\":\"\(hex(members.layout))\"",
                "\"cas\":[\"\(first)\",\"19102=\(members.cas1)\"]",
                "\"change\":\"\(initial ? "initial" : "replace")\"",
                "\"fleet_sha256\":\"\(fleet)\"",
                "\"generation\":\(initial ? 0 : 1)",
                "\"head_sha256\":\"\(initial ? original : successor)\"",
                "\"parent_sha256\":\"\(initial ? zeros : original)\"",
                "\"phase\":\"\(report == .prepared ? "prepared" : "active")\"",
                "\"proposal_root\":\"\(roots[leader])\"",
                "\"replaced_slot\":\(initial ? "null" : "0")",
                "\"root_id\":\"\(roots[index])\"",
            ]
            return "{\(fields.joined(separator: ","))}"
        }
    }

    private let phase: Phase
    private var members: Members?
    private var roster: Roster?
    private var original = Set<Int>()
    private var prepared = Set<Int>()
    private var active = Set<Int>()
    private var verified = Set<Int>()
    private var substituting = false
    private var expectedProbes: [String] = []
    private var probeIndex = 0
    private(set) var restored = false

    init(phase: Phase) { self.phase = phase }

    func configure(cas0: String, cas1: String, ac0: String, ac1: String, candidate: String) {
        members = Members(cas0: cas0, cas1: cas1, ac0: ac0, ac1: ac1, candidate: candidate)
    }

    func checkLayout(_ layout: String?) throws {
        guard let members, layout == hex(members.layout) else {
            throw Failure("rolling layout differs from the pinned fixture")
        }
    }

    func checkBinding(_ value: String?, roots: [String?]) throws {
        guard let members, let first = roots[0], let second = roots[1] else {
            throw Failure("rolling binding before member and root pins")
        }
        let expected = roster ?? Roster(members: members, roots: [first, second])
        try require(value == expected.fleet, "rolling binding differs from the enrolled roots")
        roster = expected
    }

    private func save(_ report: Report, _ json: String?, from index: Int,
                      mark: (String, Data) throws -> Void) throws {
        guard let roster, let json, json.utf8.count <= 1024,
              json.utf8.elementsEqual(roster.receipt(report, from: index).utf8) else {
            throw Failure("slot \(index + 1) invalid rolling \(report.rawValue) receipt")
        }
        try mark("\(report.rawValue)-\(index + 1)", Data((json + "\n").utf8))
    }

    func observe(_ kind: String, from index: Int, json: String?, go: Bool,
                 mark: (String, Data) throws -> Void) throws {
        try require(index < 2 && go, "rolling event before go or from non-edge slot \(index + 1)")
        switch kind {
        case "DLAB_ORIGINAL":
            try require(phase != .steady && !original.contains(index), "unexpected rolling original")
            try save(.original, json, from: index, mark: mark)
            original.insert(index)
            if original.count == 2 { try beginProbes(phase == .fresh ? .seed : .reopen) }
        case "DLAB_PREPARED":
            guard let roster, substituting, !prepared.contains(index),
                  index == roster.leader || prepared.contains(roster.leader) else {
                throw Failure("unexpected rolling prepare or follower before proposal")
            }
            try save(.prepared, json, from: index, mark: mark)
            prepared.insert(index)
        case "DLAB_ACTIVE":
            try require((phase == .steady || prepared.count == 2) && !active.contains(index),
                        "unexpected rolling activation")
            try save(.active, json, from: index, mark: mark)
            active.insert(index)
        case "DLAB_VERIFIED":
            try require(active.count == 2 && !verified.contains(index), "unexpected rolling verification")
            verified.insert(index)
            if verified.count == 2 {
                try beginProbes(phase == .steady ? .steady : .refill)
                try mark("all-active", Data())
            }
        case "DLAB_RESTORED":
            try require(index == 0 && verified.count == 2 && !restored, "unexpected rolling refill")
            try finishProbes()
            restored = true
        default:
            throw Failure("unhandled rolling event")
        }
    }

    func substitute(mark: (String, Data) throws -> Void) throws {
        try require(phase == .reopen && original.count == 2 && !substituting,
                    "unexpected rolling substitution")
        try mark("substitute", Data())
        substituting = true
    }

    func beginProbes(_ step: Probe) throws {
        guard let members, expectedProbes.isEmpty else { throw Failure("invalid rolling probe window") }
        let records = [(1, 0, 0, 143641), (2, 1, 1, 156056), (8, 1, 0, 172554), (12, 0, 1, 184722)]
        for (id, action, cas, bytes) in records {
            func row(_ mode: String, _ port: Int, _ pin: String = "-") {
                let reportedBytes = mode == "miss" || mode == "owner-absent" ? 0 : bytes
                expectedProbes.append("step=\(step.rawValue) mode=\(mode) port=\(port) id=\(id) "
                    + "ac_slot=\(action) cas_slot=\(cas) bytes=\(reportedBytes) pin=\(pin)")
            }
            if step == .seed || (step == .refill && cas == 0) { row("seed", 19000 + cas) }
            if step == .down && cas == 0 {
                row("miss", 19000)
                row("miss", 19001)
            } else {
                row("verify", 19000)
                row("verify", 19001)
                let replaced = step == .refill || step == .steady
                let firstPort = replaced ? 19103 : 19101
                let firstPin = replaced ? members.candidate : members.cas0
                row("owner-audit", cas == 0 ? firstPort : 19102, cas == 0 ? firstPin : members.cas1)
                if step == .steady {
                    row("owner-absent", cas == 0 ? 19102 : 19103, cas == 0 ? members.cas1 : members.candidate)
                }
            }
        }
        probeIndex = 0
    }

    func observeProbe(_ row: String, from index: Int) throws {
        try require(index == 0 && probeIndex < expectedProbes.count && row == expectedProbes[probeIndex],
                    "unexpected rolling probe row \(probeIndex + 1) from slot \(index + 1)")
        probeIndex += 1
    }

    func finishProbes() throws {
        try require(!expectedProbes.isEmpty && probeIndex == expectedProbes.count,
                    "rolling probe window ended with incomplete evidence")
        expectedProbes.removeAll()
    }
}

private let zeros = String(repeating: "0", count: 64)
private func hex(_ digest: SHA256.Digest) -> String {
    digest.map { String(format: "%02x", $0) }.joined()
}
private func hash(_ text: String) -> String { hex(SHA256.hash(data: Data(text.utf8))) }
private func seal(_ body: String) -> String { "\(body)sha256 \(hash(body))\n" }
