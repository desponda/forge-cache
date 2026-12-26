import Foundation

@main
struct PendingEvidenceTests {
    private static let disks = (1...10).map { "1:\($0)" }
    private static let boots = (1...10).map { String(format: "11111111-2222-4333-8444-%012d", $0) }
    private static let order = "guest-batch-first"

    private static func ready(_ phase: String) -> [[String]] {
        [["CONTROL_READY phase=\(phase) boot=\(boots[0])"]]
            + (1...6).map { i in
                ["OWNER_READY slot=\(i) phase=\(phase) boot=\(boots[i]) endpoint=192.0.2.\(i * 4 - 2):\(19100 + i)"]
            }
            + (1...3).map { i in
                ["VOTER_READY slot=\(i) phase=\(phase) boot=\(boots[i + 6]) endpoint=http://198.51.100.\(i + 1):\(19200 + i)"]
            }
    }

    private static let offline = [
        "OWNER_OFFLINE slot=6 phase=fresh boot=\(boots[6]) endpoint=192.0.2.22:19106 pid=21 birth=600 status=137",
        "VOTER_OFFLINE slot=3 phase=fresh boot=\(boots[9]) endpoint=http://198.51.100.4:19203 pid=22 birth=600 status=137",
    ]
    private static let rejoined = [
        "OWNER_REJOINED slot=6 phase=fresh boot=\(boots[6]) endpoint=192.0.2.22:19106 pid=23 birth=700",
        "VOTER_REJOINED slot=3 phase=fresh boot=\(boots[9]) endpoint=http://198.51.100.4:19203 pid=24 birth=700",
    ]

    private static func request(_ stage: String) -> String {
        "QUORUM_GROWTH 20.51 fault_request stage=\(stage)"
    }

    private static func reject(_ test: () throws -> Void) {
        do {
            try test()
            preconditionFailure("accepted invalid observations")
        } catch is PendingEvidence.Fault {
            return
        } catch {
            preconditionFailure("unexpected error: \(error)")
        }
    }

    static func main() throws {
        let partialExit = Data("CONTROL_COMPLETE phase=fresh boot=uuid\r\nFORGE_VM_EXIT=0\r".utf8)
        let truncated = try PendingConsole(partialExit)
        precondition(truncated.lines == ["CONTROL_COMPLETE phase=fresh boot=uuid"] && !truncated.ended)
        let finished = try PendingConsole(partialExit + Data([0x0a]))
        precondition(finished.ended && finished.lines.last == "FORGE_VM_EXIT=0")
        let trailing = try PendingConsole(partialExit + Data([0x0a, 0xe2, 0x82]))
        precondition(!trailing.ended && trailing.lines == finished.lines)
        reject { _ = try PendingConsole(Data([0xe2, 0x82, 0x0a])) }

        var model = PendingEvidence(phase: "fresh", order: order, disks: disks)
        var rows = ready("fresh")
        var published: [(String, [String])] = []
        func post(_ marker: String, _ observed: [String]) { published.append((marker, observed)) }

        rows[9] = []
        try model.advance(rows, publish: post)
        precondition(published.isEmpty)
        rows = ready("fresh")
        try model.advance(rows, publish: post)
        precondition(published[0].0 == "go" && published[0].1.count == 11)
        precondition(published[0].1.last == "HOST_SLOT slot=10 boot=\(boots[9]) disk=1:10")

        rows[0].append(request("offline"))
        rows[6].append(offline[0])
        var early = model
        reject { try early.advance(rows, publish: post) }
        rows[6].removeLast()
        try model.advance(rows, publish: post)
        precondition(published.last?.0 == "offline")
        rows[6].append(offline[0])
        try model.advance(rows, publish: post)
        precondition(published.last?.0 == "offline")
        rows[9].append(offline[1].replacingOccurrences(of: "status=137", with: "status=0"))
        var invalid = model
        reject { try invalid.advance(rows, publish: post) }
        rows[9][1] = offline[1].replacingOccurrences(of: boots[9], with: boots[8])
        invalid = model
        reject { try invalid.advance(rows, publish: post) }
        rows[9][1] = offline[1]
        try model.advance(rows, publish: post)
        precondition(published.last?.0 == "offline-confirmed")
        precondition(published.last?.1 == offline.map { "HOST_WITNESS \($0)" })

        rows[0].append(request("owner"))
        try model.advance(rows, publish: post)
        rows[6].append(rejoined[0])
        try model.advance(rows, publish: post)
        rows[0].append(request("voter"))
        try model.advance(rows, publish: post)
        rows[9].append(rejoined[1])
        try model.advance(rows, publish: post)
        rows[0].append("CONTROL_COMPLETE phase=fresh boot=\(boots[0])")
        rows[0].append("FORGE_VM_EXIT=0")
        try model.advance(rows, publish: post)
        precondition(published.map(\.0) == [
            "go", "offline", "offline-confirmed", "rejoin-owner", "owner-confirmed",
            "rejoin-voter", "voter-confirmed", "stop",
        ])

        let hostRows = published.flatMap(\.1)
            + (1...3).map { "LAN phase=fresh boot=\(boots[0]) slot=\($0) sent=1 dropped=0 retries=0" }
        let host = hostRows.joined(separator: "\n") + "\n"
        try PendingEvidence.matchFreshDisks(host, order: order, disks: disks)
        reject { try PendingEvidence.matchFreshDisks(host, order: order, disks: Array(disks.reversed())) }
        reject { try PendingEvidence.matchFreshDisks(host, order: "guest-stream-first", disks: disks) }
        reject { try PendingEvidence.matchFreshDisks(hostRows.dropLast().joined(separator: "\n") + "\n", order: order, disks: disks) }

        let pooledHost = host.replacingOccurrences(
            of: "HOST_PENDING phase=fresh order=\(order)", with: "HOST_POOL phase=fresh"
        )
        try PendingEvidence.matchFreshDisks(pooledHost, order: "pooled", disks: disks)
        reject { try PendingEvidence.matchFreshDisks(host, order: "pooled", disks: disks) }
        reject { try PendingEvidence.matchFreshDisks(pooledHost, order: order, disks: disks) }
        var swapped = disks
        swapped.swapAt(0, 9)
        reject { try PendingEvidence.matchFreshDisks(pooledHost, order: "pooled", disks: swapped) }

        var pooled = PendingEvidence(phase: "fresh", order: "pooled", disks: disks)
        published = []
        try pooled.advance(ready("fresh"), publish: post)
        precondition(published[0].1[0] == "HOST_POOL phase=fresh")

        var cold = PendingEvidence(phase: "reopen", order: "guest-stream-first", disks: disks)
        rows = ready("reopen")
        published = []
        try cold.advance(rows, publish: post)
        rows[0].append(request("offline"))
        var wrongPhase = cold
        reject { try wrongPhase.advance(rows, publish: post) }
        rows[0].removeLast()
        // The controller prints completion and exits after unmount. Its
        // final exit can arrive in the same poll as the completion row.
        var earlyControl = cold
        var premature = rows
        premature[0].append("FORGE_VM_EXIT=0")
        reject { try earlyControl.advance(premature, publish: post) }
        var earlyOwner = cold
        premature = rows
        premature[6].append("FORGE_VM_EXIT=0")
        reject { try earlyOwner.advance(premature, publish: post) }
        var reversedTerminal = cold
        premature = rows
        premature[0].append("FORGE_VM_EXIT=0")
        premature[0].append("CONTROL_COMPLETE phase=reopen boot=\(boots[0])")
        do {
            try reversedTerminal.advance(premature, publish: post)
            print("accepted a controller exit before its completion row")
            exit(1)
        } catch is PendingEvidence.Fault {
            // Reversed terminal rows must never release the role guests.
        }
        rows[0].append("CONTROL_COMPLETE phase=reopen boot=\(boots[0])")
        rows[0].append("FORGE_VM_EXIT=0")
        do {
            try cold.advance(rows, publish: post)
        } catch {
            print("controller exited cleanly before the host polled completion: \(error)")
            exit(1)
        }
        precondition(published.map(\.0) == ["go", "stop"])
        precondition(published[0].1[0] == "HOST_PENDING phase=reopen order=guest-stream-first")
        print("pending launcher observations passed")
    }
}
