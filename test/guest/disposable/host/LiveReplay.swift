import Foundation

private func verifyLiveInventory(_ files: [String], markers: Set<String>) throws {
    let inputs: Set<String> = ["BUILD.bazel", "bazel", "bazel-run.sh", "bootstrap.sh", "client.sh", "fixture.sh",
                               "fleet.sh", "forge-service", "live.sh", "probe.sh", "quorum-probe", "refusal-proof",
                               "relay", "rootfs.tgz", "run.sh"]
    let expected = inputs.union(markers)
    try require(files.count == expected.count && Set(files) == expected, "unmatched live marker inputs")
}

func testLiveInventory() throws {
    let markers: Set<String> = ["members", "routes-closed"]
    let files = ["BUILD.bazel", "bazel", "bazel-run.sh", "bootstrap.sh", "client.sh", "fixture.sh", "fleet.sh",
                 "forge-service", "live.sh", "members", "probe.sh", "quorum-probe", "refusal-proof", "relay",
                 "rootfs.tgz", "routes-closed", "run.sh"]
    try verifyLiveInventory(files, markers: markers)
    let missing = files.filter { $0 != "refusal-proof" }
    for invalid in [missing, missing + ["wrong-proof"], files + ["wrong-proof"]] {
        do { try verifyLiveInventory(invalid, markers: markers) } catch { continue }
        throw Failure("missing, substituted, or extra refusal proof executable passed")
    }
}

// Independently replay bounded, hash-checked transcripts. The shell
// verifier checks the input and evidence manifests before calling this.
func verifyLive(_ lab: URL) throws {
    func lines(_ path: URL, _ limit: Int64 = 1 << 20) throws -> [String] {
        try regular(path, limit: limit)
        let bytes = try Data(contentsOf: path)
        guard bytes.count <= limit, bytes.last == 10, let text = String(data: bytes, encoding: .utf8) else {
            throw Failure("invalid live transcript framing: \(path.lastPathComponent)")
        }
        return text.replacingOccurrences(of: "\r\n", with: "\n").dropLast().components(separatedBy: "\n")
    }
    func hash(_ text: String) -> Bool {
        text.utf8.count == 64 && text != LiveRoster.zero
            && text.utf8.allSatisfy { (48...57).contains($0) || (97...102).contains($0) }
    }
    var priorDisks: [String]?
    var priorPins: [String]?
    var priorRoots: [String]?
    var boots = Set<String>()
    for phase in [Phase.fresh, .reopen, .restored, .steady] {
        let run = lab.appendingPathComponent(phase.rawValue)
        let bin = run.appendingPathComponent("bin")
        func marker(_ name: String) throws -> [String] { try lines(bin.appendingPathComponent(name), 1024) }
        let members = try marker("members")
        let candidates = try marker("candidates")
        let roots = try marker("roots").joined().components(separatedBy: ",")
        let full = members.flatMap { $0.components(separatedBy: ",") } + candidates
        let ports = [19101, 19102, 19201, 19202, 19103, 19104]
        let pins = full.map { String($0.dropFirst(6)) }
        try require(members.count == 2 && candidates.count == 2 && full.count == 6
                    && full == zip(ports, pins).map { "\($0)=\($1)" }
                    && pins.allSatisfy(hash) && Set(pins).count == 6
                    && roots.count == 2 && Set(roots).count == 2 && roots.allSatisfy(hash),
                    "invalid archived live member roster")
        try require((priorPins == nil || priorPins == pins) && (priorRoots == nil || priorRoots == roots),
                    "member or root identity changed across boots")
        priorPins = pins
        priorRoots = roots
        let roster = LiveRoster(cas: [pins[0], pins[1], pins[4], pins[5]], actions: [pins[2], pins[3]], roots: roots)
        let first = phase == .steady ? 2 : 0
        var hostMarks = ["candidates", "members", "roots", "go"]
        for g in first...(phase == .restored ? 2 : first) {
            if g > first {
                hostMarks += ["prepare-\(g)", "prepared-\(g)-\(roster.leader + 1)", "prepared-\(g)-\(2 - roster.leader)",
                              "active-\(g)-1", "mixed-\(g)", "finish-\(g)", "active-\(g)-2", "verified-\(g)"]
            } else {
                // The first two status reports may arrive in either order.
                hostMarks += ["active-\(g)-either", "active-\(g)-other", "verified-\(g)"]
            }
        }
        let host = try lines(run.appendingPathComponent("host.log"))
        var disks = [String]()
        var lastTime: UInt64 = 0
        let hostBody = try host.map { row -> String in
            guard let separator = row.range(of: " ms=", options: .backwards),
                  let time = UInt64(row[separator.upperBound...]),
                  String(time) == row[separator.upperBound...], time >= lastTime else {
                throw Failure("invalid or reordered host event")
            }
            lastTime = time
            return String(row[..<separator.lowerBound])
        }
        try require(hostBody.first == "HOST_PHASE phase=\(phase.rawValue)" && hostBody.count > 12,
                    "missing host phase")
        for slot in 1...9 {
            let prefix = "HOST_DISK slot=\(slot) id="
            let row = hostBody[slot]
            let parts = row.dropFirst(prefix.count).split(separator: ":", omittingEmptySubsequences: false)
            try require(row.hasPrefix(prefix) && parts.count == 2
                        && parts.allSatisfy { v in UInt64(v).map { String($0) == v } ?? false },
                        "invalid disk identity")
            disks.append(String(row.dropFirst(prefix.count)))
        }
        try require(Set(disks).count == 9 && (priorDisks == nil || disks == priorDisks), "disk identity changed")
        priorDisks = disks
        let actual = Array(hostBody.dropFirst(10))
        if actual.count >= 6 && actual[4] == "HOST_MARK name=active-\(first)-2" {
            hostMarks[4] = "active-\(first)-2"
            hostMarks[5] = "active-\(first)-1"
        } else {
            hostMarks[4] = "active-\(first)-1"
            hostMarks[5] = "active-\(first)-2"
        }
        var expected = hostMarks.map { "HOST_MARK name=\($0)" }
        if phase == .reopen {
            expected += ["HOST_CUT_REQUEST slot=3", "HOST_CUT_CONFIRMED slot=3",
                         "HOST_MARK name=cas0-cut", "HOST_MARK name=routes-closed"]
        }
        expected += ["HOST_MARK name=finish"]
        try require(actual.count == expected.count + 2 && Array(actual.prefix(expected.count)) == expected
                    && actual.last == "HOST_COMPLETE phase=\(phase.rawValue)", "host rollout or closure order differs")
        let lan = actual[expected.count]
        try require(lan.range(of: "^HOST_LAN sent=[1-9][0-9]* drops=0 retries=(0|[1-9][0-9]*)$",
                              options: .regularExpression) != nil, "missing clean LAN evidence")
        let markerNames = Set(expected.compactMap { row in row.hasPrefix("HOST_MARK name=") ? String(row.dropFirst(15)) : nil })
        let files = try FileManager.default.contentsOfDirectory(atPath: bin.path)
        try verifyLiveInventory(files, markers: markerNames)

        for slot in 1...9 {
            let clean = phase != .reopen || slot != 3
            let console = try lines(run.appendingPathComponent("node\(slot).log"))
                .filter { $0.hasPrefix("DLAB_") || $0.hasPrefix("FORGE_VM_EXIT") }
            guard let bootRow = console.first else { throw Failure("missing boot row at slot \(slot)") }
            let parts = bootRow.split(separator: " ")
            guard parts.count == 4, parts[2].hasPrefix("boot="),
                  let boot = UUID(uuidString: String(parts[2].dropFirst(5)))?.uuidString.lowercased(),
                  boots.insert(boot).inserted else { throw Failure("invalid or reused live boot ID") }
            let tag = "slot=\(slot) boot=\(boot) phase=\(phase.rawValue)"
            let row: (String, String) -> String = { "DLAB_\($0) \(tag)\($1)" }
            var want = [row("BOOT", "")]
            if let pinIndex = [3, 4, 5, 6, 8, 9].firstIndex(of: slot) {
                want.append(row("PIN", " pin=\(pins[pinIndex])"))
            }
            if slot <= 2 {
                want += [row("ROOT", " id=\(roots[slot - 1])"), row("BOUND", " fleet=\(roster.fleet)")]
            }
            want.append(row("READY", " layout=\(roster.layout)"))
            if slot <= 2 {
                for g in first...(phase == .restored ? 2 : first) {
                    let states = g == first ? ["active"] : ["prepared", "active"]
                    for state in states {
                        let receipt = roster.receipt(g, state, slot - 1)
                        try require(try marker("\(state)-\(g)-\(slot)") == [receipt],
                                    "rolling transfer differs from the exact expected receipt")
                        want.append(row("LIVE", " generation=\(g) state=\(state) json=\(receipt)"))
                    }
                    want.append(row("LIVE_VERIFIED", " generation=\(g)"))
                }
                if phase == .reopen { want.append(row("CLOSED", "")) }
            }
            if slot == 7 {
                func bazel(_ mode: String, _ counts: String) -> String {
                    row("BAZEL", " mode=\(mode) \(counts) refused=0,0")
                }
                let hits = "first=0,2 second=0,2"
                switch phase {
                case .fresh: want += [bazel("seed", "first=2,0 second=0,2"), row("CHECKED", "")]
                case .reopen:
                    want += [bazel("warm", hits), row("CHECKED", "")]
                    let prefix = row("BAZEL", " mode=down first=1,1 second=1,1 refused=")
                    guard console.count > want.count, console[want.count].hasPrefix(prefix) else {
                        throw Failure("missing outage receipt")
                    }
                    let down = console[want.count]
                    let value = String(down.dropFirst(prefix.count))
                    try require(value.range(of: "^[1-9][0-9]?,[1-9][0-9]?$", options: .regularExpression) != nil,
                                "invalid stopped-shard refusal counts")
                    want += [down, row("DEGRADED", "")]
                case .restored:
                    want += [bazel("return", hits), row("CHECKED", ""), bazel("middle", "first=1,0 second=0,1"),
                             bazel("grown", hits), bazel("carry", "first=0,1 second=0,1")]
                case .steady:
                    want += [bazel("steady", hits), bazel("middle-steady", "first=0,1 second=0,1"), row("CHECKED", "")]
                }
            }
            if clean { want += [row("DONE", ""), "FORGE_VM_EXIT=0"] }
            try require(console == want, "unexpected closure, identity or result for \(phase.rawValue) slot \(slot)")
        }
    }
    print("FORGE_DISPOSABLE_BAZEL_LIVE_TRANSCRIPT_PASS \(lab.path)")
}
