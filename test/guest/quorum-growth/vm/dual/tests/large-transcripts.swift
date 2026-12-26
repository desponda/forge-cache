
private struct Transcript {
    let root: URL
    let tools = ["forge-service", "quorum-growth-probe", "etcd", "etcdctl", "client", "relay"]

    func write(_ phase: String, reuseBoot: Bool = false, swapDisk: Bool = false,
               swapTool: Bool = false, omitCopy: Bool = false, rebindTool: Bool = false,
               swapMarkers: (slot: Int, first: String, second: String)? = nil) throws {
        let dir = root.appendingPathComponent(phase)
        let bin = dir.appendingPathComponent("bin")
        try FileManager.default.createDirectory(at: bin, withIntermediateDirectories: true)
        try bootstrap.write(to: bin.appendingPathComponent("catalog.conf"))
        let fresh = phase == "fresh"
        func boot(_ slot: Int) -> String {
            String(format: "12345678-1234-1234-%04d-%012d", fresh || (reuseBoot && slot == 12) ? 1 : 2, slot)
        }
        func toolHash(_ name: String, changed: Bool) -> String {
            sha(Data((name + (changed ? "-different" : "")).utf8))
        }
        let manifest = tools.map { "\($0) 123 \(toolHash($0, changed: rebindTool && $0 == "forge-service"))" }
        try Data((manifest.joined(separator: "\n") + "\n").utf8).write(to: bin.appendingPathComponent("executables"))

        var host = ["HOST_PHASE phase=\(phase)"] + (1...12).map { "HOST_DISK slot=\($0) id=1:\(swapDisk && $0 == 12 ? 23 : $0)" }
        host += ["peers-ready", "bootstrap-ready", "go", "stop"].map { "HOST_MARK name=\($0)" }
        for slot in 1...12 {
            var rows = ["DUAL_BOOT slot=\(slot) phase=\(phase) boot=\(boot(slot))",
                        "DUAL_LARGE_PROFILE slot=\(slot) phase=\(phase) boot=\(boot(slot)) profile=shared-large-append-v1"]
            let names: [String]
            switch slot {
            case 1: names = ["forge-service", "quorum-growth-probe", "etcdctl", "client", "relay"]
            case 2...7: names = ["forge-service"]
            case 8...10: names = ["etcd", "etcdctl"]
            default: names = ["forge-service", "etcdctl", "relay"] + (fresh ? [] : ["quorum-growth-probe"])
            }
            rows += names.map {
                let different = $0 == "forge-service" && (rebindTool || (swapTool && slot == 2))
                return "DUAL_EXEC name=\($0) bytes=123 sha=\(toolHash($0, changed: different))"
            }

            switch slot {
            case 1:
                rows += ["DUAL_BOOTSTRAP sha=\(sha(bootstrap)) data=\(bootstrap.base64EncodedString())"]
                rows += control(fresh: fresh, omitCopy: omitCopy)
                rows += ["DUAL_LARGE_SPOOL slot=1 boot=\(boot(slot)) path=/data/copy-spool empty=1",
                         "DUAL_CONTROL_COMPLETE boot=\(boot(slot))"]
            case 2...10:
                let voter = slot >= 8
                let local = voter ? slot - 7 : slot - 1
                let role = voter ? "VOTER" : "OWNER"
                let address = voter ? "http://198.51.100.\(local+1):\(19200+local)" : "192.0.2.\(4*local-2):\(19100+local)"
                if voter {
                    rows.append("VOTER_IDENTITY slot=\(local) phase=\(phase) cluster=91 member=\([9,7,8][local-1])")
                }
                rows += ["\(role)_READY slot=\(local) phase=\(phase) boot=\(boot(slot)) endpoint=\(address)",
                         "\(role)_COMPLETE slot=\(local) phase=\(phase) boot=\(boot(slot)) status=0"]
            default:
                rows += ["DUAL_ROUTER slot=\(slot) boot=\(boot(slot)) sha=\(sha(bootstrap)) parent=31:9 first=32:10 second=33:11 listener=socket:[77]",
                         "DUAL_LARGE_SPOOL slot=\(slot) boot=\(boot(slot)) path=/data/router-spool empty=1",
                         "DUAL_ROUTER_COMPLETE slot=\(slot) boot=\(boot(slot))"]
            }
            if let swapMarkers, slot == swapMarkers.slot {
                let first = rows.firstIndex { $0.hasPrefix(swapMarkers.first) }!
                let second = rows.firstIndex { $0.hasPrefix(swapMarkers.second) }!
                rows.swapAt(first, second)
            }
            let log = Data((rows.joined(separator: "\n") + "\nFORGE_VM_EXIT=0\n").utf8)
            try log.write(to: dir.appendingPathComponent("node\(slot).log"))
            host.append("HOST_CONSOLE slot=\(slot) boot=\(boot(slot)) sha=\(sha(log))")
        }
        host += (1...4).map { "HOST_LAN slot=\($0) sent=23 drops=0 retries=0 isolated=0" }
        host.append("HOST_COMPLETE phase=\(phase)")
        let log = host.enumerated().map { "\($0.element) ms=\($0.offset)" }.joined(separator: "\n") + "\n"
        try Data(log.utf8).write(to: dir.appendingPathComponent("host.log"))
    }

    private func control(fresh: Bool, omitCopy: Bool) -> [String] {
        let first = "[19101,19102,19103]", next = "[19104,19105,19106]"
        func report(_ name: String, _ data: [String]) -> [String] {
            ["DUAL_REPORT \(name)"] + data + ["DUAL_REPORT_END \(name)"]
        }
        func status(_ name: String, _ revision: Int, _ generation: Int, _ count: Int, pending: Bool = false) -> [String] {
            let groups = generation == 1 ? "[\(first)]" : "[\(first),\(next)]"
            let state = pending ? "copying" : "active"
            let destination = pending ? next : "null", weight = pending ? "1" : "null"
            return report(name, [#"{"state":"\#(state)","revision":\#(revision),"generation":\#(generation),"groups":\#(groups),"destination":\#(destination),"weight":\#(weight),"worker_revision":null,"acks":2,"objects":\#(count),"actions":1,"aborts":0,"repairs":0}"#])
        }
        func probes(_ fixture: ProbeFixture) -> [String] {
            // The wire vectors use 01 through 06 as raw pins.
            let rows = fixture.rows.map { row in
                (1...6).reduce(row) { text, pin in
                    text.replacingOccurrences(of: #""pin":"\#(ProbeFixture.pins[pin-1])""#,
                                              with: #""pin":"\#(String(repeating: "0\(pin)", count: 32))""#)
                }
            }
            return report(fixture.verb, omitCopy && fixture.verb == (fresh ? "large-active" : "large-cold") ? Array(rows.dropLast()) : rows)
        }
        if !fresh {
            return receipt("cold", "DUAL_COLD", active, 17) +
                status("large-cold-status", 17, 2, 4) + probes(.settled("large-cold"))
        }
        return probes(.seed()) + status("large-seeded-status", 5, 1, 2) +
            receipt("prepared", "DUAL_PENDING", pending, 9) + probes(.pending()) +
            status("large-pending-status", 9, 1, 4, pending: true) +
            report("grow", ["state=active generation=2 covered=4 scanned=4 moving=3 logical_bytes=33554625"]) +
            receipt("committed", "DUAL_COMMITTED", active, 17) +
            status("large-active-status", 17, 2, 4) + probes(.settled("large-active"))
    }
}

private func testTranscripts(_ root: URL) throws {
    let test = Transcript(root: root)
    try test.write("fresh")
    try test.write("reopen")
    try verifyLarge(root)

    // Recompute the host's console receipt for each mutation. The verifier
    // must reject the guest ordering itself, even when the capture is intact.
    for phase in ["fresh", "reopen"] {
        for (slot, first, second) in [
            (1, "DUAL_LARGE_SPOOL ", "DUAL_CONTROL_COMPLETE "),
            (2, "OWNER_READY ", "OWNER_COMPLETE "),
            (8, "VOTER_READY ", "VOTER_COMPLETE "),
            (11, "DUAL_LARGE_SPOOL ", "DUAL_ROUTER_COMPLETE "),
            (12, "DUAL_ROUTER ", "DUAL_LARGE_SPOOL "),
        ] {
            try test.write(phase, swapMarkers: (slot, first, second))
            try refuses("out of order: \(second)") { try verifyLarge(root) }
            try test.write(phase)
        }
    }

    try test.write("reopen", reuseBoot: true)
    try refuses("reused a boot") { try verifyLarge(root) }

    try test.write("reopen", swapDisk: true)
    try refuses("changed disks") { try verifyLarge(root) }

    try test.write("reopen", swapTool: true)
    try refuses("verified executable set differs at slot 2") { try verifyLarge(root) }

    // Both phases may use any one consistent executable manifest. Changing
    // the manifest and all matching receipts for only one phase must fail.
    try test.write("reopen", rebindTool: true)
    try refuses("cold executable manifest differs") { try verifyLarge(root) }
    try test.write("fresh", rebindTool: true)
    try verifyLarge(root)
    try test.write("fresh")

    try test.write("reopen", omitCopy: true)
    try refuses("wrong large-cold probe count") { try verifyLarge(root) }
    try test.write("reopen")
    try test.write("fresh", omitCopy: true)
    try refuses("wrong large-active probe count") { try verifyLarge(root) }
    print("shared-large transcript refusals passed")
}

try testTranscripts(URL(fileURLWithPath: CommandLine.arguments[1], isDirectory: true))
