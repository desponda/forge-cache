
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

private func testRecoveryCut(_ root: URL) throws {
    let cut = try recoveryCut(root)
    let newPin = String(repeating: "07", count: 32)
    let replacement = try expectedDiskLossConfig(cut, newPin: newPin)
    // Packed wire vectors and a full, independently sorted bucket map.
    try require(replacement.count == 433 &&
                sha(replacement) == "87ba1478cd8a00c88e9d1459dee04ec26511ef4911fc41161de195f34553f25e",
                "wrong disk-loss CONFIG encoding")
    try refuses("invalid disk-loss successor input") {
        _ = try expectedDiskLossConfig(cut, newPin: cut.pins[4])
    }
    let boot = "12345678-1234-1234-0003-000000000005"
    let peer = ["DUAL_LARGE_PROFILE slot=5", "DUAL_CANDIDATE slot=4 boot=\(boot) pin=\(newPin)",
                "OWNER_READY slot=4"]
    try require(try recoveryCandidate(peer, boot: boot, oldPins: cut.pins) == newPin, "wrong candidate pin")
    try refuses("out of order") {
        _ = try recoveryCandidate([peer[0], peer[2], peer[1]], boot: boot, oldPins: cut.pins)
    }
    try refuses("invalid or reused disk-loss candidate pin") {
        let reused = peer.map { $0.replacingOccurrences(of: newPin, with: cut.pins[3]) }
        _ = try recoveryCandidate(reused, boot: boot, oldPins: cut.pins)
    }
    try validateReplaceResult("DUAL_REPLACE_RESULT state=active generation=3 covered=4 scanned=4 verified=3 logical_bytes=33554625")
    try refuses("exact affected receipts") {
        try validateReplaceResult("DUAL_REPLACE_RESULT state=active generation=3 covered=4 scanned=4 verified=2 logical_bytes=33554625")
    }
}

private func replayDiskController(_ root: URL, cut: RecoveryCut, newPin: String,
                                  consoles: [[String]]) throws {
    let dir = root.appendingPathComponent("disk-loss")
    let bin = dir.appendingPathComponent("bin")
    try FileManager.default.createDirectory(at: bin, withIntermediateDirectories: true)
    try cut.bootstrap.write(to: bin.appendingPathComponent("catalog.conf"))
    try Data("\(cut.pins[3])\n\(newPin)\n".utf8).write(to: bin.appendingPathComponent("recovery-pins"))

    let previousBoot = "12345678-1234-1234-0002-000000000001"
    let currentBoot = "12345678-1234-1234-0003-000000000001"
    try require(cut.boots.contains(previousBoot), "fixture did not capture the previous controller boot")
    func seal(replayed: Bool) throws {
        let disks = cut.disks.enumerated().map { i, disk in i == 4 ? "1:23" : disk }
        var host = ["HOST_PHASE phase=disk-loss"] + disks.enumerated().map { i, disk in
            "HOST_DISK slot=\(i+1) id=\(disk)"
        }
        host += ["peers-ready", "bootstrap-ready", "go", "candidate-start", "candidate-ready", "owner4-routes-ready",
                 "replace-go", "replace-done", "stop"].map { "HOST_MARK name=\($0)" }
        for (i, rows) in consoles.enumerated() {
            let slot = i + 1
            var transcript = rows.joined(separator: "\n") + "\nFORGE_VM_EXIT=0\n"
            var boot = String(format: "12345678-1234-1234-0003-%012d", slot)
            if replayed && slot == 1 {
                transcript = transcript.replacingOccurrences(of: currentBoot, with: previousBoot)
                boot = previousBoot
            }
            let bytes = Data(transcript.utf8)
            try bytes.write(to: dir.appendingPathComponent("node\(slot).log"))
            host.append("HOST_CONSOLE slot=\(slot) boot=\(boot) sha=\(sha(bytes))")
        }
        host += (1...4).map { "HOST_LAN slot=\($0) sent=23 drops=0 retries=0 isolated=0" }
        host.append("HOST_COMPLETE phase=disk-loss")
        let rows = host.enumerated().map { "\($0.element) ms=\($0.offset)" }
        try Data((rows.joined(separator: "\n") + "\n").utf8).write(to: dir.appendingPathComponent("host.log"))
    }

    try seal(replayed: false)
    _ = try largeLaunch(root, phase: "disk-loss", recovery: cut)
    try seal(replayed: true)
    try refuses("guest reused a previous boot identity") {
        _ = try largeLaunch(root, phase: "disk-loss", recovery: cut)
    }
    // A matching console digest and otherwise-valid report reach the boot
    // history check. The same bytes are admissible only if that history is lost.
    let missingHistory = RecoveryCut(disks: cut.disks, boots: cut.boots.subtracting([previousBoot]),
                                     bootstrap: cut.bootstrap, revision: cut.revision, config: cut.config,
                                     pins: cut.pins, manifest: cut.manifest)
    _ = try largeLaunch(root, phase: "disk-loss", recovery: missingHistory)
}

private func testHostArity(_ executable: URL, root: URL) throws {
    let absent = root.appendingPathComponent("no-arity-stage").path
    for args in [
        ["verify"], ["verify", absent, "extra"],
        ["verify-large"], ["verify-large", absent, "extra"],
        ["verify-disk-loss"], ["verify-disk-loss", absent, "extra"],
        ["launch", absent, "disk-loss"], ["launch-large", absent, "disk-loss", "extra"],
        ["verify-live-loss"], ["verify-live-loss", absent, "extra"],
        ["launch", absent, "live-loss"], ["launch-large", absent, "live-loss", "extra"]
    ] {
        let child = Process()
        let stdout = Pipe(), stderr = Pipe()
        let finished = DispatchSemaphore(value: 0)
        child.executableURL = executable
        child.arguments = args
        child.standardOutput = stdout
        child.standardError = stderr
        child.terminationHandler = { _ in finished.signal() }
        try child.run()
        guard finished.wait(timeout: .now() + 5) == .success else {
            child.terminate()
            throw Failure("host arity check timed out for \(args)")
        }
        let output = try stdout.fileHandleForReading.read(upToCount: 512)
        let error = try stderr.fileHandleForReading.read(upToCount: 512)
        try require(child.terminationReason == .exit && child.terminationStatus == 1 &&
                    (output?.isEmpty ?? true) &&
                    error == Data("dual launcher: unsupported host command\n".utf8),
                    "host did not reject arity or legacy launch form for \(args)")
    }
}

private func testDiskReports(_ root: URL) throws {
    let cut = try recoveryCut(root)
    let old = cut.pins[3], new = String(repeating: "07", count: 32)
    var replaced = cut.pins
    replaced[3] = new
    func probes(_ phase: String, _ pins: [String]) -> [String] {
        ProbeFixture.settled(phase).rows.compactMap { row in
            if phase == "large-disk-loss" && row.contains(#""via":"owner4""#) { return nil }
            return zip(ProbeFixture.pins, pins).reduce(row) { text, pair in
                text.replacingOccurrences(of: #""pin":"\#(pair.0)""#, with: #""pin":"\#(pair.1)""#)
            }
        }
    }
    func block(_ name: String, _ rows: [String]) -> [String] {
        ["DUAL_REPORT \(name)"] + rows + ["DUAL_REPORT_END \(name)"]
    }
    let lost = probes("large-disk-loss", cut.pins)
    let repaired = probes("large-disk-recovered", replaced)
    try require(lost.count == 19 && repaired.count == 22, "inconsistent disk transcript oracle")
    let missing = repaired.filter { $0.contains(#""via":"owner4""#) }.map { row in
        row.replacingOccurrences(of: #""op":"read""#, with: #""op":"missing""#)
            .replacingOccurrences(of: #""code":0"#, with: #""code":5"#)
            .replacingOccurrences(of: "large-disk-recovered", with: "large-disk-candidate")
    }
    let candidate = [
        #"{"verb":"large-disk-candidate","op":"candidate","via":"owner4","port":19104,"old_pin":"\#(old)","pin":"\#(new)","code":0}"#,
        #"{"verb":"large-disk-candidate","op":"wrong_pin","via":"owner4","port":19104,"old_pin":"\#(old)","pin":"\#(old)","code":14}"#
    ] + missing
    let verified = [
        #"{"verb":"large-disk-recovered","op":"replacement","via":"owner4","port":19104,"old_pin":"\#(old)","pin":"\#(new)","code":0}"#
    ] + repaired
    func status(_ name: String, _ rev: Int, _ gen: Int) -> [String] {
        block(name, [#"{"state":"active","revision":\#(rev),"generation":\#(gen),"groups":[[19101,19102,19103],[19104,19105,19106]],"destination":null,"weight":null,"worker_revision":null,"acks":2,"objects":4,"actions":1,"aborts":0,"repairs":0}"#])
    }
    let replacement = try expectedDiskLossConfig(cut, newPin: new).base64EncodedString()
    let rows = [
        "DUAL_BOOT slot=1 phase=disk-loss boot=12345678-1234-1234-0003-000000000001",
        "DUAL_LARGE_PROFILE slot=1 phase=disk-loss",
        "DUAL_BOOTSTRAP sha=\(sha(cut.bootstrap))"
    ] + receipt("cold", "DUAL_COLD", cut.config, cut.revision) +
        status("large-cold-status", cut.revision, 2) +
        block("large-disk-loss", lost) +
        ["DUAL_DISK_ABSENT owner=4 port=19104 revision=\(cut.revision)"] +
        block("large-disk-candidate", candidate) +
        ["DUAL_RECOVERED_CONFIG revision=22 data=\(replacement)"] +
        status("recovered-status", 22, 3) +
        block("large-disk-recovered", verified) +
        ["DUAL_LARGE_SPOOL slot=1", "DUAL_CONTROL_COMPLETE boot=12345678-1234-1234-0003-000000000001"]
    try require(try validateRecoveryReports(rows, cut: cut, newPin: new) == 22, "disk report rejected")


    // Replay into the live action state machine with owner4 absent until
    // the disk-loss read report permits attachment of guest slot 5.
    var consoles: [[String]] = []
    for slot in 1...12 {
        let url = root.appendingPathComponent("reopen/node\(slot).log")
        let oldBoot = String(format: "12345678-1234-1234-0002-%012d", slot)
        let boot = String(format: "12345678-1234-1234-0003-%012d", slot)
        var console = try lines(url).filter { !$0.hasPrefix("FORGE_VM_EXIT=") }.map { row in
            var row = row.replacingOccurrences(of: oldBoot, with: boot)
            if row.hasPrefix("DUAL_BOOT ") || row.hasPrefix("DUAL_LARGE_PROFILE ") {
                row = row.replacingOccurrences(of: "phase=reopen", with: "phase=disk-loss")
            } else if slot == 5 && row.hasPrefix("OWNER_") {
                row = row.replacingOccurrences(of: "phase=reopen", with: "phase=fresh")
            }
            return row
        }
        if slot == 5 {
            guard let ready = console.firstIndex(where: { $0.hasPrefix("OWNER_READY ") }) else {
                throw Failure("missing synthetic candidate readiness")
            }
            console.insert("DUAL_CANDIDATE slot=4 boot=\(boot) pin=\(new)", at: ready)
        }
        consoles.append(console)
    }
    func relay(_ slot: Int, _ state: String) -> String {
        let boot = String(format: "12345678-1234-1234-0003-%012d", slot)
        return "DUAL_OWNER4_RELAY slot=\(slot) boot=\(boot) state=\(state)"
    }
    for slot in [11, 12] {
        let index = slot - 1
        let router = consoles[index].firstIndex(where: { $0.hasPrefix("DUAL_ROUTER ") })!
        consoles[index].insert(relay(slot, "closed"), at: router)
    }
    let candidateConsole = consoles[4]
    consoles[4] = []
    let controlProfile = "DUAL_LARGE_PROFILE slot=1 phase=disk-loss boot=12345678-1234-1234-0003-000000000001 profile=shared-large-append-v1"
    let controlBootstrap = "DUAL_BOOTSTRAP sha=\(sha(cut.bootstrap)) data=\(cut.bootstrap.base64EncodedString())"
    let absent = "DUAL_DISK_ABSENT owner=4 port=19104 revision=\(cut.revision)"
    let staged = rows.map { row in
        if row.hasPrefix("DUAL_LARGE_PROFILE ") { return controlProfile }
        if row.hasPrefix("DUAL_BOOTSTRAP ") { return controlBootstrap }
        return row
    }
    let absenceEnd = staged.firstIndex(of: absent)!
    consoles[0] = Array(staged[...absenceEnd])
    var live = Evidence(phase: "disk-loss", expectedBootstrap: sha(cut.bootstrap), large: true,
                        previousBoots: cut.boots, recovery: cut)
    guard case .mark("peers-ready")? = try live.next(consoles),
          case .bootstrap? = try live.next(consoles) else { throw Failure("wrong disk-loss bootstrap order") }
    var noClosed = consoles
    noClosed[11].removeAll { $0 == relay(12, "closed") }
    try refuses("missing closed owner4 listener") { _ = try live.next(noClosed) }
    noClosed[11].insert(relay(12, "closed"),
                        at: noClosed[11].firstIndex(where: { $0.hasPrefix("DUAL_ROUTER ") })! + 1)
    try refuses("out of order: DUAL_ROUTER") { _ = try live.next(noClosed) }
    guard case .mark("go")? = try live.next(consoles),
          case .startCandidate? = try live.next(consoles),
          try live.next(consoles) == nil else { throw Failure("wrong live disk-loss ordering") }
    var misplaced = consoles
    misplaced[5].append("DUAL_CANDIDATE slot=4 boot=12345678-1234-1234-0003-000000000006 pin=\(new)")
    try refuses("misplaced disk-loss witness at slot 6") { _ = try live.next(misplaced) }
    var reusedBoot = consoles
    reusedBoot[4] = candidateConsole.map {
        $0.replacingOccurrences(of: "-0003-000000000005", with: "-0002-000000000005")
    }
    try refuses("guest reused a previous boot identity") { _ = try live.next(reusedBoot) }
    consoles[4] = candidateConsole
    try require(try live.next(consoles, candidateAttached: false) == nil,
                "candidate readiness escaped the physical start fence")

    func opening(_ rows: [String], marker: String) -> [String] {
        var rows = rows
        rows.insert(marker, at: rows.firstIndex(where: { $0.hasPrefix("DUAL_LARGE_SPOOL ") })!)
        return rows
    }
    var early = consoles
    early[10] = opening(early[10], marker: relay(11, "open"))
    try refuses("owner4 listener opened before candidate-ready") { _ = try live.next(early, candidateAttached: true) }
    guard case .mark("candidate-ready")? = try live.next(consoles, candidateAttached: true),
          try live.next(consoles, candidateAttached: true) == nil else {
        throw Failure("candidate readiness released replacement")
    }
    consoles[10] = early[10]
    try require(try live.next(consoles, candidateAttached: true) == nil, "one relay released the candidate probe")
    early = consoles
    early[0].append("DUAL_REPORT large-disk-candidate")
    try refuses("candidate probe began before owner4-routes-ready") { _ = try live.next(early, candidateAttached: true) }
    var stale = consoles
    stale[11] = opening(stale[11], marker: relay(12, "open").replacingOccurrences(of: "-0003-", with: "-0002-"))
    try refuses("invalid owner4 listener witness") { _ = try live.next(stale) }
    consoles[11] = opening(consoles[11], marker: relay(12, "open"))
    guard case .mark("owner4-routes-ready")? = try live.next(consoles),
          try live.next(consoles) == nil else { throw Failure("both relays did not release only the probe") }
    consoles[0] += ["DUAL_REPORT large-disk-candidate"] + candidate
    try require(try live.next(consoles) == nil, "unsealed candidate report released replacement")
    var wrong = consoles
    wrong[0][wrong[0].count - 1] = candidate[0]
    wrong[0].append("DUAL_REPORT_END large-disk-candidate")
    try refuses("invalid large-disk-candidate probe") { _ = try live.next(wrong) }
    consoles[0].append("DUAL_REPORT_END large-disk-candidate")
    guard case .replace(let pin)? = try live.next(consoles), pin == new,
          try live.next(consoles) == nil else { throw Failure("wrong replacement release") }
    let routerCleanup = consoles[10].firstIndex { $0.hasPrefix("DUAL_LARGE_SPOOL ") }!
    consoles[10].insert(contentsOf: [
        "DUAL_RECOVERY_SPOOL slot=11 boot=12345678-1234-1234-0003-000000000011 path=/data/recovery-spool empty=1",
        "DUAL_REPLACE_RESULT state=active generation=3 covered=4 scanned=4 verified=3 logical_bytes=33554625"
    ], at: routerCleanup)
    guard case .mark("replace-done")? = try live.next(consoles),
          try live.next(consoles) == nil else { throw Failure("replacement completed before readback") }
    consoles[0] = staged.map { $0 == "DUAL_LARGE_SPOOL slot=1"
        ? "DUAL_LARGE_SPOOL slot=1 boot=12345678-1234-1234-0003-000000000001 path=/data/copy-spool empty=1" : $0 }
    guard case .mark("stop")? = try live.next(consoles), live.readyToStop else {
        throw Failure("verified replacement did not complete")
    }

    try replayDiskController(root, cut: cut, newPin: new, consoles: consoles)

    let changes: [(String, ([String]) -> [String])] = [
        ("wrong large-disk-loss probe count", { $0.filter { $0 != lost[0] } }),
        ("wrong large-disk-recovered probe count", { $0.filter { $0 != verified.last! } }),
        ("invalid large-disk-candidate identity", { $0.map { $0 == candidate[1] ? $0.replacingOccurrences(of: old, with: new) : $0 } }),
        ("invalid large-disk-recovered identity", { $0.map { $0 == verified[0] ? $0.replacingOccurrences(of: old, with: new) : $0 } }),
        ("invalid large-disk-recovered identity", { $0.map { $0 == verified[0] ? repaired[0] : $0 } }),
        ("unexpected or reordered", { rows in
            rows.filter { $0 != "DUAL_REPORT large-disk-candidate" } + ["DUAL_REPORT large-disk-candidate"]
        }),
        ("unexpected or reordered", { $0 + ["DUAL_REPORT stray", "DUAL_REPORT_END stray"] }),
        ("invalid large-disk-recovered probe", { $0.map { $0 == verified[11] ? $0.replacingOccurrences(of: new, with: old) : $0 } }),
    ]
    for (failure, mutate) in changes {
        let changed = mutate(rows)
        try require(changed != rows, "disk report mutation did not change evidence")
        try refuses(failure) { _ = try validateRecoveryReports(changed, cut: cut, newPin: new) }
    }
}

private func testLiveLoss(_ root: URL) throws {
    let cut = try recoveryCut(root)
    let dir = root.appendingPathComponent("live-loss")
    let bin = dir.appendingPathComponent("bin")
    try FileManager.default.createDirectory(at: bin, withIntermediateDirectories: true)
    try cut.bootstrap.write(to: bin.appendingPathComponent("catalog.conf"))
    let inputs = root.appendingPathComponent("inputs")
    try FileManager.default.createDirectory(at: inputs, withIntermediateDirectories: true)
    let selector = Data("shared-large-live-loss-v1 owner=4\n".utf8)
    try selector.write(to: inputs.appendingPathComponent("live-loss-plan"))
    let stagedSelector = bin.appendingPathComponent("live-loss-plan")
    try selector.write(to: stagedSelector)
    try Data("shared-large-append-v1\n".utf8).write(to: bin.appendingPathComponent("profile"))
    try validateLiveLossStage(root)
    try Data("shared-large-live-loss-v1 owner=5\n".utf8).write(to: stagedSelector)
    try refuses("missing exact live-loss selector") { try validateLiveLossStage(root) }
    try selector.write(to: stagedSelector)
    func boot(_ slot: Int) -> String { String(format: "12345678-1234-1234-0004-%012d", slot) }
    func relay(_ slot: Int, _ state: String) -> String {
        "DUAL_OWNER4_RELAY slot=\(slot) boot=\(boot(slot)) state=\(state)"
    }

    var warmProbe = ProbeFixture(verb: "large-live-warm")
    for _ in 1...3 { warmProbe.append("read", .file, router: "a") }
    warmProbe.append("get_action", .action, router: "a")
    var heldProbe = ProbeFixture(verb: "large-live-held")
    heldProbe.append("read", .file, router: "a")
    heldProbe.append("read", .sidecar, router: "a")
    func block(_ probe: ProbeFixture) -> [String] {
        ["DUAL_REPORT \(probe.verb)"] + probe.rows + ["DUAL_REPORT_END \(probe.verb)"]
    }
    let warmBlock = block(warmProbe), heldBlock = block(heldProbe)

    var consoles: [[String]] = []
    for slot in 1...12 {
        let cold = root.appendingPathComponent("reopen/node\(slot).log")
        let oldBoot = String(format: "12345678-1234-1234-0002-%012d", slot)
        var rows = try lines(cold).map { line in
            let row = line.replacingOccurrences(of: oldBoot, with: boot(slot))
            if row.hasPrefix("DUAL_BOOT ") || row.hasPrefix("DUAL_LARGE_PROFILE ") {
                return row.replacingOccurrences(of: "phase=reopen", with: "phase=live-loss")
            }
            return row
        }
        switch slot {
        case 1:
            let probe = ProbeFixture.settled("large-disk-loss").rows.compactMap { row -> String? in
                if row.contains(#""via":"owner4""#) { return nil }
                return zip(ProbeFixture.pins, cut.pins).reduce(row) { text, pair in
                    text.replacingOccurrences(of: #""pin":"\#(pair.0)""#, with: #""pin":"\#(pair.1)""#)
                }
            }
            let status = try report(rows, "large-cold-status")[0]
            let end = rows.firstIndex(of: "DUAL_REPORT_END large-cold")! + 1
            rows.insert(contentsOf: warmBlock + heldBlock + ["DUAL_REPORT large-disk-loss"] + probe + [
                "DUAL_REPORT_END large-disk-loss", "DUAL_REPORT large-live-loss-status", status,
                "DUAL_REPORT_END large-live-loss-status"
            ], at: end)
        case 5:
            rows.removeAll { $0.hasPrefix("OWNER_COMPLETE ") || $0.hasPrefix("FORGE_VM_EXIT=") }
        case 11, 12:
            let ready = rows.firstIndex(where: { $0.hasPrefix("DUAL_ROUTER ") })!
            rows.insert(relay(slot, "open"), at: ready)
            let spool = rows.firstIndex(where: { $0.hasPrefix("DUAL_LARGE_SPOOL ") })!
            let warm = slot == 11 ? [relay(slot, "warm bytes=1048576")] : []
            rows.insert(contentsOf: warm + [relay(slot, "closed")], at: spool)
        default: break
        }
        consoles.append(rows)
    }

    let cutRow = "HOST_OWNER4_CUT_REQUEST slot=5 boot=\(boot(5)) disk=\(cut.disks[4]) warm_slot=11 warm_bytes=1048576"
    let stoppedRow = "HOST_OWNER4_STOP slot=5 boot=\(boot(5)) disk=\(cut.disks[4])"
    func seal(_ logs: [[String]], cutEvidence: String = cutRow, stopEvidence: String = stoppedRow,
              earlyMarker: Bool = false, slowStop: Bool = false) throws {
        var host = ["HOST_PHASE phase=live-loss"] + cut.disks.enumerated().map { "HOST_DISK slot=\($0.offset+1) id=\($0.element)" }
        host += ["peers-ready", "bootstrap-ready", "go"].map { "HOST_MARK name=\($0)" }
        host += [cutEvidence, stopEvidence, "HOST_MARK name=owner4-cut", "HOST_MARK name=owner4-routes-closed",
                 "HOST_MARK name=stop"]
        if earlyMarker { host.swapAt(host.count - 3, host.count - 4) }
        for (i, rows) in logs.enumerated() {
            // The force-stopped console can end in an incomplete record.
            let suffix = i == 4 ? "cut partway through a line" : ""
            let data = Data((rows.joined(separator: "\n") + "\n" + suffix).utf8)
            try data.write(to: dir.appendingPathComponent("node\(i+1).log"))
            host.append("HOST_CONSOLE slot=\(i+1) boot=\(boot(i+1)) sha=\(sha(data))")
        }
        host += (1...4).map { "HOST_LAN slot=\($0) sent=23 drops=0 retries=0 isolated=\($0 == 2 ? 1 : 0)" }
        host.append("HOST_COMPLETE phase=live-loss")
        let stopIndex = host.firstIndex(of: stopEvidence)!
        let timed = host.enumerated().map { i, row in
            "\(row) ms=\(i + (slowStop && i >= stopIndex ? 8000 : 0))"
        }
        try Data((timed.joined(separator: "\n") + "\n").utf8).write(to: dir.appendingPathComponent("host.log"))
    }
    try seal(consoles)
    _ = try largeLaunch(root, phase: "live-loss", recovery: cut)

    try seal(consoles, earlyMarker: true)
    try refuses("invalid or late owner4 stop receipt") { _ = try largeLaunch(root, phase: "live-loss", recovery: cut) }
    try seal(consoles, slowStop: true)
    try refuses("invalid or late owner4 stop receipt") { _ = try largeLaunch(root, phase: "live-loss", recovery: cut) }
    var bad = consoles
    let routerBClose = bad[11].firstIndex(of: relay(12, "closed"))!
    bad[11].insert(relay(12, "warm bytes=1048576"), at: routerBClose)
    try seal(bad, cutEvidence: cutRow.replacingOccurrences(of: "warm_slot=11", with: "warm_slot=12"))
    try refuses("missing or mismatched pre-cut owner4 payload") { _ = try largeLaunch(root, phase: "live-loss", recovery: cut) }
    bad = consoles
    let heldLast = bad[0].firstIndex(of: "DUAL_REPORT_END large-live-held")! - 1
    bad[0][heldLast] = bad[0][heldLast].replacingOccurrences(of: #""size":97"#, with: #""size":96"#)
    try seal(bad)
    try refuses("invalid large-live-held probe") { _ = try largeLaunch(root, phase: "live-loss", recovery: cut) }
    bad = consoles
    bad[10] = bad[10].map { $0.replacingOccurrences(of: "bytes=1048576", with: "bytes=1048575") }
    try seal(bad)
    try refuses("invalid warm owner4 payload receipt") { _ = try largeLaunch(root, phase: "live-loss", recovery: cut) }
    bad = consoles
    bad[11].removeAll { $0 == relay(12, "closed") }
    try seal(bad)
    try refuses("missing live owner4 relay closures") { _ = try largeLaunch(root, phase: "live-loss", recovery: cut) }
    bad = consoles
    bad[4].append("FORGE_VM_EXIT=0")
    try seal(bad)
    try refuses("force-stopped owner4 reported a clean guest shutdown") { _ = try largeLaunch(root, phase: "live-loss", recovery: cut) }
    bad = consoles
    let post = bad[0].firstIndex(of: "DUAL_REPORT large-live-loss-status")! + 1
    bad[0][post] = bad[0][post].replacingOccurrences(of: #""repairs":0"#, with: #""repairs":1"#)
    try seal(bad)
    try refuses("wrong status schema, placement or accounting") { _ = try largeLaunch(root, phase: "live-loss", recovery: cut) }

    // The live state machine must not use a complete transcript to skip the
    // VZ stop callback or either relay close acknowledgement.
    var live = Evidence(phase: "live-loss", expectedBootstrap: sha(cut.bootstrap), large: true,
                        previousBoots: cut.boots, liveLoss: cut)
    var partial = consoles.map { $0.filter { !$0.hasPrefix("FORGE_VM_EXIT=") } }
    partial[0] = Array(partial[0][...partial[0].firstIndex(of: "DUAL_REPORT_END large-cold")!])
    let warmRow = relay(11, "warm bytes=1048576")
    partial[10].removeAll { $0 == warmRow || $0 == relay(11, "closed") }
    partial[11].removeAll { $0 == relay(12, "closed") }
    guard case .mark("peers-ready")? = try live.next(partial),
          case .bootstrap? = try live.next(partial) else {
        throw Failure("live owner4 pre-cut bootstrap failed")
    }
    var premature = partial
    premature[10].insert(warmRow, at: premature[10].firstIndex(where: { $0.hasPrefix("DUAL_LARGE_SPOOL ") })!)
    try refuses("owner4 payload was observed before go") { _ = try live.next(premature) }
    guard case .mark("go")? = try live.next(partial),
          try live.next(premature) == nil else {
        throw Failure("cut released before the client warm report")
    }
    var onlyB = partial
    onlyB[0] += warmBlock
    onlyB[11].insert(relay(12, "warm bytes=1048576"), at: onlyB[11].firstIndex(where: { $0.hasPrefix("DUAL_LARGE_SPOOL ") })!)
    try require(try live.next(onlyB) == nil, "router B payload released the router A cut")
    var malformedWarm = premature
    malformedWarm[0] += warmBlock
    let warmStart = malformedWarm[0].firstIndex(of: "DUAL_REPORT large-live-warm")! + 1
    malformedWarm[0][warmStart] = malformedWarm[0][warmStart].replacingOccurrences(of: #""via":"a""#, with: #""via":"b""#)
    try refuses("invalid large-live-warm probe") { _ = try live.next(malformedWarm) }
    premature[0] += warmBlock
    guard case .stopOwner4(slot: 11, bytes: 1048576)? = try live.next(premature) else {
        throw Failure("live owner4 cut did not follow the exact warm report")
    }
    partial = premature
    var earlyHeld = partial
    earlyHeld[0] += heldBlock
    try refuses("held probe reported before owner4-routes-closed") { _ = try live.next(earlyHeld) }
    partial[10].insert(relay(11, "closed"), at: partial[10].firstIndex(where: { $0.hasPrefix("DUAL_LARGE_SPOOL ") })!)
    try refuses("owner4 relay closed before the owner stopped") { _ = try live.next(partial) }
    try live.owner4StopConfirmed()
    try require(try live.next(partial) == nil, "one router released the live-loss probe")
    partial[11].insert(relay(12, "closed"), at: partial[11].firstIndex(where: { $0.hasPrefix("DUAL_LARGE_SPOOL ") })!)
    guard case .mark("owner4-routes-closed")? = try live.next(partial) else {
        throw Failure("both route closures did not release the live-loss probe")
    }
    var earlyDegraded = partial
    earlyDegraded[0].append("DUAL_REPORT large-disk-loss")
    try refuses("degraded probe started before the held read report") { _ = try live.next(earlyDegraded) }
    partial[0] = consoles[0].filter { !$0.hasPrefix("FORGE_VM_EXIT=") }
    guard case .mark("stop")? = try live.next(partial), live.readyToStop else {
        throw Failure("validated held and degraded reads did not complete")
    }
}

private func testTranscripts(_ root: URL) throws {
    let test = Transcript(root: root)
    try test.write("fresh")
    try test.write("reopen")
    try verifyLarge(root)
    try testRecoveryCut(root)
    try testDiskReports(root)
    try testLiveLoss(root)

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

let root = URL(fileURLWithPath: CommandLine.arguments[1], isDirectory: true)
try RepairReportTests.run()
try selfTestLiveRepairEvidence()
try selfTestLiveRepairHostReceipt { host, consoles, rejoin, cut in
    _ = try repairHostReceipt(host, consoles, rejoin, cut)
}
try testTranscripts(root)
try testHostArity(URL(fileURLWithPath: CommandLine.arguments[2]), root: root)
print("disk-loss replay and host arity refusals passed")
