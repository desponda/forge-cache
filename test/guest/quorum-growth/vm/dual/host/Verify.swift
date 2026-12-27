import Foundation
import CoreFoundation

private let heldDigest = "95bbb2c0803b6ce3f45fb9b505f7ee3e3368308995e9885a3326f29b78dfaaa1"
private let pendingDigest = "b8078699c171f9420f090d570bc0f0e5838cd239fcc43c0dff7bbd352e4b59df"
private let bootLabel = "DUAL_BOOT "

struct PhaseReceipt {
    let disks: [String], boots: [String], pin: String, active: [String: String], ownerPins: [String], voterPins: [String]
    let duration: Int
}

struct GuestConsole {
    let rows: [String]
    let boot: String
    let digest: String

    func receipt(slot: Int) -> String {
        "HOST_CONSOLE slot=\(slot) boot=\(boot) sha=\(digest)"
    }
}

func guestLogs(_ dir: URL, _ phase: String) throws -> [GuestConsole] {
    try (1...slots).map { slot in
        // Parse and hash the same bounded snapshot, including any final
        // partial line from the guest deliberately stopped without notice.
        let data = try bounded(dir.appendingPathComponent("node\(slot).log"))
        let console = try PendingConsole(data)
        try require(console.complete || (phase == "fresh" && slot == 12), "truncated console at slot \(slot)")
        let f = try words(required(console.lines, bootLabel))
        guard f.count == 3, f["slot"] == String(slot), f["phase"] == phase,
              let boot = f["boot"], bootID(boot) else { throw Failure("invalid guest boot slot \(slot)") }
        return GuestConsole(rows: console.lines, boot: boot, digest: sha(data))
    }
}

func required(_ rows: [String], _ prefix: String) throws -> String {
    guard let row = try one(rows, prefix) else { throw Failure("missing \(prefix)") }
    return row
}

func confirmGuests(_ logs: [[String]], phase: String) throws {
    for (index, rows) in logs.enumerated() {
        let slot = index + 1
        try require(!rows.contains(where: {
            ["DUAL_FAIL ", "QUORUM_VM_FAIL ", "QUORUM_GROWTH_FAIL "].contains(where: $0.hasPrefix)
        }), "reported failure in slot \(slot)")
        let forced = phase == "fresh" && slot == 12
        let terminal = try one(rows, "FORGE_VM_EXIT=")
        try require(forced ? terminal == nil : terminal == "FORGE_VM_EXIT=0" && finished(rows),
                    "wrong final state at slot \(slot)")
        if [11, 12].contains(slot) {
            let marker = try one(rows, "DUAL_ROUTER_COMPLETE ")
            let boot = try words(required(rows, bootLabel))["boot"]
            try require(forced ? marker == nil : marker == "DUAL_ROUTER_COMPLETE slot=\(slot) boot=\(boot ?? "")",
                        "wrong router terminal identity")
        }
    }
}

func report(_ rows: [String], _ name: String) throws -> [String] {
    let begin = try required(rows, "DUAL_REPORT \(name)")
    let end = try required(rows, "DUAL_REPORT_END \(name)")
    guard begin == "DUAL_REPORT \(name)", end == "DUAL_REPORT_END \(name)",
          let i = rows.firstIndex(of: begin), let j = rows.firstIndex(of: end), i < j,
          j - i <= 513 else { throw Failure("invalid report boundary \(name)") }
    let data = Array(rows[(i+1)..<j])
    try require(!data.isEmpty && data.reduce(0) { $0 + $1.utf8.count + 1 } <= 49152, "bad \(name) size")
    return data
}

private func json(_ line: String) throws -> [String: Any] {
    guard line.utf8.count <= 1024,
          let value = try JSONSerialization.jsonObject(with: Data(line.utf8)) as? [String: Any] else {
        throw Failure("invalid JSON evidence")
    }
    // Probe JSON is compact and its string values have no quoted object
    // names. Foundation accepts duplicate keys, so match the key roster.
    let pattern = try NSRegularExpression(pattern: #""[a-z_][a-z_0-9]*":"#)
    let keys = pattern.matches(in: line, range: NSRange(line.startIndex..., in: line)).compactMap {
        Range($0.range, in: line).map { String(line[$0]) }
    }
    try require(keys.count == value.count && Set(keys).count == keys.count, "duplicate or malformed JSON field")
    return value
}

private func int(_ value: Any?) -> Int? {
    guard let n = value as? NSNumber, CFGetTypeID(n) != CFBooleanGetTypeID(),
          let i = Int(n.stringValue), i >= 0 else { return nil }
    return i
}

private func summary(_ rows: [String], _ mode: String, _ first: Int, _ count: Int) throws -> [String: Any] {
    try require(rows.count == 1, "expected one \(mode) summary")
    let f = try json(rows[0])
    try require(f["schema"] as? String == "forge-quorum-growth-probe-v1" &&
        f["mode"] as? String == mode && f["event"] as? String == "summary" &&
        (f["passed"] as? NSNumber).map { CFGetTypeID($0) == CFBooleanGetTypeID() && $0.boolValue } == true &&
        int(f["first"]) == first && int(f["count"]) == count && int(f["verified_items"]) == count,
        "invalid \(mode) summary")
    return f
}

private func routed(_ rows: [String], _ mode: String, _ first: Int, _ count: Int) throws {
    let f = try summary(rows, mode, first, count)
    try require(f["ports"] as? [Int] == [19000, 19000] &&
        int(f["verified_routes"]) == 2 * count && int(f["verified_bytes"]) == 262144 * count,
        "wrong \(mode) route or byte total")
}

private func direct(_ rows: [String]) throws -> [String] {
    let f = try summary(rows, "guest-direct", 254, 10)
    try require(int(f["last"]) == 263 && int(f["weight"]) == 1 && int(f["moved_items"]) == 8 &&
        int(f["verified_copies"]) == 30 && int(f["verified_bytes"]) == 3932160 &&
        f["old_ports"] as? [Int] == [19101, 19102, 19103] && f["new_ports"] as? [Int] == [19104, 19105, 19106],
        "wrong direct copy coverage")
    let pins = (f["old_owner_ids"] as? [String] ?? []) + (f["new_owner_ids"] as? [String] ?? [])
    try require(pins.count == 6 && Set(pins).count == 6 && pins.allSatisfy { hex($0, count: 64) }, "invalid owner pins")
    return pins
}

private func catalogStatus(_ rows: [String], repairs: Int) throws {
    try require(rows.count == 1, "expected one catalog status row")
    let f = try json(rows[0])
    try require(f["state"] as? String == "active" && int(f["generation"]) == 2 &&
                int(f["objects"]) == 10 && int(f["actions"]) == 10 && int(f["acks"]) == 2 &&
                int(f["repairs"]) == repairs, "wrong shared catalog usage or debt")
}

func ordered(_ rows: [String], _ markers: [String]) throws {
    var position = -1
    for marker in markers {
        let line = try required(rows, marker)
        guard let i = rows.firstIndex(of: line), i > position else { throw Failure("out of order: \(marker)") }
        position = i
    }
}

private func clientFault(_ rows: [String], _ relay: [String]) throws {
    try ordered(rows, ["DUAL_PENDING ", "DUAL_PREFIX ", "DUAL_ARM ", "DUAL_INTERRUPTED ", "DUAL_RETRY ",
                       "DUAL_REPORT pending-write", "DUAL_PENDING_WRITE ", "DUAL_COMMITTED "])
    let prefix = try words(required(rows, "DUAL_PREFIX ")), arm = try words(required(rows, "DUAL_ARM "))
    let interrupted = try words(required(rows, "DUAL_INTERRUPTED ")), retry = try words(required(rows, "DUAL_RETRY "))
    let a = number(prefix["port"]) ?? 0, b = number(retry["port"]) ?? 0
    try require((1...65535).contains(a) && (1...65535).contains(b) && a != b &&
        prefix.count == 2 && prefix["wire_bytes"] == "16384" && arm == ["port": String(a)] &&
        interrupted.count == 2 && interrupted["port"] == String(a) &&
        ["reset", "goaway", "io"].contains(interrupted["kind"] ?? "") &&
        retry == ["port": String(b), "bytes": "131072", "id": "255", "sha256": heldDigest],
        "invalid original read or retry proof")
    let sockets = try relaySockets(relay)
    let original = sockets.filter { $0.port == a }, retrySocket = sockets.filter { $0.port == b }
    guard original.count == 1, retrySocket.count == 1, let from = original.first, let to = retrySocket.first,
          let first = from.dial, let second = to.dial, first.backend == "203.0.113.12:19000",
          second.backend == "203.0.113.11:19000", let interrupted = from.terminal, let finished = to.terminal else {
        throw Failure("relay cannot prove B-to-A retry")
    }
    try require(to.id == from.id + 1 && interrupted.kind == "Fenced" &&
        first.row < interrupted.row && interrupted.row < to.row && to.row < second.row && second.row < finished.row &&
        ["Eof", "ConnectionReset", "BrokenPipe", "NotConnected"].contains(finished.kind),
        "retry not consecutive to the fenced transport or lacks a terminal receipt")
    let later = sockets.dropFirst(to.id - 1)
    try require(later.count >= 2 && later.allSatisfy { $0.dial?.backend == "203.0.113.11:19000" },
                "foreground and retry did not remain on A")
}

private struct RelaySocket {
    let id: Int, port: Int, row: Int
    var dial: (backend: String, row: Int)?
    var refused = false
    var terminal: (kind: String, row: Int)?
}

private func relaySockets(_ relay: [String]) throws -> [RelaySocket] {
    try require(relay.first == "LAB_RELAY_READY role=control", "missing relay readiness")
    var sockets: [RelaySocket] = []
    for (position, line) in relay.enumerated().dropFirst() {
        let f = try words(line)
        guard let id = number(f["id"]), id <= 96 else { throw Failure("invalid relay connection ID") }
        if line.hasPrefix("LAB_RELAY_ACCEPT ") {
            guard id == sockets.count + 1, f.count == 2, let client = f["client"], client.hasPrefix("127.0.0.1:"),
                  let port = number(String(client.dropFirst("127.0.0.1:".count))), port <= 65535 else {
                throw Failure("missing, reordered or invalid relay accept")
            }
            sockets.append(RelaySocket(id: id, port: port, row: position))
            continue
        }
        guard id <= sockets.count else { throw Failure("relay event without accepted connection") }
        let i = id - 1
        if line.hasPrefix("LAB_RELAY_CLOSED ") {
            guard f.count == 2, let kind = f["kind"], sockets[i].dial != nil, sockets[i].terminal == nil else {
                throw Failure("duplicate or unconnected relay terminal")
            }
            sockets[i].terminal = (kind, position)
        } else {
            guard f.count == 3, f["client"] == "127.0.0.1:\(sockets[i].port)",
                  sockets[i].dial == nil, !sockets[i].refused else {
                throw Failure("contradictory relay dial result")
            }
            if line.hasPrefix("LAB_RELAY_CONNECT "), let backend = f["backend"],
               ["203.0.113.11:19000", "203.0.113.12:19000"].contains(backend) {
                sockets[i].dial = (backend, position)
            } else if line.hasPrefix("LAB_RELAY_REFUSED "), f["kind"] != nil {
                sockets[i].refused = true
            } else { throw Failure("invalid relay dial result") }
        }
    }
    try require(sockets.allSatisfy { $0.dial != nil || $0.refused }, "relay accept without a dial result")
    return sockets
}

private func placement(_ row: String) throws -> [String: String] {
    let f = try words(row)
    try require(f.count == 2 && number(f["revision"]) != nil && hex(f["sha"] ?? "", count: 64), "invalid placement fence")
    return f
}

func hostReceipt(_ rows: [String], _ phase: String, _ consoles: [GuestConsole],
                 large: Bool = false, rejoin: GuestConsole? = nil, bazel: Bool = false) throws -> ([String], Int) {
    let repairing = phase == "live-repair"
    try require(!bazel || repairing, "unexpected Bazel timing profile")
    let phaseLimit = bazel ? bazelRepairPhaseSeconds * 1000 : (repairing ? 240000 : 315000)
    let repairLimit = bazel ? bazelRepairRecoverySeconds * 1000 : 68000
    try require(consoles.count == slots && repairing == (rejoin != nil) && (!repairing || large),
                "host receipt has the wrong console set")
    let marks = repairing ? liveRepairMarks : phase == "live-loss" ? liveLossMarks : phase == "disk-loss" ? diskLossMarks :
        !large && phase == "fresh" ? freshMarks : coldMarks
    var expected = ["HOST_PHASE phase=\(phase)"] + (1...slots).map { "HOST_DISK slot=\($0) id=" }
    for mark in marks {
        if mark == "@stop-owner4" {
            expected += ["HOST_OWNER4_CUT_REQUEST ", "HOST_OWNER4_STOP "]
            continue
        }
        if mark == "@rejoin-owner4" {
            expected += ["HOST_DEGRADED ", "HOST_OWNER4_RESTART ", "HOST_OWNER4_REJOINED "]
            continue
        }
        expected.append(mark == "@stop-b" ? "HOST_CUT_REQUEST slot=12" : "HOST_MARK name=\(mark)")
        if mark == "@stop-b" { expected.append("HOST_B_STOP slot=12 boot=\(consoles[11].boot)") }
    }
    expected += consoles.enumerated().map { $0.element.receipt(slot: $0.offset + 1) }
    if let rejoin {
        expected.append("HOST_REJOIN_CONSOLE slot=5 boot=\(rejoin.boot) sha=\(rejoin.digest)")
    }
    expected += (1...4).map { "HOST_LAN slot=\($0) " } + ["HOST_COMPLETE phase=\(phase)"]
    try require(rows.count == expected.count, "missing or extra host records")
    var disks = [String](), previous = 0, requested: Int?, degraded: Int?
    for (line, want) in zip(rows, expected) {
        let f = try words(line)
        guard let timestamp = f["ms"], let ms = Int(timestamp), String(ms) == timestamp,
              ms >= previous, ms <= phaseLimit, line.hasSuffix(" ms=\(ms)") else {
            throw Failure("out of order or unbounded host clock")
        }
        previous = ms
        let record = String(line.dropLast(" ms=\(ms)".count))
        if want.hasPrefix("HOST_DISK ") {
            try require(record.hasPrefix(want) && f.count == 3 && identity(f["id"]), "invalid disk record")
            disks.append(f["id"]!)
        } else if want.hasPrefix("HOST_LAN ") {
            try require(record.hasPrefix(want) && f.count == 6 && number(f["sent"]) != nil && f["drops"] == "0" &&
                f["retries"].flatMap(Int.init).map { $0 >= 0 } == true &&
                f["isolated"].flatMap(Int.init).map { $0 >= 0 } == true &&
                (!large && phase == "fresh" && f["slot"] == "4" ||
                    ["disk-loss", "live-loss", "live-repair"].contains(phase) && f["slot"] == "2" || f["isolated"] == "0"),
                "invalid or lossy LAN record")
        } else if want == "HOST_OWNER4_CUT_REQUEST " {
            guard let slot = number(f["warm_slot"]), slot == 11 || (repairing && slot == 12),
                  let bytes = number(f["warm_bytes"]), disks.count == slots,
                  record == "HOST_OWNER4_CUT_REQUEST slot=5 boot=\(consoles[4].boot) disk=\(disks[4]) warm_slot=\(slot) warm_bytes=\(bytes)",
                  try verifiedWarmBytes(consoles[slot - 1], slot: slot, repairing: repairing) == bytes else {
                throw Failure("missing or mismatched pre-cut owner4 payload receipt")
            }
            requested = ms
        } else if want == "HOST_OWNER4_STOP " {
            try require(disks.count == slots &&
                        record == "HOST_OWNER4_STOP slot=5 boot=\(consoles[4].boot) disk=\(disks[4])" &&
                        requested.map { ms - $0 <= 8000 } == true, "invalid or late owner4 stop receipt")
        } else if want == "HOST_DEGRADED " || want == "HOST_OWNER4_RESTART " || want == "HOST_OWNER4_REJOINED " {
            guard let rejoin, disks.count == slots else { throw Failure("unexpected restart event") }
            let boot = want == "HOST_OWNER4_REJOINED " ? rejoin.boot : consoles[4].boot
            try require(record == "\(want)slot=5 boot=\(boot) disk=\(disks[4])", "owner4 restart identity changed")
            if want == "HOST_DEGRADED " { degraded = ms }
        } else {
            if want == "HOST_MARK name=owner4-repair-complete" {
                try require(degraded.map { ms - $0 <= repairLimit } == true, "late owner4 repair")
            }
            try require(record == want, "expected host row \(want)")
            if record.hasPrefix("HOST_CUT_REQUEST ") { requested = ms }
            if record.hasPrefix("HOST_B_STOP ") {
                try require(requested.map { ms - $0 <= 8000 } == true, "B exceeded the stop bound")
            }
        }
    }
    try require(Set(disks).count == slots, "duplicate attached disk")
    return (disks, previous)
}

func verifyTools(_ dir: URL, _ phase: String, _ guests: [[String]]) throws {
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
        case 1: (tools, next) = (["forge-service", "quorum-growth-probe", "etcdctl", "client", "relay"], "DUAL_BOOTSTRAP ")
        case 2...7: (tools, next) = (["forge-service"], "OWNER_READY ")
        case 8...10: (tools, next) = (["etcd", "etcdctl"], "VOTER_READY ")
        default:
            let router = ["forge-service", "etcdctl", "relay"]
            (tools, next) = (phase == "fresh" ? router : router + ["quorum-growth-probe"], "DUAL_ROUTER ")
        }
        try require(rows.filter { $0.hasPrefix("DUAL_EXEC ") } == tools.compactMap { exact[$0] },
                    "verified executable set differs at slot \(index + 1)")
        try ordered(rows, [bootLabel] + tools.map { "DUAL_EXEC name=\($0) " } + [next])
    }
}

func verifyPhase(_ root: URL, _ phase: String) throws -> PhaseReceipt {
    let dir = root.appendingPathComponent(phase)
    let consoles = try guestLogs(dir, phase)
    let guests = consoles.map(\.rows)
    try confirmGuests(guests, phase: phase)
    try verifyTools(dir, phase, guests)
    let control = guests[0]
    let boots = consoles.map(\.boot)
    try require(Set(boots).count == slots && control.suffix(2).elementsEqual([
        "DUAL_CONTROL_COMPLETE boot=\(boots[0])", "FORGE_VM_EXIT=0"]), "invalid controller completion")
    let (disks, ms) = try hostReceipt(lines(dir.appendingPathComponent("host.log")), phase, consoles)
    let bootstrap = try words(required(control, "DUAL_BOOTSTRAP "))
    let base = try bounded(dir.appendingPathComponent("bin/catalog.conf"), 205)
    let pin = sha(base)
    try require(base.count == 205 && bootstrap == ["sha": pin, "data": base.base64EncodedString()], "invalid bootstrap")
    for i in 1...9 {
        let label = i <= 6 ? "OWNER" : "VOTER"
        let ready = try words(required(guests[i], "\(label)_READY "))
        try require(ready["slot"] == String(i <= 6 ? i : i - 6) && ready["boot"] == boots[i] &&
                    ready["phase"] == phase && ready["endpoint"] == roster[i-1], "peer readiness mismatch")
    }
    let voterPins = try (8...10).map { slot -> String in
        let rows = guests[slot - 1].filter { $0.hasPrefix("VOTER_IDENTITY ") }
        let witnesses = phase == "fresh" && slot == 10 ? 2 : 1
        guard rows.count == witnesses, Set(rows).count == 1 else {
            throw Failure("voter identity changed or is missing at slot \(slot)")
        }
        let f = try words(rows[0])
        let cluster = f["cluster"].flatMap(UInt64.init) ?? 0
        let member = f["member"].flatMap(UInt64.init) ?? 0
        try require(f.count == 4 && f["phase"] == phase && f["slot"] == String(slot - 7) &&
                    cluster != 0 && member != 0 && f["cluster"] == String(cluster) &&
                    f["member"] == String(member), "invalid voter identity at slot \(slot)")
        return "\(cluster):\(member)"
    }
    try require(Set(voterPins).count == 3 &&
                Set(voterPins.map { $0.prefix(while: { $0 != ":" }) }).count == 1, "wrong voter roster")
    let routerRecords = try [10, 11].map { i -> [String: String] in
        let f = try words(required(guests[i], "DUAL_ROUTER "))
        try require(f.count == 7 && f["slot"] == String(i+1) && f["boot"] == boots[i] && f["sha"] == pin &&
                    identity(f["parent"]) && identity(f["first"]) && identity(f["second"]) &&
                    Set([f["parent"], f["first"], f["second"]]).count == 3 &&
                    f["listener"]?.range(of: #"^socket:\[[1-9][0-9]*\]$"#, options: .regularExpression) != nil,
                    "invalid router roster")
        return f
    }
    let ownerPins = try direct(report(control, "direct"))
    let relay = try report(control, "relay")
    try catalogStatus(report(control, "status-zero"), repairs: 0)
    let active: [String: String]
    if phase == "fresh" {
        let a = routerRecords[0], held = try words(required(guests[10], "DUAL_A_HELD "))
        let proved = try words(required(guests[10], "DUAL_A_PROVED "))
        let replaced = try words(required(guests[10], "DUAL_A_REPLACED "))
        let original = a["second"]!.split(separator: ":")[0]
        try require(held.count == 5 && held == proved && held["boot"] == boots[10] &&
                    held["parent"] == a["parent"] && held["survivor"] == a["second"] &&
                    held["retired"] == a["first"] && held["listener"] == a["listener"] &&
                    replaced.count == 3 && replaced["boot"] == boots[10] && replaced["survivor"] == String(original) &&
                    number(replaced["replacement"]) != nil && replaced["replacement"] != String(original) &&
                    replaced["replacement"] != String(a["first"]!.split(separator: ":")[0]), "invalid surviving worker proof")
        try ordered(guests[10], ["DUAL_ROUTER ", "DUAL_A_HELD ", "DUAL_A_PROVED ", "DUAL_A_REPLACED ", "DUAL_ROUTER_COMPLETE "])
        try routed(report(control, "seed"), "seed", 255, 1)
        try clientFault(control, relay)
        try routed(report(control, "pending-write"), "seed", 254, 1)
        let pending = try placement(required(control, "DUAL_PENDING "))
        let copies = try control.filter { $0.hasPrefix("DUAL_COPY ") }.map(words)
        try require(copies.count == 6 && Set(copies.compactMap { number($0["owner"]) }) == Set(1...6) &&
            copies.allSatisfy { $0.count == 4 && $0["bytes"] == "131072" && $0["id"] == "254" && $0["sha256"] == pendingDigest } &&
            (try words(required(control, "DUAL_PENDING_WRITE "))) == ["revision": pending["revision"]!], "pending write proof mismatch")
        try ordered(control, ["DUAL_REPORT_END pending-write"] +
            (1...6).map { "DUAL_COPY owner=\($0) " } + ["DUAL_PENDING_WRITE "])
        active = try placement(required(control, "DUAL_COMMITTED "))
        try require(number(active["revision"])! > number(pending["revision"])! && active["sha"] != pending["sha"],
                    "placement failed to advance")
        try require(control.filter { $0.hasPrefix("DUAL_DEBT ") } == ["DUAL_DEBT count=6", "DUAL_DEBT count=0"],
                    "wrong debt transition")
        try ordered(control, ["DUAL_COMMITTED ", "DUAL_REPORT outage", "DUAL_REPORT status-six",
                              "DUAL_DEBT count=6", "DUAL_REPORT status-zero", "DUAL_DEBT count=0",
                              "DUAL_REPORT direct", "DUAL_REPORT relay", "DUAL_CONTROL_COMPLETE "])
        try catalogStatus(report(control, "status-six"), repairs: 6)
        try require(try report(control, "outage").count == 33, "outage receipt incomplete")
        for (i, label) in [(6, "OWNER"), (9, "VOTER")] {
            try ordered(guests[i], ["\(label)_READY ", "\(label)_OFFLINE ", "\(label)_REJOINED "])
            let old = try words(required(guests[i], "\(label)_OFFLINE "))
            let restored = try words(required(guests[i], "\(label)_REJOINED "))
            try require(old["boot"] == boots[i] && restored["boot"] == boots[i] &&
                old["endpoint"] == roster[i-1] && restored["endpoint"] == roster[i-1] &&
                old["status"] == "137" && number(old["pid"]) != nil && number(old["birth"]) != nil &&
                number(restored["pid"]) != nil && number(restored["birth"]) != nil &&
                (old["pid"] != restored["pid"] || old["birth"] != restored["birth"]), "wrong outage/rejoin process identity")
        }
    } else {
        active = try placement(required(control, "DUAL_COLD "))
        try require(!control.contains { ["DUAL_ARM ", "DUAL_PENDING ", "DUAL_DEBT ", "DUAL_RETRY "].contains(where: $0.hasPrefix) },
                    "unexpected cold mutations")
        try routed(report(control, "cold"), "verify", 254, 10)
        for i in [10, 11] {
            let expected = " probe_complete role=routed mode=verify first=254 count=10"
            try require(guests[i].filter { $0.hasPrefix("QUORUM_GROWTH ") && $0.hasSuffix(expected) }.count == 1,
                        "missing cold route proof at slot \(i+1)")
        }
    }
    return PhaseReceipt(disks: disks, boots: boots, pin: pin, active: active, ownerPins: ownerPins, voterPins: voterPins, duration: ms)
}

func verifyRun(_ root: URL) throws {
    let a = try verifyPhase(root, "fresh"), b = try verifyPhase(root, "reopen")
    try require(a.disks == b.disks && Set(a.boots).isDisjoint(with: b.boots) && a.pin == b.pin &&
                a.active == b.active && a.ownerPins == b.ownerPins && a.voterPins == b.voterPins, "cold reopen evidence differs from fresh")
    print("DUAL_VERIFIED fresh_ms=\(a.duration) reopen_ms=\(b.duration) acknowledged=10 direct_copies_per_phase=30")
}

func selfTest() throws {
    func rejects(_ name: String, _ test: () throws -> Void) throws {
        do { try test() } catch { print("rejected \(name)"); return }
        throw Failure("negative fixture passed: \(name)")
    }
    let boot = "00112233-4455-6677-8899-aabbccddeeff"
    var host = ["HOST_PHASE phase=fresh"] + (1...slots).map { "HOST_DISK slot=\($0) id=1:\($0)" }
    for mark in freshMarks {
        if mark == "@stop-b" {
            host += ["HOST_CUT_REQUEST slot=12", "HOST_B_STOP slot=12 boot=\(boot)"]
        } else { host.append("HOST_MARK name=\(mark)") }
    }
    let consoles = (1...slots).map { _ in GuestConsole(rows: [], boot: boot, digest: sha(Data())) }
    host += consoles.enumerated().map { $0.element.receipt(slot: $0.offset + 1) }
    host += (1...4).map { "HOST_LAN slot=\($0) sent=1 drops=0 retries=0 isolated=0" }
    host.append("HOST_COMPLETE phase=fresh")
    host = host.enumerated().map { "\($0.element) ms=\($0.offset)" }
    _ = try hostReceipt(host, "fresh", consoles)
    try rejects("missing forced stop") { _ = try hostReceipt(host.filter { !$0.hasPrefix("HOST_B_STOP") }, "fresh", consoles) }
    try rejects("wrong forced boot") {
        let wrong = host.map { $0.hasPrefix("HOST_B_STOP ") ? $0.replacingOccurrences(of: "0011", with: "9011") : $0 }
        _ = try hostReceipt(wrong, "fresh", consoles)
    }
    try rejects("unexpected LAN loss") { _ = try hostReceipt(host.map { $0.replacingOccurrences(of: "drops=0", with: "drops=1") }, "fresh", consoles) }
    try rejects("wrong disk") { _ = try hostReceipt(host.map { $0.replacingOccurrences(of: "slot=2 id=1:2 ", with: "slot=2 id=1:1 ") }, "fresh", consoles) }
    try rejects("inverted host transition") { var swap = host; swap.swapAt(17, 18); _ = try hostReceipt(swap, "fresh", consoles) }
    try rejects("duplicate JSON count") {
        _ = try json(#"{"count":0,"count":10}"#)
    }
    try rejects("missing report end") { _ = try report(["DUAL_REPORT seed", "{}"], "seed") }
    let client = [
        "DUAL_PENDING revision=5 sha=abc", "DUAL_PREFIX port=9001 wire_bytes=16384", "DUAL_ARM port=9001",
        "DUAL_INTERRUPTED port=9001 kind=io", "DUAL_RETRY port=9002 bytes=131072 id=255 sha256=\(heldDigest)",
        "DUAL_REPORT pending-write", "DUAL_PENDING_WRITE revision=5", "DUAL_COMMITTED revision=6 sha=def"
    ]
    let relay = [
        "LAB_RELAY_READY role=control",
        "LAB_RELAY_ACCEPT id=1 client=127.0.0.1:9001",
        "LAB_RELAY_CONNECT id=1 client=127.0.0.1:9001 backend=203.0.113.12:19000",
        "LAB_RELAY_CLOSED id=1 kind=Fenced",
        "LAB_RELAY_ACCEPT id=2 client=127.0.0.1:9002",
        "LAB_RELAY_CONNECT id=2 client=127.0.0.1:9002 backend=203.0.113.11:19000",
        "LAB_RELAY_CLOSED id=2 kind=Eof",
        "LAB_RELAY_ACCEPT id=3 client=127.0.0.1:9003",
        "LAB_RELAY_CONNECT id=3 client=127.0.0.1:9003 backend=203.0.113.11:19000",
    ]
    try clientFault(client, relay)
    try rejects("retry still on B") { try clientFault(client, relay.map { $0.replacingOccurrences(of: ".11:", with: ".12:") }) }
    try rejects("missing explicit original socket retirement") {
        try clientFault(client, relay.filter { !$0.hasPrefix("LAB_RELAY_CLOSED ") })
    }
    try rejects("duplicate retry") { try clientFault(client + [client[4]], relay) }
    try rejects("wrong recovered bytes") { try clientFault(client.map { $0.replacingOccurrences(of: "bytes=131072", with: "bytes=131071") }, relay) }
    try rejects("clean early EOF") { try clientFault(client.map { $0.replacingOccurrences(of: "kind=io", with: "kind=eof") }, relay) }
    try rejects("duplicate pinned copy") {
        _ = try direct([#"{"schema":"forge-quorum-growth-probe-v1","mode":"guest-direct","event":"summary","passed":true,"first":254,"last":263,"count":10,"verified_items":10,"verified_copies":30,"verified_bytes":3932160,"weight":1,"moved_items":8,"old_ports":[19101,19102,19103],"new_ports":[19104,19105,19106],"old_owner_ids":[],"new_owner_ids":[]}"#])
    }
    print("dual host evidence fixtures passed")
}
