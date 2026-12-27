import Foundation

// The producer emits compact ASCII JSON. Keep values as exact tokens,
// including numbers and null, and reject duplicate or additional fields.
private func repairFields(_ row: String, limit: Int) throws -> [String: String] {
    guard row.utf8.count <= limit, row.hasPrefix("{\""), row.hasSuffix("}") else {
        throw Failure("invalid live-repair evidence object")
    }
    var fields: [String: String] = [:]
    let entries = String(row.dropFirst(2).dropLast()).components(separatedBy: ",\"")
    for entry in entries {
        let pair = entry.components(separatedBy: "\":")
        guard pair.count == 2, fields.updateValue(pair[1], forKey: pair[0]) == nil else {
            throw Failure("malformed or duplicate live-repair field")
        }
    }
    return fields
}

private func repairQuote(_ token: String) -> String { "\"\(token)\"" }

private enum RepairKey: String {
    case file, sidecar, repair, action

    var identity: (String, Int) {
        switch self {
        case .file: ("34136de4f8b3514c9b54665d1d2b27202859d66b13b96d9db90e186426a1ecb3", 16_777_253)
        case .sidecar: ("0f937a9a7eac7bb4c14fe618262e0dae1ad285ac512ab097fd206cad6270231a", 97)
        case .repair: ("d2c8f26704626120a51e1ed82fbe08a10682198cf2d69412d88e08cde7758afc", 16_777_253)
        case .action: ("4e10cc9b54fad6b29bfb0b83360678707ece8874087bc062b7ea6a2259caa7a0", 89)
        }
    }
}

private enum RepairPeer: String, Hashable {
    case a, b, owner4, owner5, owner6

    var ownerIndex: Int? {
        switch self {
        case .a, .b: nil
        case .owner4: 3
        case .owner5: 4
        case .owner6: 5
        }
    }
}

private enum RepairOperation: String {
    case read, missing, write
    case provePin = "prove-pin"
    case getAction = "get_action"
}

private struct RepairCall {
    let peer: RepairPeer
    let key: RepairKey
    let operation: RepairOperation

    init(_ peer: RepairPeer, _ key: RepairKey, _ operation: RepairOperation = .read) {
        self.peer = peer
        self.key = key
        self.operation = operation
    }
}

private struct RepairProbe {
    let rows: [String]
    let pins: [String]
    var ports: [RepairPeer: Int]
    private var index = 0

    init(_ rows: [String], pins: [String], ports: [RepairPeer: Int]) {
        self.rows = rows
        self.pins = pins
        self.ports = ports
    }

    // Concurrent calls may finish in either order. Attempt order is still
    // exact per peer, and no row from another wave can discharge this one.
    mutating func wave(_ phase: String, _ calls: [RepairCall]) throws {
        let expected = Dictionary(uniqueKeysWithValues: calls.map { (repairQuote($0.peer.rawValue), $0) })
        var seen: Set<RepairPeer> = []
        var retry: Set<RepairPeer> = []
        while seen.count < calls.count {
            guard index < rows.count else { throw Failure("missing \(phase) live-repair RPC") }
            var row = try repairFields(rows[index], limit: 512)
            guard let via = row["via"], let call = expected[via], !seen.contains(call.peer),
                  let result = row.removeValue(forKey: "result"),
                  let source = row.removeValue(forKey: "source_port") else {
                throw Failure("unexpected \(phase) live-repair RPC")
            }
            let attempt = retry.contains(call.peer) ? 2 : 1
            let owner = call.peer.ownerIndex
            let (hash, size) = call.key.identity
            try require(row == [
                "event": repairQuote("rpc"), "phase": repairQuote(phase),
                "op": repairQuote(call.operation.rawValue), "via": via, "key": repairQuote(call.key.rawValue),
                "sha256": repairQuote(hash), "size": String(size), "attempt": String(attempt),
                "pin": owner.map { repairQuote(pins[$0]) } ?? "null"
            ], "wrong identity, attempt or bytes in \(phase) \(call.peer.rawValue) RPC")

            let port = number(source).flatMap { $0 <= 65535 ? $0 : nil }
            if result == repairQuote("transport") {
                try require(attempt == 1 && owner != nil && call.operation == .read &&
                            (port != nil || source == "null"),
                            "forbidden live-repair transport retry in \(phase)")
                retry.insert(call.peer)
            } else {
                try require(result == repairQuote("verified"), "unverified \(phase) live-repair RPC")
                if call.operation == .provePin {
                    try require(source == "null", "unexpected source port in rejoined pin proof")
                } else {
                    guard let port else { throw Failure("missing or invalid live-repair source port") }
                    if owner == nil {
                        try require(ports[call.peer] == nil || ports[call.peer] == port,
                                    "live-repair router changed its held session")
                        ports[call.peer] = port
                    }
                }
                seen.insert(call.peer)
            }
            index += 1
        }
    }

    mutating func pair(_ phase: String, _ key: RepairKey, _ operation: RepairOperation = .read) throws {
        try wave(phase, [RepairCall(.a, key, operation), RepairCall(.b, key, operation)])
    }

    func finish(_ gate: String) throws {
        guard index == rows.count - 1,
              try repairFields(rows[index], limit: 128) == [
                "event": repairQuote("gate"), "name": repairQuote(gate)
              ] else {
            throw Failure("missing or misplaced live-repair \(gate) gate")
        }
    }
}

private enum RepairStage {
    case warm, debt, complete, final

    var reports: [String] {
        let warm = ["large-cold-status", "large-repair-warm"]
        let debt = warm + ["large-repair-degraded", "large-debt-status"]
        let complete = debt + ["large-repaired-status"]
        switch self {
        case .warm: return warm
        case .debt: return debt
        case .complete: return complete
        case .final: return complete + ["large-repair-final"]
        }
    }
}

private let repairBaseMarkers = [
    "DUAL_BOOT", "DUAL_LARGE_PROFILE", "DUAL_BOOTSTRAP", "DUAL_COLD", "DUAL_LARGE_CONFIG"
]
private let repairTerminalMarkers = ["DUAL_LARGE_SPOOL", "DUAL_CONTROL_COMPLETE"]

private func repairReportMarkers(_ name: String) -> [String] {
    ["DUAL_REPORT \(name)", "DUAL_REPORT_END \(name)"]
}

private let bazelCatalogMarker = "DUAL_BAZEL_CATALOG"
private let bazelRepairMarkers = repairBaseMarkers + repairReportMarkers("large-cold-status") + [
    "DUAL_BAZEL stage=prepare", "DUAL_BAZEL stage=preflight", "DUAL_BAZEL stage=seed",
    bazelCatalogMarker, "DUAL_BAZEL stage=warm"
] + repairReportMarkers("large-repair-warm") + repairReportMarkers("large-repair-degraded") +
    ["DUAL_BAZEL stage=outage"] + repairReportMarkers("large-debt-status") +
    repairReportMarkers("large-repaired-status") + repairReportMarkers("large-repair-final") +
    ["DUAL_BAZEL stage=repaired"] + repairTerminalMarkers

private func bazelRepairRow(_ row: String) -> Bool {
    row.hasPrefix("DUAL_BAZEL")
}

private func repairMarker(_ row: String) -> String? {
    guard row.hasPrefix("DUAL_"), !row.hasPrefix("DUAL_EXEC ") else { return nil }
    return row.hasPrefix("DUAL_REPORT") ? row : String(row.prefix { $0 != " " })
}

// Only project out pilot rows after validating the complete observed prefix.
func repairControlMarkers(_ control: [String], bazel: Bool = false) -> [String] {
    control.compactMap { row in
        bazel && bazelRepairRow(row) ? nil : repairMarker(row)
    }
}

private func bazelDecimal(_ field: Substring, _ prefix: String) -> Int? {
    guard field.hasPrefix(prefix) else { return nil }
    let value = String(field.dropFirst(prefix.count))
    return value == "0" ? 0 : number(value)
}

private func bazelHitReceipt(_ row: String, marker: String, boot: String, revision: Int,
                             seedReceipt: Int?) throws -> Int? {
    let preflight = marker == "DUAL_BAZEL stage=preflight"
    let seed = marker == "DUAL_BAZEL stage=seed"
    let hits = preflight || seed ? 0 : 1
    let endpoint: String
    switch marker {
    case "DUAL_BAZEL stage=preflight": endpoint = "none"
    case "DUAL_BAZEL stage=seed", "DUAL_BAZEL stage=outage": endpoint = "203.0.113.11:19000"
    default: endpoint = "203.0.113.12:19000"
    }
    let route = preflight ? "generation=none placement_revision=none" :
        "generation=2 placement_revision=\(revision)"
    let artifact = "34136de4f8b3514c9b54665d1d2b27202859d66b13b96d9db90e186426a1ecb3"
    let prefix = "\(marker) boot=\(boot) endpoint=\(endpoint) hits=\(hits) local=\(1 - hits) " +
        "sha256=\(artifact) size=16777253 \(route) "
    guard row.hasPrefix(prefix) else { throw Failure("invalid \(marker) routing or hit evidence") }
    let fields = row.dropFirst(prefix.count).split(separator: " ", omittingEmptySubsequences: false)
    guard fields.count == 4, bazelDecimal(fields[1], "free_with_base_kib=") != nil,
          let free = bazelDecimal(fields[2], "free_kib="), free >= 98304,
          let elapsed = bazelDecimal(fields[3], "elapsed_seconds="), elapsed <= (preflight ? 150 : 125) else {
        throw Failure("invalid \(marker) resource evidence")
    }
    if preflight {
        try require(fields[0] == "receipt_revision=none", "Bazel preflight used a remote receipt")
        return nil
    }
    guard let receipt = bazelDecimal(fields[0], "receipt_revision="), receipt > 0 else {
        throw Failure("missing \(marker) artifact receipt")
    }
    try require(seed || seedReceipt == receipt, "Bazel artifact receipt changed")
    return receipt
}

func validateBazelRepair(_ control: [String], cut: RecoveryCut, complete: Bool) throws -> Int? {
    var cursor = 0
    var boot: String?
    var seedReceipt: Int?
    var objects: Int?
    for row in control {
        guard let stockMarker = repairMarker(row) else { continue }
        let marker = stockMarker == "DUAL_BAZEL" ?
            row.split(separator: " ", maxSplits: 2, omittingEmptySubsequences: false)
                .prefix(2).joined(separator: " ") : stockMarker
        guard cursor < bazelRepairMarkers.count, marker == bazelRepairMarkers[cursor] else {
            throw Failure("unexpected or reordered Bazel live-repair evidence")
        }
        cursor += 1
        if marker == "DUAL_BOOT" {
            let fields = try words(row)
            guard let id = fields["boot"], bootID(id),
                  fields == ["slot": "1", "phase": "live-repair", "boot": id] else {
                throw Failure("invalid Bazel live-repair controller boot")
            }
            boot = id
        }
        guard bazelRepairRow(marker), let boot else { continue }
        switch marker {
        case "DUAL_BAZEL stage=prepare":
            let fields = try words(row)
            guard let bazel = fields["bazel_sha"], let rootfs = fields["rootfs_sha"],
                  hex(bazel, count: 64), hex(rootfs, count: 64),
                  row == "\(marker) boot=\(boot) bazel_sha=\(bazel) rootfs_sha=\(rootfs)" else {
                throw Failure("invalid Bazel prepare receipt")
            }
        case bazelCatalogMarker:
            let prefix = "\(marker) boot=\(boot) generation=2 placement_revision=\(cut.revision) actions=2 "
            guard cut.revision > 0, row.hasPrefix(prefix), seedReceipt != nil,
                  let count = bazelDecimal(row.dropFirst(prefix.count), "objects_after_seed="),
                  (4...6).contains(count) else {
                throw Failure("invalid Bazel seed catalog evidence")
            }
            objects = count
        default:
            let receipt = try bazelHitReceipt(row, marker: marker, boot: boot, revision: cut.revision,
                                              seedReceipt: seedReceipt)
            if marker == "DUAL_BAZEL stage=seed" { seedReceipt = receipt }
        }
    }
    try require(!complete || cursor == bazelRepairMarkers.count, "incomplete Bazel live-repair evidence")
    return objects
}

private func repairStatus(_ rows: [String], name: String, cut: RecoveryCut, objects: Int, actions: Int = 1, repairs: Int) throws {
    let data = try report(rows, name)
    guard data.count == 1, let line = data.first else { throw Failure("expected one \(name) row") }
    try require(try repairFields(line, limit: 4096) == [
        "revision": String(cut.revision), "state": repairQuote("active"), "generation": "2",
        "groups": "[[19101,19102,19103],[19104,19105,19106]]", "destination": "null",
        "weight": "null", "worker_revision": "null", "acks": "2", "objects": String(objects),
        "actions": String(actions), "aborts": "0", "repairs": String(repairs)
    ], "wrong CONFIG, placement or accounting in \(name)")
}

private func checkRepairReports(_ control: [String], cut: RecoveryCut, stage: RepairStage, bazel: Bool) throws {
    try require(cut.revision > 0 && cut.pins.count == 6 && Set(cut.pins).count == 6 &&
                cut.pins.allSatisfy { hex($0, count: 64) && $0.contains(where: { $0 != "0" }) },
                "invalid retained live-repair roster")
    let seededObjects: Int
    if bazel {
        guard let count = try validateBazelRepair(control, cut: cut, complete: stage == .final) else {
            throw Failure("missing Bazel seed catalog evidence")
        }
        seededObjects = count
    } else {
        seededObjects = 4
    }
    var expected = repairBaseMarkers + stage.reports.flatMap(repairReportMarkers)
    if stage == .final { expected += repairTerminalMarkers }
    try require(repairControlMarkers(control, bazel: bazel) == expected,
                "unexpected or reordered live-repair controller reports")
    let bootstrap = "DUAL_BOOTSTRAP sha=\(sha(cut.bootstrap)) data=\(cut.bootstrap.base64EncodedString())"
    try require(try required(control, "DUAL_BOOTSTRAP ") == bootstrap, "live repair changed retained bootstrap")
    let config = try verifyLargeConfig(control, stage: "cold", bootstrap: cut.bootstrap)
    try require(config.revision == cut.revision && config.bytes == cut.config && config.pins == cut.pins,
                "live repair changed retained CONFIG or original owner pins")
    try repairStatus(control, name: "large-cold-status", cut: cut, objects: 4, repairs: 0)

    var warm = RepairProbe(try report(control, "large-repair-warm"), pins: cut.pins, ports: [:])
    try warm.pair("warm", .action, .getAction)
    for _ in 0..<3 { try warm.pair("warm", .file) }
    try warm.pair("warm", .sidecar)
    try warm.finish("read-prefixes")
    if stage == .warm { return }

    var debt = RepairProbe(try report(control, "large-repair-degraded"), pins: cut.pins, ports: warm.ports)
    try debt.pair("cut", .file)
    try debt.pair("degraded", .action, .getAction)
    try debt.pair("degraded", .file)
    try debt.pair("degraded", .sidecar)
    try debt.wave("before-write", [RepairCall(.owner5, .repair, .missing), RepairCall(.owner6, .repair, .missing)])
    try debt.wave("degraded", [RepairCall(.a, .repair, .write)])
    try debt.wave("after-write", [RepairCall(.owner5, .repair), RepairCall(.owner6, .repair), RepairCall(.b, .repair)])
    try debt.finish("degraded-ack")
    try repairStatus(control, name: "large-debt-status", cut: cut, objects: seededObjects + 1, actions: bazel ? 2 : 1, repairs: 1)
    if stage == .debt { return }

    try repairStatus(control, name: "large-repaired-status", cut: cut, objects: seededObjects + 1, actions: bazel ? 2 : 1, repairs: 0)
    if stage == .complete { return }

    var final = RepairProbe(try report(control, "large-repair-final"), pins: cut.pins, ports: debt.ports)
    try final.wave("repaired", [RepairCall(.owner4, .repair, .provePin)])
    for key in [RepairKey.file, .sidecar, .repair] {
        try final.wave("repaired", [RepairCall(.owner4, key)])
    }
    try final.pair("repaired", .action, .getAction)
    try final.pair("repaired", .file)
    try final.pair("repaired", .sidecar)
    try final.wave("repaired", [RepairCall(.a, .repair)])
    try final.finish("verified")
    guard let boot = try words(required(control, "DUAL_BOOT "))["boot"], bootID(boot) else {
        throw Failure("invalid live-repair controller boot")
    }
    try require(try required(control, "DUAL_LARGE_SPOOL ") ==
                    "DUAL_LARGE_SPOOL slot=1 boot=\(boot) path=/data/copy-spool empty=1" &&
                required(control, "DUAL_CONTROL_COMPLETE ") == "DUAL_CONTROL_COMPLETE boot=\(boot)",
                "wrong live-repair controller terminal evidence")
}

func validateRepairWarm(_ control: [String], cut: RecoveryCut, bazel: Bool = false) throws {
    try checkRepairReports(control, cut: cut, stage: .warm, bazel: bazel)
}

func validateRepairDebt(_ control: [String], cut: RecoveryCut, bazel: Bool = false) throws {
    try checkRepairReports(control, cut: cut, stage: .debt, bazel: bazel)
}

func validateRepairComplete(_ control: [String], cut: RecoveryCut, bazel: Bool = false) throws {
    try checkRepairReports(control, cut: cut, stage: .complete, bazel: bazel)
}

func validateRepairReports(_ control: [String], cut: RecoveryCut, bazel: Bool = false) throws {
    try checkRepairReports(control, cut: cut, stage: .final, bazel: bazel)
}
