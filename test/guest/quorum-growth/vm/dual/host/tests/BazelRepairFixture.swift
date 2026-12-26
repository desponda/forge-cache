import Foundation

// The baseline supplies the independently generated stock RPCs, pins, CONFIG
// and consoles. Add only literal pilot evidence from the guest shell contract.
private struct PilotTranscript {
    let rows: [String]
    let boot: String
    let objectCount: Int

    private func index(_ marker: String) throws -> Int {
        let matches = rows.indices.filter { rows[$0] == marker }
        guard matches.count == 1, let index = matches.first else {
            throw Failure("expected one fixture marker: \(marker)")
        }
        return index
    }

    func through(_ marker: String) throws -> [String] {
        let end = try index(marker)
        return Array(rows[...end])
    }

    init(stock: GuestConsole, seedObjects: Int) throws {
        boot = stock.boot
        objectCount = seedObjects
        let artifact = "34136de4f8b3514c9b54665d1d2b27202859d66b13b96d9db90e186426a1ecb3"
        let binary = "abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789"
        let rootfs = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
        var content = stock.rows

        func receipt(_ stage: String, _ endpoint: String, _ hits: Int, _ route: String, _ seconds: Int) -> String {
            "DUAL_BAZEL stage=\(stage) boot=\(stock.boot) endpoint=\(endpoint) hits=\(hits) local=\(1 - hits) " +
                "sha256=\(artifact) size=16777253 \(route) " +
                "free_with_base_kib=105000 free_kib=125000 elapsed_seconds=\(seconds)"
        }

        func insert(_ new: [String], before anchor: String) throws {
            let matches = content.indices.filter { content[$0] == anchor }
            guard matches.count == 1, let index = matches.first else {
                throw Failure("expected one stock fixture anchor: \(anchor)")
            }
            content.insert(contentsOf: new, at: index)
        }

        // The artifact already exists in the cold seed. Its unchanged
        // receipt revision may be older than the generation-two CONFIG.
        let route = "generation=2 placement_revision=17 receipt_revision=11"
        try insert([
            "DUAL_BAZEL stage=prepare boot=\(stock.boot) bazel_sha=\(binary) rootfs_sha=\(rootfs)",
            receipt("preflight", "none", 0, "generation=none placement_revision=none receipt_revision=none", 29),
            receipt("seed", "203.0.113.11:19000", 0, route, 22),
            "DUAL_BAZEL_CATALOG boot=\(stock.boot) generation=2 placement_revision=17 actions=2 objects_after_seed=\(seedObjects)",
            receipt("warm", "203.0.113.12:19000", 1, route, 15)
        ], before: "DUAL_REPORT large-repair-warm")
        try insert([receipt("outage", "203.0.113.11:19000", 1, route, 121)], before: "DUAL_REPORT large-debt-status")
        try insert([receipt("repaired", "203.0.113.12:19000", 1, route, 16)],
                   before: "DUAL_LARGE_SPOOL slot=1 boot=\(stock.boot) path=/data/copy-spool empty=1")

        for name in ["large-debt-status", "large-repaired-status"] {
            guard let i = content.firstIndex(of: "DUAL_REPORT \(name)"), content.count > i + 2,
                  content[i + 2] == "DUAL_REPORT_END \(name)",
                  content[i + 1].contains(#""objects":5,"actions":1"#) else {
                throw Failure("missing stock status for \(name)")
            }
            content[i + 1] = content[i + 1].replacingOccurrences(
                of: #""objects":5,"actions":1"#, with: #""objects":\#(seedObjects + 1),"actions":2"#)
        }
        rows = content
    }

    func replacing(_ prefix: String, _ body: (String) -> [String]) throws -> [String] {
        let matches = rows.indices.filter { rows[$0].hasPrefix(prefix) }
        guard matches.count == 1, let i = matches.first else {
            throw Failure("expected one row to mutate: \(prefix)")
        }
        let change = body(rows[i])
        try require(change != [rows[i]], "mutation did not change \(prefix)")
        var result = rows
        result.replaceSubrange(i...i, with: change)
        return result
    }

    func field(_ prefix: String, _ old: String, _ new: String) throws -> [String] {
        try replacing(prefix) { [$0.replacingOccurrences(of: old, with: new)] }
    }

    func status(_ name: String, _ old: String, _ new: String) throws -> [String] {
        let i = try index("DUAL_REPORT \(name)") + 1
        try require(rows.indices.contains(i + 1) && rows[i + 1] == "DUAL_REPORT_END \(name)",
                    "fixture status is not a single row")
        var result = rows
        result[i] = result[i].replacingOccurrences(of: old, with: new)
        try require(result != rows, "mutation did not change \(name)")
        return result
    }

    func moved(_ prefix: String, before anchor: String) throws -> [String] {
        let selected = rows.filter { $0.hasPrefix(prefix) }
        guard selected.count == 1, let row = selected.first else {
            throw Failure("expected one row to move: \(prefix)")
        }
        var result = rows.filter { !$0.hasPrefix(prefix) }
        guard let i = result.firstIndex(of: anchor) else {
            throw Failure("missing move target: \(anchor)")
        }
        result.insert(row, at: i)
        try require(result != rows, "move did not change \(prefix)")
        return result
    }
}

private func refuses(_ name: String, diagnostic: String? = nil, _ attempt: () throws -> Void) throws {
    do { try attempt() }
    catch {
        if let diagnostic {
            try require(String(describing: error).contains(diagnostic),
                        "wrong rejection for \(name): \(error)")
        }
        return
    }
    throw Failure("accepted invalid Bazel repair evidence: \(name)")
}

private func checkPilotParser(_ pilot: PilotTranscript, cut: RecoveryCut) throws {
    let all = pilot.rows
    let cold = try pilot.through("DUAL_REPORT_END large-cold-status")
    let warm = try pilot.through("DUAL_REPORT_END large-repair-warm")
    let debt = try pilot.through("DUAL_REPORT_END large-debt-status")
    let repaired = try pilot.through("DUAL_REPORT_END large-repaired-status")
    let final = try pilot.through("DUAL_CONTROL_COMPLETE boot=\(pilot.boot)")
    try require(try validateBazelRepair(cold, cut: cut, complete: false) == nil, "cold cut claimed a Bazel seed")
    for prefix in [warm, debt, repaired] {
        try require(try validateBazelRepair(prefix, cut: cut, complete: false) == pilot.objectCount,
                    "incremental pilot lost exact seed count")
    }
    try validateRepairWarm(warm, cut: cut, bazel: true)
    try validateRepairDebt(debt, cut: cut, bazel: true)
    try validateRepairComplete(repaired, cut: cut, bazel: true)
    for transcript in [final, all] {
        try require(try validateBazelRepair(transcript, cut: cut, complete: true) == pilot.objectCount,
                    "complete pilot lost exact seed count")
        try validateRepairReports(transcript, cut: cut, bazel: true)
    }

    let prepare = "DUAL_BAZEL stage=prepare "
    let preflight = "DUAL_BAZEL stage=preflight "
    let seed = "DUAL_BAZEL stage=seed "
    let catalog = "DUAL_BAZEL_CATALOG "
    let warmRow = "DUAL_BAZEL stage=warm "
    let outage = "DUAL_BAZEL stage=outage "
    let repairedRow = "DUAL_BAZEL stage=repaired "
    let mutations: [(String, [String])] = [
        ("malformed prepare hash", try pilot.field(prepare, "bazel_sha=abcdef", "bazel_sha=zbcdef")),
        ("unknown field", try pilot.replacing(seed) { [$0 + " extra=1"] }),
        ("duplicate field", try pilot.replacing(warmRow) { [$0 + " hits=1"] }),
        ("wrong controller boot", try pilot.field(outage, pilot.boot, "abcdabcd-abcd-abcd-abcd-000000000077")),
        ("wrong outage endpoint", try pilot.field(outage, "203.0.113.11:19000", "203.0.113.12:19000")),
        ("wrong warm endpoint port", try pilot.field(warmRow, ":19000", ":19001")),
        ("preflight used a remote receipt", try pilot.field(preflight, "receipt_revision=none", "receipt_revision=11")),
        ("seed without artifact receipt", try pilot.field(seed, "receipt_revision=11", "receipt_revision=none")),
        ("repaired artifact incarnation changed", try pilot.field(repairedRow, "receipt_revision=11", "receipt_revision=12")),
        ("outage placed at another revision", try pilot.field(outage, "placement_revision=17", "placement_revision=18")),
        ("wrong artifact hash", try pilot.field(repairedRow, "sha256=34136de4", "sha256=44136de4")),
        ("wrong artifact length", try pilot.field(seed, "size=16777253", "size=16777254")),
        ("local rerun during outage", try pilot.field(outage, "hits=1 local=0", "hits=0 local=1")),
        ("invalid local/hit count", try pilot.field(warmRow, "hits=1 local=0", "hits=1 local=1")),
        ("excessive outage duration", try pilot.field(outage, "elapsed_seconds=121", "elapsed_seconds=126")),
        ("insufficient remaining scratch", try pilot.field(repairedRow, "free_kib=125000", "free_kib=98303")),
        ("wrong action count after seed", try pilot.field(catalog, "actions=2", "actions=1")),
        ("unbounded seed objects", try pilot.field(catalog, "objects_after_seed=5", "objects_after_seed=7"))
    ]
    for (name, altered) in mutations {
        try refuses(name) { _ = try validateBazelRepair(altered, cut: cut, complete: true) }
    }

    // The pilot marker parser returns the expected count. The composed
    // repair verifier checks the JSON report bodies against that count.
    let accounting: [(String, String, String, String)] = [
        ("debt status has no additional object", "large-debt-status", #""objects":6"#, #""objects":5"#),
        ("cold status already includes the extra action", "large-cold-status", #""actions":1"#, #""actions":2"#),
        ("post-write status omitted the Bazel action", "large-repaired-status", #""actions":2"#, #""actions":1"#),
        ("repair status still has debt", "large-repaired-status", #""repairs":0"#, #""repairs":1"#),
        ("outage status claims no debt", "large-debt-status", #""repairs":1"#, #""repairs":0"#)
    ]
    for (name, report, old, new) in accounting {
        let altered = try pilot.status(report, old, new)
        try refuses(name, diagnostic: "accounting in \(report)") {
            try validateRepairReports(altered, cut: cut, bazel: true)
        }
    }

    for prefix in [prepare, preflight, seed, catalog, warmRow, outage, repairedRow] {
        try refuses("missing \(prefix)") {
            _ = try validateBazelRepair(pilot.replacing(prefix) { _ in [] }, cut: cut, complete: true)
        }
        try refuses("duplicate \(prefix)") {
            _ = try validateBazelRepair(pilot.replacing(prefix) { [$0, $0] }, cut: cut, complete: true)
        }
    }
    let crossings = [
        ("outage before degraded proof", outage, "DUAL_REPORT_END large-repair-degraded"),
        ("repaired hit before direct proof", repairedRow, "DUAL_REPORT_END large-repair-final"),
        ("seed before cold cut", seed, "DUAL_REPORT_END large-cold-status")
    ]
    for (name, prefix, marker) in crossings {
        try refuses(name) { _ = try validateBazelRepair(pilot.moved(prefix, before: marker), cut: cut, complete: false) }
    }
    try refuses("complete requested with repaired status only") {
        _ = try validateBazelRepair(repaired, cut: cut, complete: true)
    }
    let extra = try pilot.replacing("DUAL_CONTROL_COMPLETE ") {
        ["DUAL_REPORT unexpected", "DUAL_REPORT_END unexpected", $0]
    }
    try refuses("extra stock report") { _ = try validateBazelRepair(extra, cut: cut, complete: true) }
}


private func checkPilotGates(_ pilot: PilotTranscript, consoles: [GuestConsole], rejoin: GuestConsole,
                             cut: RecoveryCut) throws {
    let boots = consoles.map(\.boot)
    var rows = consoles.map(\.rows)
    let warm = try pilot.through("DUAL_REPORT_END large-repair-warm")
    let debt = try pilot.through("DUAL_REPORT_END large-debt-status")
    let repaired = try pilot.through("DUAL_REPORT_END large-repaired-status")
    let finalProof = try pilot.through("DUAL_REPORT_END large-repair-final")
    let terminal = try pilot.through("DUAL_CONTROL_COMPLETE boot=\(pilot.boot)")
    let pin = "DUAL_OWNER4_REJOIN slot=5 boot=\(rejoin.boot) pin=\(cut.pins[3])"
    guard let pinIndex = rejoin.rows.firstIndex(of: pin) else {
        throw Failure("missing stock rejoin pin")
    }
    let readyRejoin = Array(rejoin.rows[...pinIndex])
    func relay(_ slot: Int, _ state: String) -> String {
        "DUAL_OWNER4_RELAY slot=\(slot) boot=\(boots[slot - 1]) state=\(state)"
    }

    for slot in [11, 12] {
        rows[slot - 1] = rows[slot - 1].filter {
            !$0.hasPrefix("DUAL_OWNER4_RELAY ") || $0 == relay(slot, "open")
        }
    }
    rows[0] = warm
    var stock = LiveRepairEvidence(cut: cut)
    try refuses("Bazel records in stock mode") {
        _ = try stock.next(rows, boots: boots, priorBoots: cut.boots, stopped: false, rejoinRows: nil, replay: false)
    }
    var pilotGate = LiveRepairEvidence(cut: cut, bazel: true)
    try refuses("Bazel evidence before go") { try pilotGate.checkBeforeGo(rows, boots: boots) }
    var premature = pilotGate
    var prematureRows = rows
    prematureRows[0] = debt
    try refuses("degraded report before owner stop") {
        _ = try premature.next(prematureRows, boots: boots, priorBoots: cut.boots, stopped: false,
                               rejoinRows: nil, replay: false)
    }

    let beforeWitness = try pilotGate.next(rows, boots: boots, priorBoots: cut.boots, stopped: false,
                                          rejoinRows: nil, replay: false)
    try require(beforeWitness == nil, "Bazel warm proof authorized a cut without the held route witness")
    rows[11].append(relay(12, "warm bytes=1048576"))
    guard case .stopOwner4(slot: 12, bytes: 1048576)? =
        try pilotGate.next(rows, boots: boots, priorBoots: cut.boots, stopped: false, rejoinRows: nil, replay: false)
    else { throw Failure("valid pilot did not authorize the original cut") }

    for slot in [11, 12] { rows[slot - 1].append(relay(slot, "closed")) }
    guard case .mark("owner4-routes-closed")? =
        try pilotGate.next(rows, boots: boots, priorBoots: cut.boots, stopped: true, rejoinRows: nil, replay: false)
    else { throw Failure("valid pilot did not release both closed routes") }

    rows[0] = try pilot.through("DUAL_REPORT_END large-repair-degraded")
    let beforeOutage = try pilotGate.next(rows, boots: boots, priorBoots: cut.boots, stopped: true,
                                         rejoinRows: nil, replay: false)
    try require(beforeOutage == nil, "pilot authorized restart without the outage hit and debt status")
    var skippedOutage = pilotGate
    var missingOutageRows = rows
    missingOutageRows[0] = debt.filter { !$0.hasPrefix("DUAL_BAZEL stage=outage ") }
    try refuses("stock debt report without pilot outage hit") {
        _ = try skippedOutage.next(missingOutageRows, boots: boots, priorBoots: cut.boots, stopped: true,
                                   rejoinRows: nil, replay: false)
    }

    rows[0] = debt
    guard case .restartOwner4? =
        try pilotGate.next(rows, boots: boots, priorBoots: cut.boots, stopped: true, rejoinRows: nil, replay: false),
        case .mark("owner4-rejoined")? =
        try pilotGate.next(rows, boots: boots, priorBoots: cut.boots, stopped: true, rejoinRows: readyRejoin, replay: false)
    else { throw Failure("valid pilot did not authorize restart and prove rejoin") }

    for slot in [11, 12] { rows[slot - 1].append(relay(slot, "reopened")) }
    guard case .mark("owner4-routes-ready")? =
        try pilotGate.next(rows, boots: boots, priorBoots: cut.boots, stopped: true, rejoinRows: readyRejoin, replay: false)
    else { throw Failure("valid pilot did not release reopened routes") }
    rows[0] = repaired
    guard case .mark("owner4-repair-complete")? =
        try pilotGate.next(rows, boots: boots, priorBoots: cut.boots, stopped: true, rejoinRows: readyRejoin, replay: false)
    else { throw Failure("valid pilot did not release repaired status") }

    var wrongDirectProof = pilotGate
    var wrongDirectRows = rows
    wrongDirectRows[0] = terminal.map { row in
        guard row.contains(#""op":"prove-pin""#), row.contains(#""via":"owner4""#) else { return row }
        return row.replacingOccurrences(of: cut.pins[3], with: cut.pins[4])
    }
    try require(wrongDirectRows[0] != terminal, "fixture did not mutate the direct owner pin")
    try refuses("valid repaired Bazel hit with wrong direct owner proof") {
        _ = try wrongDirectProof.next(wrongDirectRows, boots: boots, priorBoots: cut.boots, stopped: true,
                                      rejoinRows: readyRejoin, replay: false)
    }

    rows[0] = finalProof
    let beforeRepaired = try pilotGate.next(rows, boots: boots, priorBoots: cut.boots, stopped: true,
                                           rejoinRows: readyRejoin, replay: false)
    try require(beforeRepaired == nil && !pilotGate.readyToStop, "direct proof alone authorized pilot stop")
    var skippedRepaired = pilotGate
    var missingRepairedRows = rows
    missingRepairedRows[0] = terminal.filter { !$0.hasPrefix("DUAL_BAZEL stage=repaired ") }
    try refuses("terminal evidence without repaired Bazel hit") {
        _ = try skippedRepaired.next(missingRepairedRows, boots: boots, priorBoots: cut.boots, stopped: true,
                                     rejoinRows: readyRejoin, replay: false)
    }

    rows[0] = Array(terminal.dropLast())
    let beforeComplete = try pilotGate.next(rows, boots: boots, priorBoots: cut.boots, stopped: true,
                                           rejoinRows: readyRejoin, replay: false)
    try require(beforeComplete == nil && !pilotGate.readyToStop, "repaired hit alone authorized pilot stop")
    rows[0] = terminal
    guard case .mark("stop")? =
        try pilotGate.next(rows, boots: boots, priorBoots: cut.boots, stopped: true, rejoinRows: readyRejoin, replay: false),
        pilotGate.readyToStop
    else { throw Failure("valid pilot did not authorize stop after both terminal gates") }
    try pilotGate.confirmRejoin(rejoin.rows, boots: boots, priorBoots: cut.boots)
}

@main
enum BazelRepairFixture {
    static func main() throws {
        // This helper supplies both the valid stock trace and mutated host
        // rows. Verify the complete stock receipt before using its consoles.
        var stock: (consoles: [GuestConsole], rejoin: GuestConsole, cut: RecoveryCut)?
        try selfTestLiveRepairHostReceipt { host, consoles, rejoin, cut in
            _ = try repairHostReceipt(host, consoles, rejoin, cut)
            stock = (consoles, rejoin, cut)
        }
        guard let (consoles, rejoin, cut) = stock else {
            throw Failure("no verified stock trace for Bazel fixture")
        }
        let pilot = try PilotTranscript(stock: consoles[0], seedObjects: 5)
        try checkPilotParser(pilot, cut: cut)
        try checkPilotGates(pilot, consoles: consoles, rejoin: rejoin, cut: cut)
        for count in [4, 6] {
            let boundary = try PilotTranscript(stock: consoles[0], seedObjects: count)
            try require(try validateBazelRepair(boundary.rows, cut: cut, complete: true) == count,
                        "pilot rejected allowed seed count \(count)")
            try validateRepairReports(boundary.rows, cut: cut, bazel: true)
        }
        print("Bazel live-repair transcript fixture passed")
    }
}
