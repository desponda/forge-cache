import Foundation

/// An independent transcript generator for the fixed original roster. Invoke
/// selfTestLiveRepairEvidence() from a Swift test entry point. The host receipt
/// adapter below takes the offline verifier's decoded-console entry point.
private struct RepairTrial {
    private static let bootstrap = Data(base64Encoded: """
    Zm9yZ2UtY2F0YWxvZy1jb25maWctMkwAWwAAAAAAAAABAAAAAAAAAAkAAAAAAAAAAUsHAAAAAAAAAAJLCAAAAAAAAAADSwGd
    SgEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBnkoCAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAp9KAwMD
    AwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwPC5e7013UI2SBJ53rUor2Y85H2EUx/ZNRd/5y3CHJD2w==
    """, options: .ignoreUnknownCharacters)!
    private static let active = Data(base64Encoded: """
    Zm9yZ2UtY2F0YWxvZy1yb3V0ZXMtdjEAiHiH/g7SHSLQf+QKofiHB173GD7s3PZXGNLDHnKK++sCAQAAAAAAAAAAAABmb3Jn
    ZS1tZW1iZXJzLXYyAAIAAAAAAAAAAaBKoUqiSgEAAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQECAgICAgICAgIC
    AgICAgICAgICAgICAgICAgICAgICAgMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDBAQEBAQEBAQEBAQEBAQEBAQE
    BAQEBAQEBAQEBAQEBAQFBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQYGBgYGBgYGBgYGBgYGBgYGBgYGBgYGBgYG
    BgYGBgYGtzhMNqXnjYgyNGxWScfaHaYxqQRairEpYHPFOJd3QuWkNv9jY47S/6u25wCtbd5tSxeoKIoaThSSm/r4T67Q4g==
    """, options: .ignoreUnknownCharacters)!
    private static let pins = (1...6).map { String(repeating: "0\($0)", count: 32) }

    static func boot(_ slot: Int) -> String {
        String(format: "abcdabcd-abcd-abcd-abcd-%012x", slot)
    }
    let disks = (1...12).map { "20:\(700 + $0)" }
    let boots = (1...12).map(RepairTrial.boot)
    let priorBoot = Self.boot(51)
    let secondBoot = Self.boot(55)

    var cut: RecoveryCut {
        RecoveryCut(disks: disks, boots: [priorBoot], bootstrap: Self.bootstrap, revision: 17,
                    config: Self.active, pins: Self.pins, manifest: Data())
    }

    private func header(_ slot: Int, _ boot: String? = nil) -> [String] {
        let id = boot ?? boots[slot - 1]
        return ["DUAL_BOOT slot=\(slot) phase=live-repair boot=\(id)",
                "DUAL_LARGE_PROFILE slot=\(slot) phase=live-repair boot=\(id) profile=shared-large-append-v1"]
    }

    func relay(_ slot: Int, _ state: String) -> String {
        "DUAL_OWNER4_RELAY slot=\(slot) boot=\(boots[slot - 1]) state=\(state)"
    }

    var initial: [[String]] {
        (1...12).map { slot in
            let boot = boots[slot - 1]
            var rows = header(slot)
            switch slot {
            case 1:
                rows.append("DUAL_BOOTSTRAP sha=\(sha(Self.bootstrap)) data=\(Self.bootstrap.base64EncodedString())")
            case 2...7:
                let owner = slot - 1
                rows.append("OWNER_READY slot=\(owner) phase=reopen boot=\(boot) endpoint=192.0.2.\(4 * owner - 2):\(19100 + owner)")
            case 8...10:
                let voter = slot - 7
                rows += ["VOTER_IDENTITY slot=\(voter) phase=reopen cluster=91 member=\([9, 7, 8][voter - 1])",
                         "VOTER_READY slot=\(voter) phase=reopen boot=\(boot) endpoint=http://198.51.100.\(voter + 1):\(19200 + voter)"]
            default:
                rows += [relay(slot, "open"),
                         "DUAL_ROUTER slot=\(slot) boot=\(boot) sha=\(sha(Self.bootstrap)) parent=1:10 first=2:20 second=3:30 listener=socket:[42]"]
            }
            return rows
        }
    }

    var rejoin: [String] {
        header(5, secondBoot) +
            ["OWNER_READY slot=4 phase=reopen boot=\(secondBoot) endpoint=192.0.2.14:19104",
             "DUAL_OWNER4_REJOIN slot=5 boot=\(secondBoot) pin=\(Self.pins[3])"]
    }
    var rejoinComplete: [String] {
        rejoin + ["OWNER_COMPLETE slot=4 phase=reopen boot=\(secondBoot) status=0", "FORGE_VM_EXIT=0"]
    }

    private func block(_ name: String, _ body: [String]) -> [String] {
        ["DUAL_REPORT \(name)"] + body + ["DUAL_REPORT_END \(name)"]
    }
    private func gate(_ name: String) -> String { #"{"event":"gate","name":"\#(name)"}"# }
    private func status(_ objects: Int, _ repairs: Int) -> [String] {
        [#"{"revision":17,"state":"active","generation":2,"groups":[[19101,19102,19103],[19104,19105,19106]],"destination":null,"weight":null,"worker_revision":null,"acks":2,"objects":\#(objects),"actions":1,"aborts":0,"repairs":\#(repairs)}"#]
    }
    private enum Blob {
        case file, sidecar, repair, action
        var fields: (String, Int, String) {
            switch self {
            case .file: ("file", 16_777_253, "34136de4f8b3514c9b54665d1d2b27202859d66b13b96d9db90e186426a1ecb3")
            case .sidecar: ("sidecar", 97, "0f937a9a7eac7bb4c14fe618262e0dae1ad285ac512ab097fd206cad6270231a")
            case .action: ("action", 89, "4e10cc9b54fad6b29bfb0b83360678707ece8874087bc062b7ea6a2259caa7a0")
            case .repair: ("repair", 16_777_253, "d2c8f26704626120a51e1ed82fbe08a10682198cf2d69412d88e08cde7758afc")
            }
        }
    }
    private func rpc(_ phase: String, _ via: String, _ blob: Blob, op: String = "read") -> String {
        let (key, size, hash) = blob.fields
        let port = op == "prove-pin" ? "null" : via == "a" ? "42000" : via == "b" ? "42001" : "42009"
        let owner = via.hasPrefix("owner") ? Int(via.suffix(1)) : nil
        let pin = owner.map { "\"\(Self.pins[$0 - 1])\"" } ?? "null"
        return #"{"event":"rpc","phase":"\#(phase)","op":"\#(op)","via":"\#(via)","key":"\#(key)","sha256":"\#(hash)","size":\#(size),"pin":\#(pin),"attempt":1,"source_port":\#(port),"result":"verified"}"#
    }
    private func pair(_ phase: String, _ blob: Blob, op: String = "read") -> [String] {
        [rpc(phase, "a", blob, op: op), rpc(phase, "b", blob, op: op)]
    }

    var warm: [String] {
        initial[0] + ["DUAL_COLD revision=17 sha=\(sha(Self.active))",
                      "DUAL_LARGE_CONFIG phase=cold revision=17 data=\(Self.active.base64EncodedString())"] +
            block("large-cold-status", status(4, 0)) +
            block("large-repair-warm", pair("warm", .action, op: "get_action") +
                  (1...3).flatMap { _ in pair("warm", .file) } +
                  pair("warm", .sidecar) + [gate("read-prefixes")])
    }
    var debt: [String] {
        let probes = pair("cut", .file) + pair("degraded", .action, op: "get_action") +
            pair("degraded", .file) + pair("degraded", .sidecar)
        let missing = [rpc("before-write", "owner5", .repair, op: "missing"),
                       rpc("before-write", "owner6", .repair, op: "missing")]
        let wrote = [rpc("degraded", "a", .repair, op: "write"), rpc("after-write", "owner5", .repair),
                     rpc("after-write", "owner6", .repair), rpc("after-write", "b", .repair)]
        return warm + block("large-repair-degraded", probes + missing + wrote + [gate("degraded-ack")]) +
            block("large-debt-status", status(5, 1))
    }
    var repaired: [String] { debt + block("large-repaired-status", status(5, 0)) }
    var final: [String] {
        let owner = [rpc("repaired", "owner4", .repair, op: "prove-pin")] +
            [Blob.file, .sidecar, .repair].map { rpc("repaired", "owner4", $0) }
        let routed = pair("repaired", .action, op: "get_action") +
            pair("repaired", .file) + pair("repaired", .sidecar) + [rpc("repaired", "a", .repair)]
        return repaired + block("large-repair-final", owner + routed + [gate("verified")]) +
            ["DUAL_LARGE_SPOOL slot=1 boot=\(boots[0]) path=/data/copy-spool empty=1",
             "DUAL_CONTROL_COMPLETE boot=\(boots[0])"]
    }

    func complete(_ rows: [[String]]) -> [[String]] {
        rows.enumerated().map { index, old in
            if index == 4 { return old }
            let boot = boots[index]
            var result = old
            switch index {
            case 1...6: result.append("OWNER_COMPLETE slot=\(index) phase=reopen boot=\(boot) status=0")
            case 7...9: result.append("VOTER_COMPLETE slot=\(index - 6) phase=reopen boot=\(boot) status=143")
            case 10...11:
                result += ["DUAL_LARGE_SPOOL slot=\(index + 1) boot=\(boot) path=/data/router-spool empty=1",
                           "DUAL_ROUTER_COMPLETE slot=\(index + 1) boot=\(boot)"]
            default: break
            }
            return result + ["FORGE_VM_EXIT=0"]
        }
    }
}

private func rejectsRepair(_ description: String, _ check: () throws -> Void) throws {
    do { try check() } catch { return }
    throw Failure("accepted invalid live-repair fixture: \(description)")
}

func selfTestLiveRepairEvidence() throws {
    let t = RepairTrial()
    var rows = t.initial
    var evidence = Evidence(phase: "live-repair", expectedBootstrap: sha(t.cut.bootstrap),
                            large: true, previousBoots: t.cut.boots, liveLoss: t.cut)

    var archived = Evidence(phase: "live-loss", expectedBootstrap: sha(t.cut.bootstrap),
                            large: true, previousBoots: t.cut.boots, liveLoss: t.cut)
    let archivedRows = rows.map { console in
        console.map { $0.replacingOccurrences(of: "phase=live-repair", with: "phase=live-loss") }
    }
    try rejectsRepair("archived phase using a second console") {
        _ = try archived.next(archivedRows, rejoin: t.rejoin)
    }
    guard case .mark("peers-ready")? = try archived.next(archivedRows) else {
        throw Failure("ordinary archived readiness refused")
    }
    var bootReplay = evidence
    var replayed = rows
    replayed[4] = replayed[4].map { $0.replacingOccurrences(of: t.boots[4], with: t.priorBoot) }
    try rejectsRepair("replayed retained owner boot") {
        _ = try bootReplay.next(replayed)
    }

    guard case .mark("peers-ready")? = try evidence.next(rows),
          case .bootstrap(_, let bytes)? = try evidence.next(rows), bytes == t.cut.bootstrap,
          case .mark("go")? = try evidence.next(rows) else { throw Failure("live-repair fixture did not start") }
    rows[0] = t.warm
    var crossed = evidence
    var foreignReport = rows
    foreignReport[0].append("DUAL_REPORT large-live-held")
    try rejectsRepair("live-loss report in live-repair") { _ = try crossed.next(foreignReport) }
    try require(try evidence.next(rows) == nil, "cut released without router payload")
    rows[11].append(t.relay(12, "warm bytes=1048576"))
    guard case .stopOwner4(slot: 12, bytes: 1048576)? = try evidence.next(rows) else {
        throw Failure("live-repair fixture did not accept router B as the witness")
    }

    var beforeStop = evidence
    var closed = rows
    for slot in [11, 12] { closed[slot - 1].append(t.relay(slot, "closed")) }
    try rejectsRepair("closed relay before confirmed original stop") {
        _ = try beforeStop.next(closed)
    }
    try evidence.owner4StopConfirmed()
    var lostWarm = evidence
    var shortened = closed
    shortened[0].remove(at: shortened[0].count - 2)
    try rejectsRepair("lost previously observed controller row") { _ = try lostWarm.next(shortened) }

    guard case .mark("owner4-routes-closed")? = try evidence.next(closed) else {
        throw Failure("live-repair fixture did not release closed routes")
    }
    rows = closed
    var early = evidence
    try rejectsRepair("second console before restart") {
        _ = try early.next(rows, rejoin: t.rejoin)
    }

    rows[0] = t.debt
    guard case .restartOwner4? = try evidence.next(rows) else { throw Failure("missing restart action") }
    try require(try evidence.next(rows) == nil, "restart issued a second time")

    let mutations: [(String, [String])] = [
        ("missing strict readiness", t.rejoin.enumerated().filter { $0.offset != 2 }.map(\.element)),
        ("replayed rejoin claim", t.rejoin + [t.rejoin[3]]),
        ("duplicate rejoin slot boot row", t.rejoin + [t.rejoin[0]]),
        ("changed slot", [t.rejoin[0].replacingOccurrences(of: "slot=5", with: "slot=6")] + t.rejoin.dropFirst()),
        ("wrong phase", t.rejoin.map { $0.replacingOccurrences(of: "phase=reopen", with: "phase=fresh") }),
        ("wrong pin", Array(t.rejoin.dropLast()) + ["DUAL_OWNER4_REJOIN slot=5 boot=\(t.secondBoot) pin=\(String(repeating: "f", count: 64))"]),
        ("original owner boot reused", t.rejoin.map { $0.replacingOccurrences(of: t.secondBoot, with: t.boots[4]) }),
        ("other current guest boot reused", t.rejoin.map { $0.replacingOccurrences(of: t.secondBoot, with: t.boots[8]) }),
        ("retained phase boot reused", t.rejoin.map { $0.replacingOccurrences(of: t.secondBoot, with: t.priorBoot) }),
        ("pin before readiness", [t.rejoin[0], t.rejoin[1], t.rejoin[3], t.rejoin[2]])
    ]
    for (name, mutation) in mutations {
        var probe = evidence
        try rejectsRepair(name) { _ = try probe.next(rows, rejoin: mutation) }
    }

    try require(try evidence.next(rows, rejoin: Array(t.rejoin.dropLast())) == nil,
                "rejoin released without original pin")
    guard case .mark("owner4-rejoined")? = try evidence.next(rows, rejoin: t.rejoin),
          evidence.owner4RejoinBoot == t.secondBoot, evidence.boots[4] == t.boots[4] else {
        throw Failure("missing distinct live-repair boot")
    }
    var rewound = evidence
    try rejectsRepair("lost second-console prefix") {
        _ = try rewound.next(rows, rejoin: Array(t.rejoin.dropLast()))
    }

    rows[10].append(t.relay(11, "reopened"))
    try require(try evidence.next(rows, rejoin: t.rejoin) == nil,
                "routes released with one reopen witness")
    rows[11].append(t.relay(12, "reopened"))
    guard case .mark("owner4-routes-ready")? = try evidence.next(rows, rejoin: t.rejoin) else {
        throw Failure("missing route release")
    }
    rows[0] = t.repaired
    guard case .mark("owner4-repair-complete")? = try evidence.next(rows, rejoin: t.rejoin) else {
        throw Failure("missing repair release")
    }
    rows[0] = t.final
    guard case .mark("stop")? = try evidence.next(rows, rejoin: t.rejoin) else {
        throw Failure("missing stop release")
    }
    let completed = t.complete(rows)
    try evidence.confirmLargeGuests(completed, rejoin: t.rejoinComplete)
    try rejectsRepair("missing clean rejoin terminal") {
        try evidence.confirmLargeGuests(completed, rejoin: t.rejoin)
    }
    var twoClean = completed
    twoClean[4] += ["OWNER_COMPLETE slot=4 phase=reopen boot=\(t.boots[4]) status=0", "FORGE_VM_EXIT=0"]
    try rejectsRepair("first owner console falsely finished cleanly") {
        try evidence.confirmLargeGuests(twoClean, rejoin: t.rejoinComplete)
    }
}

/// Bridge the existing on-disk verifier at its host-receipt boundary. The
/// callback gets host rows, the original 12 consoles, the separate rejoin
/// console and the retained prior cut. It must validate the whole host receipt.
func selfTestLiveRepairHostReceipt(
    _ verify: ([String], [GuestConsole], GuestConsole, RecoveryCut) throws -> Void
) throws {
    let t = RepairTrial()
    var beforeStop = t.initial
    beforeStop[0] = t.final
    for slot in [11, 12] {
        beforeStop[slot - 1] += [t.relay(slot, "warm bytes=1048576"),
                                  t.relay(slot, "closed"), t.relay(slot, "reopened")]
    }
    func console(_ rows: [String], boot: String) -> GuestConsole {
        GuestConsole(rows: rows, boot: boot, digest: sha(Data((rows.joined(separator: "\n") + "\n").utf8)))
    }
    let originals = zip(t.complete(beforeStop), t.boots).map { console($0.0, boot: $0.1) }
    let replacement = console(t.rejoinComplete, boot: t.secondBoot)
    let disk = t.disks[4]
    let cut = "HOST_OWNER4_CUT_REQUEST slot=5 boot=\(t.boots[4]) disk=\(disk) warm_slot=11 warm_bytes=1048576"
    let stopped = "HOST_OWNER4_STOP slot=5 boot=\(t.boots[4]) disk=\(disk)"
    let restart = "HOST_OWNER4_RESTART slot=5 boot=\(t.boots[4]) disk=\(disk)"
    let rejoined = "HOST_OWNER4_REJOINED slot=5 boot=\(t.secondBoot) disk=\(disk)"
    let receipt = "HOST_REJOIN_CONSOLE slot=5 boot=\(t.secondBoot) sha=\(replacement.digest)"
    let records = ["HOST_PHASE phase=live-repair"] +
        t.disks.enumerated().map { "HOST_DISK slot=\($0.offset + 1) id=\($0.element)" } +
        ["HOST_MARK name=peers-ready", "HOST_MARK name=bootstrap-ready", "HOST_MARK name=go",
         cut, stopped, "HOST_MARK name=owner4-cut", "HOST_MARK name=owner4-routes-closed",
         "HOST_DEGRADED slot=5 boot=\(t.boots[4]) disk=\(disk)",
         restart, rejoined, "HOST_MARK name=owner4-rejoined", "HOST_MARK name=owner4-routes-ready",
         "HOST_MARK name=owner4-repair-complete", "HOST_MARK name=stop"] +
        originals.enumerated().map { $0.element.receipt(slot: $0.offset + 1) } + [receipt] +
        (1...4).map { "HOST_LAN slot=\($0) sent=120 drops=0 retries=0 isolated=\($0 == 2 ? 3 : 0)" } +
        ["HOST_COMPLETE phase=live-repair"]
    func stamped(_ rows: [String]) -> [String] {
        rows.enumerated().map { "\($0.element) ms=\($0.offset * 100)" }
    }
    try verify(stamped(records), originals, replacement, t.cut)

    let mutations: [(String, String, [String])] = [
        ("dropped original stop", stopped, []),
        ("duplicate restart slot", restart, [restart, restart]),
        ("second console replay", receipt, [receipt, receipt]),
        ("replayed original as second console", receipt,
         ["HOST_REJOIN_CONSOLE slot=5 boot=\(t.boots[4]) sha=\(originals[4].digest)"]),
        ("restart with changed inode", restart, [restart.replacingOccurrences(of: "disk=\(disk)", with: "disk=20:999")]),
        ("rejoin with changed device", rejoined, [rejoined.replacingOccurrences(of: "disk=\(disk)", with: "disk=21:705")]),
        ("mismatched original boot in restart", restart,
         [restart.replacingOccurrences(of: t.boots[4], with: t.boots[5])]),
        ("mismatched new boot in rejoin", rejoined, [rejoined.replacingOccurrences(of: t.secondBoot, with: t.priorBoot)]),
        ("rejoin console hash from original", receipt,
         [receipt.replacingOccurrences(of: replacement.digest, with: originals[4].digest)]),
        ("cross-phase host marker", "HOST_MARK name=owner4-routes-ready", ["HOST_MARK name=candidate-ready"])
    ]
    for (name, original, changes) in mutations {
        let altered = records.flatMap { $0 == original ? changes : [$0] }
        try require(altered != records, "mutation did not alter host fixture: \(name)")
        try rejectsRepair(name) { try verify(stamped(altered), originals, replacement, t.cut) }
    }
    let substituted = records.map {
        $0.replacingOccurrences(of: "disk=\(disk)", with: "disk=20:999")
          .replacingOccurrences(of: "HOST_DISK slot=5 id=\(disk)", with: "HOST_DISK slot=5 id=20:999")
    }
    try rejectsRepair("internally consistent disk substitution against prior cut") {
        try verify(stamped(substituted), originals, replacement, t.cut)
    }
    var reordered = records
    guard let first = reordered.firstIndex(of: restart), let second = reordered.firstIndex(of: rejoined)
    else { throw Failure("missing host chronology fixture rows") }
    reordered.swapAt(first, second)
    try rejectsRepair("rejoin observed before restart") {
        try verify(stamped(reordered), originals, replacement, t.cut)
    }
}
