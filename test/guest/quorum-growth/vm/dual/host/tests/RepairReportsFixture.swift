import Foundation

// Independently encoded CONFIG vectors from LargeConfigFixture.
private let bootstrap = Data(base64Encoded: """
Zm9yZ2UtY2F0YWxvZy1jb25maWctMkwAWwAAAAAAAAABAAAAAAAAAAkAAAAAAAAAAUsHAAAAAAAAAAJLCAAAAAAAAAADSwGd
SgEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBnkoCAgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAp9KAwMD
AwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwPC5e7013UI2SBJ53rUor2Y85H2EUx/ZNRd/5y3CHJD2w==
""", options: .ignoreUnknownCharacters)!
private let active = Data(base64Encoded: """
Zm9yZ2UtY2F0YWxvZy1yb3V0ZXMtdjEAiHiH/g7SHSLQf+QKofiHB173GD7s3PZXGNLDHnKK++sCAQAAAAAAAAAAAABmb3Jn
ZS1tZW1iZXJzLXYyAAIAAAAAAAAAAaBKoUqiSgEAAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQECAgICAgICAgIC
AgICAgICAgICAgICAgICAgICAgICAgMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDBAQEBAQEBAQEBAQEBAQEBAQE
BAQEBAQEBAQEBAQEBAQFBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQYGBgYGBgYGBgYGBgYGBgYGBgYGBgYGBgYG
BgYGBgYGtzhMNqXnjYgyNGxWScfaHaYxqQRairEpYHPFOJd3QuWkNv9jY47S/6u25wCtbd5tSxeoKIoaThSSm/r4T67Q4g==
""", options: .ignoreUnknownCharacters)!

// Fixed digests of the wire vectors, computed independently of the host helpers.
private let bootstrapSHA = "887887fe0ed21d22d07fe40aa1f887075ef7183eecdcf65718d2c31e728afbeb"
private let activeSHA = "5999c5250908ca058fef1191f752795a7151c69a3a7795ae39a7de97336caf28"

private let file = "34136de4f8b3514c9b54665d1d2b27202859d66b13b96d9db90e186426a1ecb3"
private let sidecar = "0f937a9a7eac7bb4c14fe618262e0dae1ad285ac512ab097fd206cad6270231a"
private let action = "4e10cc9b54fad6b29bfb0b83360678707ece8874087bc062b7ea6a2259caa7a0"
private let repair = "d2c8f26704626120a51e1ed82fbe08a10682198cf2d69412d88e08cde7758afc"
private let originalPins = (1...6).map { String(repeating: "0\($0)", count: 32) }
private let boot = "12345678-1234-1234-0003-000000000001"
private let cut = RecoveryCut(disks: [], boots: [], bootstrap: bootstrap, revision: 17,
                              config: active, pins: originalPins, manifest: Data())

private func rpc(_ phase: String, _ via: String, _ key: String, _ op: String = "read",
                 port: String? = nil, attempt: Int = 1, result: String = "verified") -> String {
    let (digest, size): (String, Int)
    switch key {
    case "file": (digest, size) = (file, 16_777_253)
    case "sidecar": (digest, size) = (sidecar, 97)
    case "repair": (digest, size) = (repair, 16_777_253)
    case "action": (digest, size) = (action, 89)
    default: preconditionFailure("unexpected fixture RPC key")
    }
    let pin = via.last.flatMap { Int(String($0)) }.map { "\"\(originalPins[$0 - 1])\"" } ?? "null"
    let source = port ?? (via == "a" ? "42000" : via == "b" ? "42001" : "42009")
    return #"{"event":"rpc","phase":"\#(phase)","op":"\#(op)","via":"\#(via)","key":"\#(key)","sha256":"\#(digest)","size":\#(size),"pin":\#(pin),"attempt":\#(attempt),"source_port":\#(source),"result":"\#(result)"}"#
}

private func block(_ name: String, _ body: [String]) -> [String] {
    ["DUAL_REPORT \(name)"] + body + ["DUAL_REPORT_END \(name)"]
}

private func status(_ objects: Int, _ debt: Int) -> [String] {
    [#"{"aborts":0,"acks":2,"actions":1,"destination":null,"generation":2,"groups":[[19101,19102,19103],[19104,19105,19106]],"objects":\#(objects),"repairs":\#(debt),"revision":17,"state":"active","weight":null,"worker_revision":null}"#]
}

enum RepairReportTests {
    static func run() throws {
        let initial = [
            "DUAL_BOOT slot=1 phase=live-repair boot=\(boot)",
            "DUAL_LARGE_PROFILE slot=1 phase=live-repair boot=\(boot) profile=shared-large-append-v1",
            "DUAL_BOOTSTRAP sha=\(bootstrapSHA) data=\(bootstrap.base64EncodedString())",
            "DUAL_COLD revision=17 sha=\(activeSHA)",
            "DUAL_LARGE_CONFIG phase=cold revision=17 data=\(active.base64EncodedString())"
        ] + block("large-cold-status", status(4, 0))
        let warmAction = rpc("warm", "b", "action", "get_action")
        let degradedAction = rpc("degraded", "a", "action", "get_action")
        let repairedAction = rpc("repaired", "b", "action", "get_action")
        let warm = initial + block("large-repair-warm", [
            warmAction, rpc("warm", "a", "action", "get_action"),
            rpc("warm", "b", "file"), rpc("warm", "a", "file"),
            rpc("warm", "a", "file"), rpc("warm", "b", "file"),
            rpc("warm", "b", "file"), rpc("warm", "a", "file"),
            rpc("warm", "a", "sidecar"), rpc("warm", "b", "sidecar"),
            #"{"event":"gate","name":"read-prefixes"}"#
        ])
        let debt = warm + block("large-repair-degraded", [
            rpc("cut", "a", "file"), rpc("cut", "b", "file"),
            degradedAction, rpc("degraded", "b", "action", "get_action"),
            rpc("degraded", "b", "file"), rpc("degraded", "a", "file"),
            rpc("degraded", "a", "sidecar"), rpc("degraded", "b", "sidecar"),
            rpc("before-write", "owner6", "repair", "missing"), rpc("before-write", "owner5", "repair", "missing"),
            rpc("degraded", "a", "repair", "write"),
            rpc("after-write", "owner5", "repair", port: "null", result: "transport"),
            rpc("after-write", "b", "repair"), rpc("after-write", "owner6", "repair"),
            rpc("after-write", "owner5", "repair", attempt: 2),
            #"{"event":"gate","name":"degraded-ack"}"#
        ]) + block("large-debt-status", status(5, 1))
        let complete = debt + block("large-repaired-status", status(5, 0))
        let all = complete + block("large-repair-final", [
            rpc("repaired", "owner4", "repair", "prove-pin", port: "null"),
            rpc("repaired", "owner4", "file"), rpc("repaired", "owner4", "sidecar"),
            rpc("repaired", "owner4", "repair"),
            repairedAction, rpc("repaired", "a", "action", "get_action"),
            rpc("repaired", "b", "file"), rpc("repaired", "a", "file"),
            rpc("repaired", "a", "sidecar"), rpc("repaired", "b", "sidecar"),
            rpc("repaired", "a", "repair"), #"{"event":"gate","name":"verified"}"#
        ]) + ["DUAL_LARGE_SPOOL slot=1 boot=\(boot) path=/data/copy-spool empty=1",
              "DUAL_CONTROL_COMPLETE boot=\(boot)"]
        try validateRepairWarm(warm, cut: cut)
        try validateRepairDebt(debt, cut: cut)
        try validateRepairComplete(complete, cut: cut)
        try validateRepairReports(all, cut: cut)

        for (row, phase) in [(warmAction, "warm"), (degradedAction, "degraded"), (repairedAction, "repaired")] {
            let missing = all.filter { $0 != row }
            try refuses(phase) { try validateRepairReports(missing, cut: cut) }
            let duplicate = all.flatMap { $0 == row ? [$0, $0] : [$0] }
            try refuses(phase) { try validateRepairReports(duplicate, cut: cut) }
        }
        for (actionRow, displaced, phase) in [
            (warmAction, rpc("warm", "b", "file"), "warm"),
            (degradedAction, rpc("cut", "a", "file"), "cut"),
            (repairedAction, rpc("repaired", "owner4", "repair"), "repaired")
        ] {
            var reordered = all
            guard let first = reordered.firstIndex(of: actionRow), let second = reordered.firstIndex(of: displaced) else {
                throw Failure("missing action fixture crossing")
            }
            reordered.swapAt(first, second)
            try refuses(phase) { try validateRepairReports(reordered, cut: cut) }
        }

        let firstDirect = rpc("after-write", "owner5", "repair", port: "null", result: "transport")
        let retriedDirect = rpc("after-write", "owner5", "repair", attempt: 2)
        let silentRetry = all.filter { $0 != firstDirect }
        let firstAttempt = rpc("after-write", "owner5", "repair")
        try validateRepairReports(silentRetry.map { $0 == retriedDirect ? firstAttempt : $0 }, cut: cut)
        try refuses("attempt") { try validateRepairReports(silentRetry, cut: cut) }
        try refuses("unexpected after-write") {
            try validateRepairReports(all.filter { $0 != retriedDirect }, cut: cut)
        }

        let ownerFile = rpc("repaired", "owner4", "file")
        let mutations = [
            (status(5, 1)[0], status(5, 0)[0], "accounting"),
            (status(5, 1)[0], status(5, 2)[0], "accounting"),
            (status(5, 0)[0], status(5, 1)[0], "accounting"),
            (status(5, 0)[0], status(5, 0)[0].replacingOccurrences(of: "17", with: "18"), "accounting"),
            (initial[2], initial[2] + "x", "bootstrap"),
            (rpc("cut", "b", "file"), rpc("cut", "b", "file", port: "42002"), "held session"),
            (rpc("cut", "b", "file"), rpc("cut", "b", "file", port: "null"), "invalid live-repair source port"),
            (ownerFile, rpc("repaired", "owner4", "file", port: "0"), "invalid live-repair source port"),
            (ownerFile, rpc("repaired", "owner4", "file", port: "65536"), "invalid live-repair source port"),
            (ownerFile, rpc("repaired", "owner4", "file", port: #""42009""#), "invalid live-repair source port"),
            (warmAction, warmAction.replacingOccurrences(of: action, with: file), "identity"),
            (degradedAction, degradedAction.replacingOccurrences(of: #""size":89"#, with: #""size":88"#), "identity"),
            (repairedAction, rpc("repaired", "b", "action"), "identity"),
            (repairedAction, rpc("repaired", "b", "action", "get_action", attempt: 2), "attempt"),
            (degradedAction, rpc("degraded", "a", "action", "get_action", result: "transport"), "forbidden"),
            (repairedAction, rpc("repaired", "b", "action", "get_action", port: "42002"), "held session"),
            (repairedAction, rpc("repaired", "b", "action", "get_action", result: "missing"), "unverified"),
            (ownerFile, ownerFile.replacingOccurrences(of: file, with: repair), "identity"),
            (ownerFile, ownerFile.replacingOccurrences(of: "16777253", with: "16777252"), "identity"),
            (rpc("cut", "b", "file"), rpc("cut", "b", "file", result: "transport"), "forbidden"),
            (rpc("degraded", "a", "repair", "write"), rpc("degraded", "a", "repair", "write", result: "transport"), "forbidden"),
            (retriedDirect, firstAttempt, "attempt"),
            (retriedDirect, rpc("after-write", "owner5", "repair", attempt: 2, result: "transport"), "forbidden"),
            (rpc("repaired", "owner4", "repair", "prove-pin", port: "null"),
             rpc("repaired", "owner4", "repair", "prove-pin", port: "null")
                .replacingOccurrences(of: originalPins[3], with: originalPins[4]), "identity"),
            (rpc("repaired", "a", "repair"), rpc("repaired", "a", "repair").dropLast() + #","size":16777253}"#, "duplicate"),
            (rpc("repaired", "a", "repair"), #"{"event":"gate","name":"verified"}"#, "unexpected"),
            (all[all.count - 2], all[all.count - 2].replacingOccurrences(of: "empty=1", with: "empty=0"), "terminal")
        ]
        for (old, replacement, reason) in mutations {
            var changed = all
            guard let index = changed.firstIndex(of: old) else { throw Failure("missing mutation input") }
            changed[index] = replacement
            try refuses(reason) { try validateRepairReports(changed, cut: cut) }
        }
        try refuses("controller reports") { try validateRepairDebt(warm, cut: cut) }
        try refuses("controller reports") { try validateRepairReports(Array(all.dropLast()), cut: cut) }
        print("repair reports fixture passed")
    }

    private static func refuses(_ reason: String, _ run: () throws -> Void) throws {
        do { try run() }
        catch {
            try require(String(describing: error).contains(reason), "expected \(reason), got \(error)")
            return
        }
        throw Failure("accepted invalid repair evidence: \(reason)")
    }
}
