// Run from the clone root. Compile only the verifier and its shared helpers.
// host=test/guest/quorum-growth/vm/dual/host
// scratch=$(mktemp -d)
// xcrun swiftc -j1 -warnings-as-errors -target arm64-apple-macos14.0 \
//   -module-cache-path "$scratch/cache" "$host/Evidence.swift" \
//   "$host/LargeProbes.swift" "$host/tests/LargeProbeFixture.swift" -o "$scratch/large-probes"
// "$scratch/large-probes"

import Foundation

private enum Corpus: String {
    case file, sidecar, late, stationary, action

    var digest: (String, Int) {
        switch self {
        case .file:
            ("34136de4f8b3514c9b54665d1d2b27202859d66b13b96d9db90e186426a1ecb3", 16_777_253)
        case .sidecar:
            ("0f937a9a7eac7bb4c14fe618262e0dae1ad285ac512ab097fd206cad6270231a", 97)
        case .late:
            ("88130920949b4a7bb1ce5a6936a6a92c552f9d24b7269c3a487ee333f0266a37", 16_777_275)
        case .stationary:
            ("40f6d7467fe89ea08ae1898e5b421d05a67669d40a5b322a9cc769aff4809e5e", 101)
        case .action:
            ("4e10cc9b54fad6b29bfb0b83360678707ece8874087bc062b7ea6a2259caa7a0", 89)
        }
    }
}

private struct ProbeFixture {
    static let pins = (1...6).map { String(repeating: String($0), count: 64) }
    let verb: String
    var rows: [String] = []

    mutating func append(_ op: String, _ key: Corpus, router: String) {
        rows.append(row(op, key, router, pin: nil))
    }

    mutating func append(_ op: String, _ key: Corpus, owners: ClosedRange<Int>) {
        for slot in owners {
            rows.append(row(op, key, "owner\(slot)", pin: Self.pins[slot - 1]))
        }
    }

    private func row(_ op: String, _ key: Corpus, _ via: String, pin: String?) -> String {
        let (hash, size) = key.digest
        let pinToken = pin.map { "\"\($0)\"" } ?? "null"
        let code = op == "missing" ? 5 : 0
        return #"{"key":"\#(key.rawValue)","pin":\#(pinToken),"code":\#(code),"via":"\#(via)","verb":"\#(verb)","op":"\#(op)","size":\#(size),"sha256":"\#(hash)"}"#
    }

    static func seed() -> Self {
        var result = Self(verb: "large-seed")
        result.append("write", .file, router: "a")
        result.append("write", .sidecar, router: "a")
        result.append("put_action", .action, router: "a")
        result.append("get_action", .action, router: "b")
        return result
    }

    static func pending() -> Self {
        var result = Self(verb: "large-pending")
        result.append("get_action", .action, router: "b")
        result.append("read", .file, router: "a")
        result.append("missing", .file, owners: 4...6)
        result.append("write", .late, router: "a")
        result.append("write", .stationary, router: "b")
        result.append("read", .late, owners: 1...6)
        return result
    }

    static func settled(_ verb: String) -> Self {
        var result = Self(verb: verb)
        let moving: [Corpus] = [.file, .sidecar, .late]
        for via in ["a", "b"] {
            result.append("get_action", .action, router: via)
            for key in moving + [.stationary] {
                result.append("read", key, router: via)
            }
        }
        for key in moving {
            result.append("read", key, owners: 4...6)
        }
        result.append("read", .stationary, owners: 1...3)
        return result
    }

    func reject(_ label: String, change: (inout [String]) -> Void) throws {
        var altered = rows
        change(&altered)
        guard altered != rows else { throw Failure("fixture did not change evidence for \(label)") }
        do {
            try validateLargeProbes(altered, verb: verb, pins: Self.pins)
        } catch is Failure {
            return
        }
        throw Failure("accepted \(label)")
    }
}

@main
private enum LargeProbeTests {
    static func main() throws {
        let pending = ProbeFixture.pending()
        let cold = ProbeFixture.settled("large-cold")
        for fixture in [.seed(), pending, .settled("large-active"), cold] {
            try validateLargeProbes(fixture.rows, verb: fixture.verb, pins: ProbeFixture.pins)
        }

        try cold.reject("cold owner4 with owner5's exact pin") {
            $0[10] = $0[10].replacingOccurrences(of: ProbeFixture.pins[3], with: ProbeFixture.pins[4])
        }
        try cold.reject("repeated prefix at full row count") {
            $0 = Array($0.prefix(11)) + Array($0.prefix(11))
        }
        try cold.reject("short file") {
            $0[1] = $0[1].replacingOccurrences(of: "\"size\":16777253", with: "\"size\":16777252")
        }
        try cold.reject("stale file digest with unchanged size and route") {
            $0[1] = $0[1].replacingOccurrences(of: Corpus.file.digest.0, with: Corpus.late.digest.0)
        }
        try cold.reject("reordered reads") { $0.swapAt(10, 11) }
        try cold.reject("omitted router read") { $0.remove(at: 6) }
        try cold.reject("wrong action key with unchanged size and route") {
            $0[5] = $0[5].replacingOccurrences(of: Corpus.action.digest.0, with: Corpus.sidecar.digest.0)
        }
        for invalid in ["false", "\"0\"", "0.0", "0e0"] {
            try cold.reject("invalid code token \(invalid)") {
                $0[0] = $0[0].replacingOccurrences(of: "\"code\":0", with: "\"code\":\(invalid)")
            }
        }
        try cold.reject("string size") {
            $0[0] = $0[0].replacingOccurrences(of: "\"size\":89", with: "\"size\":\"89\"")
        }
        try pending.reject("success code in a pending absence receipt") {
            $0[2] = $0[2].replacingOccurrences(of: "\"code\":5", with: "\"code\":0")
        }
        print("large probe fixtures passed")
    }
}
