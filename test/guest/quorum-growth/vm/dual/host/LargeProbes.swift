// Each row is a compact JSON object of unescaped ASCII strings, decimal
// integers and null. Compare exact tokens to reject duplicate fields and
// ambiguous number spellings without Foundation's value coercions.
private func largeProbeFields(_ line: String) -> [String: Substring]? {
    guard line.utf8.count <= 512, line.first == "{", line.last == "}" else { return nil }
    let pairs = line.dropFirst().dropLast().split(separator: ",", omittingEmptySubsequences: false)
    guard pairs.count == 8 else { return nil }
    var fields: [String: Substring] = [:]
    for pair in pairs {
        let components = pair.split(separator: ":", omittingEmptySubsequences: false)
        guard components.count == 2, let name = components.first,
              fields.updateValue(components[1], forKey: String(name)) == nil else { return nil }
    }
    return fields
}

private enum LargeProbeKey: String {
    case file, sidecar, late, stationary, action

    // Fixed independently of guest output. The four CAS digests agree with
    // tests/quorum_large_growth/evidence.rs.
    var identity: (hash: String, size: Int) {
        switch self {
        case .file:
            return ("34136de4f8b3514c9b54665d1d2b27202859d66b13b96d9db90e186426a1ecb3", 16_777_253)
        case .sidecar:
            return ("0f937a9a7eac7bb4c14fe618262e0dae1ad285ac512ab097fd206cad6270231a", 97)
        case .late:
            return ("88130920949b4a7bb1ce5a6936a6a92c552f9d24b7269c3a487ee333f0266a37", 16_777_275)
        case .stationary:
            return ("40f6d7467fe89ea08ae1898e5b421d05a67669d40a5b322a9cc769aff4809e5e", 101)
        case .action:
            return ("4e10cc9b54fad6b29bfb0b83360678707ece8874087bc062b7ea6a2259caa7a0", 89)
        }
    }
}

private typealias LargeProbe = (op: String, via: String, key: LargeProbeKey)

private func directLargeProbes(_ op: String, _ key: LargeProbeKey, _ owners: ClosedRange<Int>) -> [LargeProbe] {
    owners.map { (op, "owner\($0)", key) }
}

private func largeProbePlan(_ verb: String) throws -> [LargeProbe] {
    switch verb {
    case "large-seed":
        return [("write", "a", .file), ("write", "a", .sidecar),
                ("put_action", "a", .action), ("get_action", "b", .action)]
    case "large-pending":
        return [("get_action", "b", .action), ("read", "a", .file)]
            + directLargeProbes("missing", .file, 4...6)
            + [("write", "a", .late), ("write", "b", .stationary)]
            + directLargeProbes("read", .late, 1...6)
    case "large-active", "large-cold":
        var plan: [LargeProbe] = []
        for router in ["a", "b"] {
            plan.append(("get_action", router, .action))
            for key in [LargeProbeKey.file, .sidecar, .late, .stationary] {
                plan.append(("read", router, key))
            }
        }
        for key in [LargeProbeKey.file, .sidecar, .late] {
            plan += directLargeProbes("read", key, 4...6)
        }
        return plan + directLargeProbes("read", .stationary, 1...3)
    default:
        throw Failure("unknown large probe verb")
    }
}

func validateLargeProbes(_ lines: [String], verb: String, pins: [String]) throws {
    let plan = try largeProbePlan(verb)
    try require(pins.count == 6 && pins.allSatisfy { hex($0, count: 64) } && Set(pins).count == 6,
                "invalid large probe owner roster")
    try require(lines.count == plan.count, "wrong \(verb) probe count")
    for (index, pair) in zip(lines, plan).enumerated() {
        let (line, probe) = pair
        let quoted = { (value: String) in "\"\(value)\"" }
        let pin: String
        if let slot = Int(probe.via.dropFirst(5)) {
            pin = quoted(pins[slot - 1])
        } else {
            pin = "null"
        }
        let (hash, size) = probe.key.identity
        let expected: [String: String] = [
            "\"verb\"": quoted(verb), "\"op\"": quoted(probe.op),
            "\"via\"": quoted(probe.via), "\"key\"": quoted(probe.key.rawValue),
            "\"sha256\"": quoted(hash), "\"size\"": String(size), "\"pin\"": pin,
            "\"code\"": probe.op == "missing" ? "5" : "0"
        ]
        guard let fields = largeProbeFields(line), expected.allSatisfy({ fields[$0.key] == Substring($0.value) }) else {
            throw Failure("invalid \(verb) probe \(index + 1) (\(probe.op) \(probe.via) \(probe.key.rawValue))")
        }
    }
}
