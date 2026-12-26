import Foundation
import CryptoKit

struct Failure: Error, CustomStringConvertible {
    let description: String
    init(_ description: String) { self.description = description }
}

func require(_ value: Bool, _ message: String) throws {
    if !value { throw Failure(message) }
}

let slots = 12
let consoleLimit = 1 << 20
let endpoint = "127.0.0.1:19000"
let roster = (1...6).map { "192.0.2.\(4 * $0 - 2):\(19100 + $0)" } +
             (1...3).map { "http://198.51.100.\($0 + 1):\(19200 + $0)" }

func sha(_ data: Data) -> String { SHA256.hash(data: data).map { String(format: "%02x", $0) }.joined() }
func hex(_ value: String, count: Int) -> Bool {
    value.utf8.count == count && value.utf8.allSatisfy { (48...57).contains($0) || (97...102).contains($0) }
}
func bootID(_ value: String) -> Bool {
    UUID(uuidString: value)?.uuidString.lowercased() == value &&
    value != "00000000-0000-0000-0000-000000000000"
}
func words(_ line: String) throws -> [String: String] {
    var result: [String: String] = [:]
    for token in line.split(separator: " ").dropFirst() {
        guard let delimiter = token.firstIndex(of: "="), delimiter != token.startIndex else {
            throw Failure("invalid field in \(line.prefix(80))")
        }
        let key = String(token[..<delimiter]), value = String(token[token.index(after: delimiter)...])
        try require(!value.isEmpty && result.updateValue(value, forKey: key) == nil, "duplicate or empty field \(key)")
    }
    return result
}
func number(_ text: String?) -> Int? {
    guard let text, let value = Int(text), value > 0 && String(value) == text else { return nil }
    return value
}
func identity(_ text: String?) -> Bool {
    guard let text else { return false }
    let parts = text.split(separator: ":")
    return parts.count == 2 && parts.allSatisfy { number(String($0)) != nil }
}
func one(_ lines: [String], _ prefix: String) throws -> String? {
    let rows = lines.filter { $0.hasPrefix(prefix) }
    try require(rows.count <= 1, "duplicate \(prefix)")
    return rows.first
}
func finished(_ lines: [String]) -> Bool { lines.last == "FORGE_VM_EXIT=0" }

enum Action {
    case mark(String)
    case bootstrap(String, Data)
    case stopB
}

struct Evidence {
    let phase: String
    let expectedBootstrap: String?
    private(set) var boots = Array(repeating: "", count: slots)
    private(set) var step = 0
    private(set) var pin = ""
    private(set) var routerBStopped = false
    private var aHeld: [String: String]?
    private static let outage = ["offline", "owner", "voter"]

    var readyToStop: Bool { step == (phase == "fresh" ? 14 : 4) }

    mutating func forceStopConfirmed() throws {
        try require(phase == "fresh" && step == 5 && !routerBStopped && !boots[11].isEmpty,
                    "unexpected router B force-stop completion")
        routerBStopped = true
    }

    private func role(_ index: Int, _ label: String, _ rows: [String]) throws -> [String: String]? {
        let name = index < 7 ? "OWNER" : "VOTER"
        guard let row = try one(rows, "\(name)_\(label) ") else { return nil }
        let fields = try words(row)
        try require(fields["slot"] == String(index < 7 ? index : index - 6) &&
            fields["phase"] == phase && fields["boot"] == boots[index] && fields["endpoint"] == roster[index-1],
            "role identity mismatch for slot \(index+1)")
        if label != "READY" {
            try require(number(fields["pid"]) != nil && number(fields["birth"]) != nil &&
                (label == "OFFLINE" ? fields["status"] == "137" : fields["status"] == nil),
                "invalid role outage witness")
        }
        return fields
    }

    private func router(_ index: Int, _ rows: [String]) throws -> [String: String]? {
        guard let row = try one(rows, "DUAL_ROUTER ") else { return nil }
        let f = try words(row)
        try require(f.count == 7 && f["slot"] == String(index+1) && f["boot"] == boots[index] &&
            f["sha"] == pin && identity(f["parent"]) && identity(f["first"]) && identity(f["second"]) &&
            Set([f["parent"], f["first"], f["second"]]).count == 3 &&
            f["listener"]?.range(of: #"^socket:\[[1-9][0-9]*\]$"#, options: .regularExpression) != nil,
            "wrong live router identity at slot \(index+1)")
        return f
    }

    private func held(_ rows: [String], _ prefix: String) throws -> [String: String]? {
        guard let line = try one(rows, prefix) else { return nil }
        let w = try words(line)
        guard let a = try router(10, rows) else { throw Failure("missing original A") }
        try require(w.count == 5 && w["boot"] == boots[10] && w["parent"] == a["parent"] &&
                    w["retired"] == a["first"] && w["survivor"] == a["second"] &&
                    w["listener"] == a["listener"], "A witness is not the original sibling")
        return w
    }

    mutating func next(_ lines: [[String]]) throws -> Action? {
        try require(lines.count == slots, "bad console roster")
        for (index, rows) in lines.enumerated() {
            if let boot = try one(rows, "DUAL_BOOT ") {
                let f = try words(boot)
                try require(f.count == 3 && f["slot"] == String(index+1) &&
                    f["phase"] == phase && bootID(f["boot"] ?? ""), "invalid boot slot \(index+1)")
                boots[index] = f["boot"]!
            }
            if let terminal = try one(rows, "FORGE_VM_EXIT=") {
                let controlFinished = index == 0 &&
                    rows.suffix(2).elementsEqual(["DUAL_CONTROL_COMPLETE boot=\(boots[0])", "FORGE_VM_EXIT=0"])
                try require(terminal == "FORGE_VM_EXIT=0" && rows.last == terminal &&
                    ((step >= 3 && controlFinished) || (index != 0 && readyToStop &&
                        !(phase == "fresh" && index == 11))), "unexpected terminal exit at slot \(index+1)")
            }
            try require(!rows.contains { $0.hasPrefix("DUAL_FAIL ") || $0.hasPrefix("QUORUM_VM_FAIL ") ||
                $0.hasPrefix("QUORUM_GROWTH_FAIL ") }, "failure on guest \(index+1)")
        }
        let observed = boots.filter { !$0.isEmpty }
        try require(Set(observed).count == observed.count, "duplicate boot identity")
        let control = lines[0]
        if phase == "reopen" {
            try require(try one(control, "DUAL_ARM ") == nil, "fault in reopen")
        }
        switch step {
        case 0:
            let peerReady = try (1...9).allSatisfy { try role($0, "READY", lines[$0]) != nil }
            guard observed.count == slots, peerReady else { return nil }
            step = 1
            return .mark("peers-ready")
        case 1:
            guard let row = try one(control, "DUAL_BOOTSTRAP ") else { return nil }
            let f = try words(row)
            guard f.count == 2, let text = f["data"], let bytes = Data(base64Encoded: text),
                  bytes.count == 205, bytes.base64EncodedString() == text else {
                throw Failure("invalid bounded bootstrap encoding")
            }
            pin = sha(bytes)
            try require(f["sha"] == pin && (expectedBootstrap == nil || expectedBootstrap == pin),
                        "bootstrap digest mismatch")
            step = 2
            return .bootstrap(pin, bytes)
        case 2:
            let a = try router(10, lines[10]), b = try router(11, lines[11])
            guard a != nil, b != nil else { return nil }
            step = 3
            return .mark("go")
        case 3 where phase == "reopen":
            guard let row = try one(control, "DUAL_CONTROL_COMPLETE ") else { return nil }
            try require(row == "DUAL_CONTROL_COMPLETE boot=\(boots[0])", "cold controller identity mismatch")
            step = 4
            return .mark("stop")
        case 3:
            guard let arm = try one(control, "DUAL_ARM "), let prefix = try one(control, "DUAL_PREFIX "),
                  try one(control, "DUAL_PENDING ") != nil else { return nil }
            let raw = try words(prefix), request = try words(arm)
            try require(raw.count == 2 && request.count == 1 && raw["wire_bytes"] == "16384" &&
                raw["port"] == request["port"] && (1...65535).contains(number(raw["port"]) ?? 0),
                "cannot bind fault to a held client socket")
            step = 4
            return .mark("arm-a")
        case 4:
            guard let state = try held(lines[10], "DUAL_A_HELD ") else { return nil }
            aHeld = state
            step = 5
            return .stopB
        case 5:
            guard routerBStopped, try one(control, "DUAL_PENDING_WRITE ") != nil else { return nil }
            step = 6
            return .mark("check-a")
        case 6:
            guard let proof = try held(lines[10], "DUAL_A_PROVED ") else { return nil }
            try require(proof == aHeld, "survivor changed within fault interval")
            step = 7
            return .mark("resume-a")
        case 7:
            guard let row = try one(lines[10], "DUAL_A_REPLACED ") else { return nil }
            let f = try words(row)
            let retired = aHeld?["retired"]?.split(separator: ":").first.map(String.init)
            let survivor = aHeld?["survivor"]?.split(separator: ":").first.map(String.init)
            try require(f.count == 3 && f["boot"] == boots[10] && f["survivor"] == survivor &&
                number(f["replacement"]) != nil && f["replacement"] != retired &&
                f["replacement"] != survivor, "invalid A replacement")
            step = 8
            return .mark("a-replaced")
        case 8...13:
            let offset = step - 8, index = offset / 2
            let requests = control.filter { $0.hasPrefix("QUORUM_GROWTH ") && $0.contains(" fault_request stage=") }
            try require(requests.count <= index + 1 &&
                zip(requests, Self.outage).allSatisfy { $0.0.hasSuffix(" fault_request stage=\($0.1)") },
                "unexpected outage request")
            guard requests.count == index + 1,
                  try one(control, "DUAL_COMMITTED ") != nil else { return nil }
            if offset % 2 == 0 {
                step += 1
                return .mark(["offline", "rejoin-owner", "rejoin-voter"][index])
            }
            let owner = try role(6, index == 0 ? "OFFLINE" : "REJOINED", lines[6])
            let voter = try role(9, index == 2 ? "REJOINED" : "OFFLINE", lines[9])
            guard (index == 2 || owner != nil) && (index == 1 || voter != nil) else { return nil }
            if index > 0 {
                let slot = index == 1 ? 6 : 9
                let old = try role(slot, "OFFLINE", lines[slot])
                let new = index == 1 ? owner : voter
                try require(old != nil && !(old?["pid"] == new?["pid"] && old?["birth"] == new?["birth"]),
                            "rejoin reused old process")
            }
            step += 1
            if step == 14 { step = 15 }
            return .mark(["offline-confirmed", "owner-confirmed", "voter-confirmed"][index])
        case 15:
            guard let row = try one(control, "DUAL_CONTROL_COMPLETE ") else { return nil }
            try require(row == "DUAL_CONTROL_COMPLETE boot=\(boots[0])", "fresh controller identity mismatch")
            step = 14
            return .mark("stop")
        default: return nil
        }
    }
}
