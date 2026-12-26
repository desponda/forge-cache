import CryptoKit
import Foundation

private enum LargeConfigStage: String, Hashable {
    case prepared, committed, cold

    var label: String {
        switch self {
        case .prepared: "DUAL_PENDING "
        case .committed: "DUAL_COMMITTED "
        case .cold: "DUAL_COLD "
        }
    }

    var byteCount: Int { self == .prepared ? 511 : 358 }
}

private func readLE(_ bytes: [UInt8], _ offset: Int, _ width: Int) -> UInt64 {
    (0..<width).reduce(0) { $0 | (UInt64(bytes[offset + $1]) << (8 * $1)) }
}

private func configHex(_ bytes: ArraySlice<UInt8>) -> String {
    bytes.map { String(format: "%02x", $0) }.joined()
}

private func initialLargePins(_ bootstrap: Data) throws -> [String] {
    try require(bootstrap.count == 205, "invalid large CONFIG bootstrap size")
    let bytes = Array(bootstrap)
    try require(bytes.prefix(24).elementsEqual("forge-catalog-config-2L\0".utf8) &&
                bytes.suffix(32).elementsEqual(SHA256.hash(data: bytes.prefix(173))),
                "invalid large CONFIG bootstrap envelope")
    try require(readLE(bytes, 24, 8) != 0 && readLE(bytes, 32, 8) == 1 && bytes[70] == 1,
                "invalid large CONFIG bootstrap generation or cluster")
    var voters = Set<UInt64>()
    var pins = [String]()
    for i in 0..<3 {
        let voter = readLE(bytes, 40 + i * 10, 8)
        try require(voter != 0 && voters.insert(voter).inserted &&
                    readLE(bytes, 48 + i * 10, 2) == UInt64(19201 + i), "invalid large CONFIG voter roster")
        let offset = 71 + 34 * i
        try require(readLE(bytes, offset, 2) == UInt64(19101 + i), "invalid large CONFIG base owner port")
        let pin = bytes[(offset + 2)..<(offset + 34)]
        try require(pin.contains { $0 != 0 }, "zero large CONFIG base owner pin")
        pins.append(configHex(pin))
    }
    try require(Set(pins).count == 3, "duplicate large CONFIG base owner pin")
    return pins
}

private let largeConfigManifest: Data = {
    let body = Data("forge-large-static-v1\n[[19101,19102,19103]]\n".utf8)
    return body + Data("\(sha(body))\n".utf8)
}()

// This trial appends one equal-weight group to a single group. The lower
// half of the 65,536 ranks stay on group zero. 0x7fd2... is the largest of
// those ranks, determined by enumerating and sorting all 65,536 values.
private let largeConfigMap: Data = Data((0..<65536).map { (bucket: Int) -> UInt8 in
    var rank = (UInt64(2) << 32 | UInt64(bucket)) &+ 0x9e3779b97f4a7c15
    rank = (rank ^ (rank >> 30)) &* 0xbf58476d1ce4e5b9
    rank = (rank ^ (rank >> 27)) &* 0x94d049bb133111eb
    rank ^= rank >> 31
    return rank <= 0x7fd2c2974b93e396 ? 0 : 1
})

private func largeConfigPins(_ data: Data, stage: LargeConfigStage, bootstrap: Data,
                             basePins: [String]) throws -> [String] {
    try require(data.count == stage.byteCount, "invalid large CONFIG route size")
    let bytes = Array(data)
    let prepared = stage == .prepared
    try require(bytes.prefix(24).elementsEqual("forge-catalog-routes-v1\0".utf8) &&
                bytes[24..<56].elementsEqual(SHA256.hash(data: bootstrap)) &&
                bytes.suffix(32).elementsEqual(SHA256.hash(data: bytes.dropLast(32))),
                "invalid large CONFIG route envelope")
    try require(readLE(bytes, 56, 2) == (prepared ? 153 : 258) &&
                readLE(bytes, 58, 2) == (prepared ? 258 : 0) && readLE(bytes, 60, 8) == 0,
                "invalid large CONFIG lengths or abort count")
    if prepared {
        let current = bytes[68..<221]
        try require(current.prefix(17).elementsEqual("forge-members-v1\0".utf8) &&
                    readLE(bytes, 85, 8) == 1 &&
                    (0..<3).map { configHex(bytes[(93 + $0 * 32)..<(125 + $0 * 32)]) } == basePins &&
                    current.suffix(32).elementsEqual(SHA256.hash(data: largeConfigManifest + current.dropLast(32))),
                    "invalid large CONFIG current membership")
    }

    let start = prepared ? 221 : 68
    let grown = bytes[start..<(start + 258)]
    try require(grown.prefix(17).elementsEqual("forge-members-v2\0".utf8) &&
                readLE(bytes, start + 17, 8) == 2 && bytes[start + 25] == 1 &&
                (0..<4).map { readLE(bytes, start + 26 + $0 * 2, 2) } == [19104, 19105, 19106, 1],
                "invalid large CONFIG successor generation, ports or weight")
    let pins = (0..<6).map { i -> String in
        let pin = start + 34 + i * 32
        return configHex(bytes[pin..<(pin + 32)])
    }
    try require(pins.prefix(3).elementsEqual(basePins) && Set(pins).count == 6 &&
                pins.allSatisfy { $0.contains { $0 != "0" } }, "invalid large CONFIG successor owner pins")
    var seal = SHA256()
    seal.update(data: largeConfigManifest)
    seal.update(data: grown.dropLast(32))
    seal.update(data: [UInt8(1), 0])
    seal.update(data: Data(count: 65536))
    seal.update(data: [UInt8(1), 0, 1, 0])
    seal.update(data: largeConfigMap)
    try require(grown.suffix(32).elementsEqual(seal.finalize()), "invalid large CONFIG membership map seal")
    return pins
}

/// Checks the fixed one-to-two append used by the shared-large guest trial.
/// Returned owner pins are raw lowercase hex in port order, for the probe verifier.
func verifyLargeConfig(_ rows: [String], stage: String, bootstrap: Data) throws
    -> (pins: [String], revision: Int, bytes: Data) {
    guard let selected = LargeConfigStage(rawValue: stage) else { throw Failure("unknown large CONFIG stage") }
    let basePins = try initialLargePins(bootstrap)
    typealias Receipt = (pins: [String], revision: Int, bytes: Data, line: Int, label: Int)
    var records: [LargeConfigStage: Receipt] = [:]
    for (line, row) in rows.enumerated() where row.hasPrefix("DUAL_LARGE_CONFIG ") {
        try require(row.utf8.count <= 768, "oversized large CONFIG evidence")
        let f = try words(row)
        guard f.count == 3, let phase = f["phase"].flatMap(LargeConfigStage.init(rawValue:)),
              records[phase] == nil, let revision = number(f["revision"]), revision < 1_000_000_000_000_000,
              let text = f["data"], text.utf8.count == ((phase.byteCount + 2) / 3) * 4,
              let bytes = Data(base64Encoded: text), bytes.count == phase.byteCount, bytes.base64EncodedString() == text,
              row == "DUAL_LARGE_CONFIG phase=\(phase.rawValue) revision=\(revision) data=\(text)" else {
            throw Failure("invalid or duplicate large CONFIG evidence")
        }
        let mark = try required(rows, phase.label)
        guard let label = rows.firstIndex(of: mark), label < line,
              mark == "\(phase.label)revision=\(revision) sha=\(sha(bytes))" else {
            throw Failure("large CONFIG revision or digest does not match its stage label")
        }
        let pins = try largeConfigPins(bytes, stage: phase, bootstrap: bootstrap, basePins: basePins)
        records[phase] = (pins, revision, bytes, line, label)
    }
    guard let record = records[selected] else { throw Failure("missing large CONFIG evidence for \(stage)") }
    try require(records[.cold] == nil || records.count == 1, "mixed cold and fresh large CONFIG evidence")
    if let pending = records[.prepared], let committed = records[.committed] {
        try require(pending.line < committed.label && pending.revision < committed.revision &&
                    pending.pins == committed.pins &&
                    pending.bytes[221..<479] == committed.bytes[68..<326],
                    "committed large CONFIG differs from its prepared successor or did not advance")
    }
    return (record.pins, record.revision, record.bytes)
}

// Construct the only legal successor of the verified two-group cut for
// this experiment. All untouched placement bytes come from that cut.
func expectedDiskLossConfig(_ cut: RecoveryCut, newPin: String) throws -> Data {
    try require(cut.config.count == 358 && hex(newPin, count: 64) &&
                newPin.contains(where: { $0 != "0" }) && !cut.pins.contains(newPin), "invalid disk-loss successor input")
    let raw = Array(newPin.utf8)
    let pin = try (0..<32).map { i -> UInt8 in
        guard let byte = UInt8(String(decoding: raw[2*i..<2*i+2], as: UTF8.self), radix: 16) else {
            throw Failure("invalid new pin")
        }
        return byte
    }
    var members = Array(cut.config[68..<294])
    members[17] = 3 // generation 2 to 3, same placement
    let pinOffset = 34 + 3 * 32
    let oldPin = members[pinOffset..<pinOffset+32]
    members.replaceSubrange(pinOffset..<pinOffset+32, with: pin)
    var seal = SHA256()
    seal.update(data: largeConfigManifest)
    seal.update(data: members)
    seal.update(data: [UInt8(1), 0])
    seal.update(data: Data(count: 65536))
    seal.update(data: [UInt8(1), 0, 1, 0])
    seal.update(data: largeConfigMap)
    var body = Data("forge-catalog-routes-v2\0".utf8)
    body.append(cut.config[24..<68])
    body.append(contentsOf: [1, 0, 3, 0, 0, 0, 0, 0, 0, 0, 3])
    body.append(contentsOf: oldPin)
    body.append(contentsOf: pin)
    body.append(contentsOf: members)
    body.append(contentsOf: seal.finalize())
    return body + Data(SHA256.hash(data: body))
}
