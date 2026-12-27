import Foundation

// These names are shared with the guest's read-only exchange. Every transfer
// is published once by the host, from the originating slot's own console.
final class Fleet {
    static let markers = [
        "candidate", "roots", "prepare-2", "prepared-1", "prepared-2",
        "active-1", "active-2", "mixed", "all-active",
    ]
    static let tags = [
        "DLAB_ROOT": "id=", "DLAB_BOUND": "fleet=",
        "DLAB_PREPARED": "json=", "DLAB_ACTIVE": "json=",
    ]
    static let bare: Set<String> = ["DLAB_SEEDED", "DLAB_REFUSED", "DLAB_MIXED", "DLAB_VERIFIED"]

    private let phase: Phase
    private(set) var roots = [String?](repeating: nil, count: 2)
    private var bound = [String?](repeating: nil, count: 2)
    private var prepared = [Bool](repeating: false, count: 2)
    private var active = [Bool](repeating: false, count: 2)
    private var verified = [Bool](repeating: false, count: 2)
    private var stage: String?
    private var seeded = false
    private var refused = false
    private var mixed = false

    init(phase: Phase) { self.phase = phase }

    var allActive: Bool { verified.allSatisfy { $0 } }

    func ready(_ index: Int) -> Bool {
        index >= 2 || bound[index] != nil
    }

    private func hash(_ value: String?) -> String? {
        guard let value, value.utf8.count == 64, value != String(repeating: "0", count: 64),
              value.utf8.allSatisfy({ (48...57).contains($0) || (97...102).contains($0) })
        else { return nil }
        return value
    }

    // The receipt has only ASCII digest strings, a phase, and fixed counts.
    // Parse those literals directly so duplicate keys, escapes and alternate
    // numeric spellings cannot acquire a different meaning after transfer.
    private func receipt(_ json: String?, _ index: Int, _ expected: String,
                         _ layout: String?) throws -> Data {
        guard let json, json.utf8.count <= 1024, json.first == "{", json.last == "}" else {
            throw Failure("invalid fleet receipt boundary")
        }
        var fields: [Substring: Substring] = [:]
        for field in json.dropFirst().dropLast().split(separator: ",", omittingEmptySubsequences: false) {
            let pair = field.split(separator: ":", omittingEmptySubsequences: false)
            guard pair.count == 2, fields.updateValue(pair[1], forKey: pair[0]) == nil else {
                throw Failure("invalid or duplicate fleet receipt field")
            }
        }
        func string(_ name: String) -> String? {
            guard let text = fields["\"\(name)\""], text.count >= 2,
                  text.first == "\"", text.last == "\"" else { return nil }
            return String(text.dropFirst().dropLast())
        }
        guard fields.count == 9, string("phase") == expected,
              let layout, string("base_sha256") == layout,
              let root = roots[index], string("root_id") == root,
              let identity = bound[index], string("fleet_sha256") == identity,
              let digest = hash(string("stage_sha256")), stage == nil || stage == digest,
              fields["\"original_owners\""] == "2", fields["\"target_owners\""] == "3",
              fields["\"moved_buckets\""] == "21845", fields["\"total_buckets\""] == "65536"
        else { throw Failure("fleet receipt differs from the enrolled root or placement") }
        stage = digest
        return Data((json + "\n").utf8)
    }

    func observe(_ kind: String, _ index: Int, value: String?, members: Bool,
                 layout: String?, go: Bool, mark: (String, Data) throws -> Void) throws {
        try require(index < 2, "fleet event from non-edge slot \(index + 1)")
        let slot = index + 1
        switch kind {
        case "DLAB_ROOT":
            guard members, !go, layout == nil, roots[index] == nil,
                  let id = hash(value), !roots.contains(id) else {
                throw Failure("invalid or duplicate fleet root")
            }
            roots[index] = id
            if let first = roots[0], let second = roots[1] {
                try mark("roots", Data("\(first),\(second)\n".utf8))
            }
        case "DLAB_BOUND":
            guard !go, layout == nil, roots.allSatisfy({ $0 != nil }), bound[index] == nil,
                  let id = hash(value), bound.allSatisfy({ $0 == nil || $0 == id }) else {
                throw Failure("invalid or different fleet binding")
            }
            bound[index] = id
        case "DLAB_SEEDED":
            try require(phase == .fresh && index == 0 && go && !seeded,
                        "unexpected fleet seed")
            seeded = true
        case "DLAB_PREPARED":
            try require(phase == .fresh && go && seeded && !prepared[index]
                        && (index == 0 || refused), "unexpected fleet prepare")
            try mark("prepared-\(slot)", receipt(value, index, "prepared", layout))
            prepared[index] = true
        case "DLAB_REFUSED":
            try require(phase == .fresh && index == 0 && prepared[0] && !refused,
                        "unexpected duplicate-report refusal")
            try mark("prepare-2", Data())
            refused = true
        case "DLAB_ACTIVE":
            try require(go && !active[index] && (phase == .reopen
                        || (prepared.allSatisfy { $0 } && (index == 0 || mixed))),
                        "unexpected fleet activation")
            try mark("active-\(slot)", receipt(value, index, "active", layout))
            active[index] = true
        case "DLAB_MIXED":
            try require(phase == .fresh && index == 0 && active[0] && !active[1] && !mixed,
                        "unexpected mixed-placement probe")
            try mark("mixed", Data())
            mixed = true
        case "DLAB_VERIFIED":
            try require(active.allSatisfy { $0 } && !verified[index],
                        "unexpected fleet verification")
            verified[index] = true
            if allActive { try mark("all-active", Data()) }
        default:
            throw Failure("unhandled fleet event")
        }
    }
}
